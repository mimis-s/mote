package di

import (
	"errors"
	"fmt"
	"reflect"
)

// Build 在节点统一校验所有作用域，再依次构建节点和各个服务。
// 只有全部构建成功后，调用方才能获取这些实例。
func (c *Container) Build() error {
	if c == nil || c.parent != nil {
		return fmt.Errorf("di: call Build on the node")
	}
	if view := c.current.Load(); view != nil {
		if view == closedSnapshot {
			return fmt.Errorf("di: %s is closing", c.name)
		}
		return nil
	}
	if c.building {
		return fmt.Errorf("di: build in progress")
	}
	c.building = true
	defer func() { c.building = false }()

	scopes := c.scopes()
	// 按作用域保存计划，节点的父级为 nil，对应空计划。
	plans := make(map[*Container]buildPlan, len(scopes))
	for _, scope := range scopes {
		plan, err := scope.plan(plans[scope.parent].providers)
		if err != nil {
			return fmt.Errorf("di: %s: %w", scope.name, err)
		}
		plans[scope] = plan
	}
	built := make(map[*Container]*snapshot, len(scopes))
	for _, scope := range scopes {
		values, err := plans[scope].construct(scope, built[scope.parent])
		if err != nil {
			// 构建中途失败时不发布实例，逆序释放本轮已构造的资源。
			return errors.Join(fmt.Errorf("di: %s: %w", scope.name, err), c.release())
		}
		built[scope] = values
	}
	for _, scope := range scopes {
		scope.providers = nil
		scope.current.Store(built[scope])
	}
	return nil
}

// 每层只为本地声明排序。节点不能依赖服务，因此父级计划总能先独立完成。
type buildPlan struct {
	providers map[reflect.Type]binding // 当前作用域按注册类型索引的已解析声明。
	order     []reflect.Type           // 本地构建顺序，依赖项排在使用方之前。
}

func (c *Container) plan(parent map[reflect.Type]binding) (buildPlan, error) {
	providers := make(map[reflect.Type]binding, len(c.providers))
	var roots []reflect.Type
	for _, p := range c.providers {
		if p.lifetime == single && c.parent != nil {
			return buildPlan{}, fmt.Errorf("SingleProvide requires a node")
		}
		if p.lifetime == scoped && c.parent == nil {
			return buildPlan{}, fmt.Errorf("ScopeProvide requires a service")
		}
		t, b, err := p.parse()
		if err != nil {
			return buildPlan{}, err
		}
		b.lifetime = p.lifetime
		if isParent(t) || isOptional(t) {
			return buildPlan{}, fmt.Errorf("%v is only valid as a constructor parameter", t)
		}
		if _, exists := providers[t]; exists {
			return buildPlan{}, fmt.Errorf("duplicate provider for %v", t)
		}
		_, inherited := parent[t]
		for _, input := range b.inputs {
			if isParent(input) {
				if b.alias || input.Field(0).Type != t {
					return buildPlan{}, fmt.Errorf("%v requires a constructor returning %v", input, input.Field(0).Type)
				}
				if !inherited {
					return buildPlan{}, fmt.Errorf("%v: no parent provider for %v", input, t)
				}
				if parent[t].lifetime == transient {
					return buildPlan{}, fmt.Errorf("%v cannot borrow a transient object", input)
				}
				b.parentArg = input
			}
			if inherited && input == t {
				return buildPlan{}, fmt.Errorf("dependency cycle at %v: use Parent[%v] to read the node instance", t, t)
			}
		}
		providers[t] = b
		roots = append(roots, t)
	}
	order, err := buildOrder(roots, providers, parent)
	return buildPlan{providers: providers, order: order}, err
}

// buildOrder 按注册顺序遍历根节点，确保相互独立的构造函数执行顺序稳定。
func buildOrder(roots []reflect.Type, providers, parent map[reflect.Type]binding) ([]reflect.Type, error) {
	const (
		visiting = 1
		done     = 2
	)
	state := make(map[reflect.Type]int)
	var order []reflect.Type
	var visit func(reflect.Type) error
	visit = func(t reflect.Type) error {
		switch state[t] {
		case done:
			return nil
		case visiting:
			return fmt.Errorf("dependency cycle at %v", t)
		}
		p, ok := providers[t]
		if !ok {
			if _, inherited := parent[t]; inherited {
				return nil
			}
			return fmt.Errorf("no provider for %v", t)
		}
		state[t] = visiting
		for i, input := range p.inputs {
			if input == p.parentArg {
				continue
			}
			if isOptional(input) && !p.alias {
				input = input.Field(0).Type
				_, local := providers[input]
				_, inherited := parent[input]
				if !local && !inherited {
					continue
				}
			}
			dep, local := providers[input]
			if !local {
				dep = parent[input]
			}
			if dep.lifetime == transient {
				return fmt.Errorf("%v cannot inject transient %v, use di.Use", t, input)
			}
			if err := visit(input); err != nil {
				if p.alias {
					return fmt.Errorf("Bind[%v, %v]: %w", t, input, err)
				}
				if p.group != nil {
					return fmt.Errorf("%v via %v.%s: %w", t, p.group, p.group.Field(i).Name, err)
				}
				return fmt.Errorf("%v Constructor argument %d: %w", t, i+1, err)
			}
		}
		state[t] = done
		order = append(order, t)
		return nil
	}
	for _, t := range roots {
		if err := visit(t); err != nil {
			return nil, err
		}
	}
	return order, nil
}

func (p buildPlan) construct(scope *Container, parent *snapshot) (*snapshot, error) {
	view := &snapshot{parent: parent, entries: make(map[reflect.Type]entry, len(p.order))}
	for _, t := range p.order {
		b := p.providers[t]
		// 外部对象和接口别名都不转移资源所有权。
		if b.value.IsValid() {
			view.entries[t] = entry{value: b.value.Interface()}
			continue
		}
		if b.alias {
			view.entries[t] = view.lookup(b.inputs[0])
			continue
		}
		plan, err := b.prepare(view, t)
		if err != nil {
			return nil, err
		}
		plan.name = scope.name + "/" + t.String()
		if b.lifetime == transient {
			view.entries[t] = entry{transient: &plan}
			continue
		}
		value, err := plan.construct()
		if err != nil {
			return nil, err
		}
		scope.owned = append(scope.owned, object{plan.name, value, b.lifetime != unmanaged})
		view.entries[t] = entry{value: value}
	}
	return view, nil
}
