package di

import (
	"fmt"
	"reflect"
)

// 每层只为本地声明排序。节点不能依赖服务，因此父级计划总能先独立完成。
type buildPlan struct {
	providers map[reflect.Type]binding
	order     []reflect.Type
}

func (c *Container) plan(parent map[reflect.Type]binding) (buildPlan, error) {
	providers := make(map[reflect.Type]binding, len(c.providers))
	var roots []reflect.Type
	for _, p := range c.providers {
		t, b, err := p.parse()
		if err != nil {
			return buildPlan{}, err
		}
		if isParent(t) {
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

func (p buildPlan) construct(parent instances) (instances, error) {
	local := make(instances, len(p.order))
	for _, t := range p.order {
		value, err := p.providers[t].create(local, parent)
		if err != nil {
			return nil, fmt.Errorf("construct %v: %w", t, err)
		}
		if isNil(value) {
			return nil, fmt.Errorf("constructor returned nil for %v", t)
		}
		local[t] = value
	}
	return local, nil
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
