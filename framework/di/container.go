// di 包在节点启动时装配共享依赖。
package di

import (
	"fmt"
	"reflect"
)

// Container 管理节点或服务的依赖声明和共享实例。
// 注册和构建应在同一个协程中完成，Build 成功后可并发获取实例。
type Container struct {
	name      string
	parent    *Container
	services  []*Container
	building  bool
	providers []Provider
	instances instances
}

// NewNode 创建一个空的节点依赖容器。
func NewNode() *Container { return &Container{name: "node"} }

// Service 获取或创建节点下的服务容器。同名服务复用同一容器。
// 名称为空、在服务下再建服务或构建开始后新增服务时返回 nil。
func (c *Container) Service(name string) *Container {
	if c == nil || c.parent != nil || name == "" {
		return nil
	}
	for _, s := range c.services {
		if s.name == name {
			return s
		}
	}
	if c.building || c.instances != nil {
		return nil
	}
	s := &Container{name: name, parent: c}
	c.services = append(c.services, s)
	return s
}

// Constructor 可用于在编译期检查单参数构造器的签名。
type Constructor[D, T any] interface {
	Constructor(deps D) (T, error)
}

// Provider 描述已有实例、构造器或接口绑定。
type Provider struct {
	value  reflect.Value
	ctor   reflect.Value
	iface  reflect.Type
	target reflect.Type
}

// Supply 按类型参数 T 注册已有实例。指定接口类型时，以该接口作为注册键。
func Supply[T any](value T) Provider {
	return Provider{value: reflect.ValueOf(&value).Elem()}
}

// Provide 注册构造器，Constructor 方法须返回 (T, error)。
// 单个结构体参数按字段注入，其他固定形参按声明类型依次注入。
func Provide(ctor any) Provider {
	return Provider{ctor: reflect.ValueOf(ctor)}
}

// Bind 将接口 I 绑定到类型 T。T 需要单独注册，两个类型共享同一个实例。
func Bind[I, T any]() Provider {
	return Provider{iface: reflect.TypeFor[I](), target: reflect.TypeFor[T]()}
}

// Parent 供返回 T 的服务构造器读取节点的同类型实例。
type Parent[T any] struct{ Value T }

func (Parent[T]) diParent() {}

// 排除嵌入 Parent 的依赖结构体，避免把整个结构体误当成父级参数。
func isParent(t reflect.Type) bool {
	return t.Kind() == reflect.Struct && t.NumField() == 1 && !t.Field(0).Anonymous &&
		t.Implements(reflect.TypeFor[interface{ diParent() }]())
}

// Add 只记录依赖声明。服务内的同类型声明自动覆盖节点绑定。
// Build 在调用任何构造器前统一校验，同一作用域内重复注册会报错。
func (c *Container) Add(providers ...Provider) error {
	if c == nil {
		return fmt.Errorf("di: invalid service")
	}
	if c.building || (c.parent != nil && c.parent.building) {
		return fmt.Errorf("di: build in progress")
	}
	if c.instances != nil {
		return fmt.Errorf("di: container already built")
	}
	c.providers = append(c.providers, providers...)
	return nil
}

func isNil(v reflect.Value) bool {
	if v.Kind() == reflect.Interface {
		v = v.Elem()
	}
	switch v.Kind() {
	case reflect.Invalid:
		return true
	case reflect.Chan, reflect.Func, reflect.Map, reflect.Pointer, reflect.Slice:
		return v.IsNil()
	}
	return false
}

// Build 在节点统一校验所有作用域，再依次构建节点和各个服务。
// 只有全部构建成功后，调用方才能获取这些实例。
func (c *Container) Build() error {
	if c == nil || c.parent != nil {
		return fmt.Errorf("di: call Build on the node")
	}
	if c.instances != nil {
		return nil
	}
	if c.building {
		return fmt.Errorf("di: build in progress")
	}
	c.building = true
	defer func() { c.building = false }()

	scopes := append([]*Container{c}, c.services...)
	// 按作用域保存计划，节点的父级为 nil，对应空计划。
	plans := make(map[*Container]buildPlan, len(scopes))
	for _, scope := range scopes {
		plan, err := scope.plan(plans[scope.parent].providers)
		if err != nil {
			return fmt.Errorf("di: %s: %w", scope.name, err)
		}
		plans[scope] = plan
	}
	built := make(map[*Container]instances, len(scopes))
	for _, scope := range scopes {
		values, err := plans[scope].construct(built[scope.parent])
		if err != nil {
			return fmt.Errorf("di: %s: %w", scope.name, err)
		}
		built[scope] = values
	}
	for _, scope := range scopes {
		scope.instances = built[scope]
		scope.providers = nil
	}
	return nil
}

type instances map[reflect.Type]reflect.Value

func (local instances) lookup(t reflect.Type, parent instances) reflect.Value {
	if v, ok := local[t]; ok {
		return v
	}
	return parent[t]
}

// Resolve 按类型 T 精确查找，服务优先使用本地实例，未登记时继承节点实例。
func Resolve[T any](c *Container) (T, error) {
	var zero T
	if c == nil || c.instances == nil {
		return zero, fmt.Errorf("di: container not built")
	}
	t := reflect.TypeFor[T]()
	var parent instances
	if c.parent != nil {
		parent = c.parent.instances
	}
	value := c.instances.lookup(t, parent)
	if !value.IsValid() {
		return zero, fmt.Errorf("di: no provider for %v", t)
	}
	return value.Interface().(T), nil
}
