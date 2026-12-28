// di 包在节点启动时装配共享依赖。
package di

import (
	"fmt"
	"reflect"
	"sync"
	"sync/atomic"
)

// Container 管理节点或服务的依赖声明和共享实例。
// 注册和构建应在同一个协程中完成，Build 成功后可并发获取实例。
type Container struct {
	name       string                   // 作用域名称，根容器固定为 node，服务使用注册名。
	parent     *Container               // 指向服务所属的节点容器，根容器的此字段为 nil。
	services   []*Container             // 节点按创建顺序持有的服务容器。
	building   bool                     // 节点正在构建时禁止重复构建和追加声明。
	providers  []Provider               // 当前作用域待校验的依赖声明，构建成功后清空。
	current    atomic.Pointer[snapshot] // 无锁读取的依赖快照，未构建时为 nil，关闭后指向 closedSnapshot。
	scopeState                          // 当前作用域的对象所有权、使用计数和关闭状态。
}

// NewNode 创建一个空的节点依赖容器。
func NewNode() *Container { return &Container{name: "node"} }

// Name 返回注册时确定的节点或服务作用域名称。
func (c *Container) Name() string { return c.name }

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
	if c.building || c.current.Load() != nil {
		return nil
	}
	s := &Container{name: name, parent: c}
	c.services = append(c.services, s)
	return s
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
	if c.current.Load() != nil {
		return fmt.Errorf("di: container already built")
	}
	c.providers = append(c.providers, providers...)
	return nil
}

// Constructor 可用于在编译期检查单参数构造器的签名。
type Constructor[D, T any] interface {
	Constructor(deps D) (T, error)
}

// Provider 描述已有实例、构造器或接口绑定。
type Provider struct {
	value    reflect.Value // Supply 提供的外部实例，保留注册时指定的类型。
	ctor     reflect.Value // 提供 Constructor 方法的工厂对象。
	impl     reflect.Type  // 直接注册时由容器分配的结构体指针类型。
	iface    reflect.Type  // Bind 对外提供的接口类型。
	target   reflect.Type  // 接口别名指向的已注册类型。
	lifetime lifetime      // 决定注册位置、实例复用范围和生命周期接管方式。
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
type Parent[T any] struct {
	// Value 保存节点提供的原始实例，供服务构造同类型的本地实例时使用。
	Value T
}

func (Parent[T]) diParent() {}

// Optional 只允许在依赖未登记时注入零值。已登记的依赖仍需通过完整校验。
type Optional[T any] struct {
	Value T // 已登记的共享对象，未登记时为 T 的零值。
}

func (Optional[T]) diOptional() {}

type lifetime uint8

const (
	unmanaged lifetime = iota
	single
	scoped
	transient
)

// Single 直接登记节点级实现，如 Single[*MongoPool]()。
func Single[T any]() Provider {
	return Provider{impl: reflect.TypeFor[T](), lifetime: single}
}

// Scoped 直接登记服务级实现，每个登记该类型的服务各一份。
func Scoped[T any]() Provider {
	return Provider{impl: reflect.TypeFor[T](), lifetime: scoped}
}

// Transient 直接登记一次性实现，每次 Use 都创建新对象。
func Transient[T any]() Provider {
	return Provider{impl: reflect.TypeFor[T](), lifetime: transient}
}

// SingleProvide 通过工厂登记节点级共享实例。
func SingleProvide(ctor any) Provider {
	return Provider{ctor: reflect.ValueOf(ctor), lifetime: single}
}

// ScopeProvide 通过工厂登记服务级共享实例。
func ScopeProvide(ctor any) Provider {
	return Provider{ctor: reflect.ValueOf(ctor), lifetime: scoped}
}

// TransientProvide 登记一次性对象。每次 Use 都调用构造器，回调结束后立即释放。
func TransientProvide(ctor any) Provider {
	return Provider{ctor: reflect.ValueOf(ctor), lifetime: transient}
}

// entries 在发布后保持只读。服务引用构建时的节点快照，保留本地覆盖规则。
// 关闭只替换指针，已经取得快照的读者仍能安全完成查找。
type snapshot struct {
	parent     *snapshot              // 本地未命中时查询的节点快照。
	entries    map[reflect.Type]entry // 按注册类型索引的本地实例和一次性构造计划。
	injections sync.Map               // 按外部对象类型缓存已绑定依赖的 Inject 计划。
}

type entry struct {
	value     any          // Resolve 可直接返回的共享实例。
	transient *constructor // 每次 Use 创建新实例时复用的构造计划。
}

// nil 表示尚未构建。关闭后保留独立标识，防止再次构建。
var closedSnapshot = &snapshot{}

func (s *snapshot) lookup(t reflect.Type) entry {
	if e, ok := s.entries[t]; ok {
		return e
	}
	if s.parent != nil {
		return s.parent.entries[t]
	}
	return entry{}
}

// 所有读取入口使用同一个状态判断。读取快照不需要获取作用域锁。
func (c *Container) snapshot() (*snapshot, error) {
	if c == nil {
		return nil, fmt.Errorf("di: container not built")
	}
	view := c.current.Load()
	switch view {
	case nil:
		return nil, fmt.Errorf("di: container not built")
	case closedSnapshot:
		return nil, fmt.Errorf("di: %s is closing", c.name)
	default:
		return view, nil
	}
}

// Resolve 按类型 T 无锁读取共享对象。返回的引用由调用方在作用域关闭前用完。
func Resolve[T any](c *Container) (T, error) {
	var zero T
	view, err := c.snapshot()
	if err != nil {
		return zero, err
	}
	t := reflect.TypeFor[T]()
	e := view.lookup(t)
	if e.value != nil {
		return e.value.(T), nil
	}
	if e.transient != nil {
		return zero, fmt.Errorf("di: transient %v requires di.Use", t)
	}
	return zero, fmt.Errorf("di: no provider for %v", t)
}
