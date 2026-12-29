package actor

import (
	"context"
	"errors"
	"fmt"
	"io"
	"reflect"
	"slices"
	"time"

	"github.com/mimis-s/mote/framework/app"
	"github.com/mimis-s/mote/framework/di"
	"github.com/mimis-s/mote/framework/event"
	"github.com/mimis-s/mote/framework/router"
)

type Strategy uint8

const (
	Keyed  Strategy = iota // 按执行组类型及业务编号复用。
	Spread                 // 在预建的公共实例之间分流。
)

// Definition 描述一种执行组，第一位成员的 Kind 标识整个组。
type Definition struct {
	Role        Role          // 服务角色，决定调用权限和是否允许排队。
	Strategy    Strategy      // 默认按业务编号复用。
	Members     []Member      // 按声明顺序创建，逆序释放。
	Explicit    bool          // 仅允许 Create 显式激活。
	IdleTimeout time.Duration // 自动激活组的空闲期限，零值关闭回收。
	PoolSize    int           // Spread 的固定槽位数。
	Capacity    int           // 单组邮箱容量，Player 必须为零。
	Reserve     int           // 控制请求的预留位置。
}

type creator func(context.Context, int64) (any, error)

type Member struct {
	events   []eventBinding                       // 装配时并入执行组类型的只读订阅表。
	kind     string                               // 对应的 Protobuf 服务全名。
	grpc     grpcBinding                          // 生成工厂附带的服务端绑定，本地成员留空。
	key      reflect.Type                         // 启动期合并同类型的依赖声明。
	provider di.Provider                          // 交给服务容器解析的依赖。
	bind     func(*di.Container) (creator, error) // 只在服务启动时调用一次。
}

type dependencies[D any] struct {
	value D // 同一服务各实例共享的只读依赖。
}

type assemble[D any] struct{}

func (assemble[D]) Constructor(d D) (*dependencies[D], error) {
	return &dependencies[D]{value: d}, nil
}

// Factory 通过 DI 的结构体字段注入装配 D。Keyed 传入业务编号，Spread 传入从 1 开始的内部槽号。
// 成功创建的实例如果实现 io.Closer，将在卸载时自动关闭。失败的构造函数自行清理未交付的资源。
func Factory[T, D any](kind string, create func(context.Context, int64, *D) (*T, error), subscriptions ...Subscription[T]) Member {
	if create == nil {
		return Member{}
	}
	events := make([]eventBinding, len(subscriptions))
	for i, sub := range subscriptions {
		events[i] = sub.binding
	}
	return Member{kind: kind, events: events, key: reflect.TypeFor[D](), provider: di.Provide(assemble[D]{}),
		bind: func(scope *di.Container) (creator, error) {
			deps, err := di.Resolve[*dependencies[D]](scope)
			if err != nil {
				return nil, err
			}
			return func(ctx context.Context, id int64) (any, error) {
				a, err := create(ctx, id, &deps.value)
				if err != nil {
					return nil, err
				}
				if a == nil {
					return nil, ErrInvalidRequest
				}
				return a, nil
			}, nil
		}}
}

type routeDeclaration struct {
	events []EventRoute  // 不含实例和处理函数的消息路由。
	policy router.Policy // 同一服务所有成员的默认选址策略。
	kinds  []string      // 只保留类型名，未启用的服务无需持有工厂。
}

// Declare 供服务的 Declare 方法返回。只检查静态定义，启用时才登记本地工厂。
func Declare(policy router.Policy, defs ...Definition) (app.Declaration, error) {
	if len(defs) == 0 || policy > router.Direct {
		return app.Declaration{}, ErrInvalidRequest
	}
	meta := routeDeclaration{policy: policy}
	defs = slices.Clone(defs)
	for i, d := range defs {
		if len(d.Members) == 0 || d.Role < Gateway || d.Role > Public || d.Strategy > Spread ||
			d.IdleTimeout < 0 || d.IdleTimeout > 0 && d.Explicit ||
			d.Strategy == Keyed && d.PoolSize != 0 ||
			d.Strategy == Spread && (d.Role != Public || d.PoolSize <= 0 || d.Explicit || d.IdleTimeout != 0 || len(d.Members) != 1) {
			return app.Declaration{}, fmt.Errorf("actor: invalid definition %d: %w", i, ErrInvalidRequest)
		}
		defs[i].Members = slices.Clone(d.Members)
		for _, m := range d.Members {
			if m.bind == nil || !(Ref{Kind: m.kind, ID: 1}).Valid() {
				return app.Declaration{}, fmt.Errorf("actor: invalid member %q: %w", m.kind, ErrInvalidRequest)
			}
			if err := m.validateEvents(); err != nil {
				return app.Declaration{}, err
			}
			for _, b := range m.events {
				if b.decode == nil {
					continue
				}
				if (b.remote.Scope == event.TargetedScope && d.Role != Player) || (b.remote.Scope == event.GlobalScope && d.Role != Public) {
					return app.Declaration{}, fmt.Errorf("actor: event %s cannot bind to %s: %w", b.remote.Name, m.kind, ErrForbidden)
				}
				for _, prev := range meta.events {
					if prev.Type.Name == b.remote.Name {
						return app.Declaration{}, fmt.Errorf("actor: ambiguous event %s: %w", b.remote.Name, ErrInvalidRequest)
					}
				}
				meta.events = append(meta.events, EventRoute{Kind: m.kind, Type: b.remote})
			}
			meta.kinds = append(meta.kinds, m.kind)
		}
	}
	return app.Declaration{Metadata: meta, Register: func(scope *di.Container) error {
		return register(scope, defs)
	}}, nil
}

// Register 为手动构建的作用域登记本地工厂。使用 Declare 的服务无需重复登记。
func Register(scope *di.Container, defs ...Definition) error {
	decl, err := Declare(router.Balanced, defs...)
	if err != nil {
		return err
	}
	return decl.Register(scope)
}

func register(scope *di.Container, defs []Definition) error {
	if scope == nil {
		return ErrInvalidRequest
	}
	reg := registration{scope: scope, defs: defs}
	seen := make(map[reflect.Type]bool)
	var providers []di.Provider
	for _, def := range defs {
		for _, m := range def.Members {
			if !seen[m.key] {
				providers = append(providers, m.provider)
				seen[m.key] = true
			}
		}
	}
	return scope.Add(append(providers, di.ScopeProvide(reg))...)
}

type registration struct {
	scope *di.Container // 启动时解析已经构造的依赖，启动后释放引用。
	defs  []Definition  // 当前服务的执行组声明。
}

func (reg registration) Constructor(r *Runtime, l *Limiter, pub di.Optional[event.Publisher]) (*serviceRuntime, error) {
	s := &serviceRuntime{publisher: pub.Value, runtime: r, name: reg.scope.Name(), scope: reg.scope, limiter: l, done: make(chan struct{})}
	s.maintenance, s.cancel = context.WithCancel(context.Background())
	s.gate.Lock() // 服务预热完成前拒绝请求。
	for _, d := range reg.defs {
		// 启动时会清空已装配的工厂，不能改写可被其他节点复用的原始声明。
		d.Members = slices.Clone(d.Members)
		t := &table{Definition: d, service: s}
		if _, err := NewExecutionGroup(l, t.config(1)); err != nil {
			return nil, err
		}
		for _, m := range d.Members {
			if r.kinds == nil {
				r.kinds = make(map[string]*table)
			}
			if route, ok := r.routes[m.kind]; ok && route.Service != s.name {
				return nil, fmt.Errorf("actor: duplicate kind %s in %s and %s", m.kind, route.Service, s.name)
			}
			if _, exists := r.kinds[m.kind]; exists {
				return nil, fmt.Errorf("actor: duplicate kind %s", m.kind)
			}
			r.kinds[m.kind] = t
			s.registerSpans(m.kind)
			for _, b := range m.events {
				if b.decode != nil {
					route := EventRoute{Service: s.name, Kind: m.kind, Type: b.remote}
					if err := r.registerEvents(s.name, []EventRoute{route}); err != nil {
						return nil, err
					}
					if t.handlers == nil {
						t.handlers = make(map[remoteKey]decoder)
					}
					t.handlers[remoteKey{m.kind, b.remote.Name}] = b.decode
					if b.remote.Scope == event.GlobalScope {
						t.globals = append(t.globals, route)
					}
					continue
				}
				if t.events == nil {
					t.events = make(eventTable)
				}
				t.events[b.event] = append(t.events[b.event], subscriber{kind: m.kind, method: b.method})
			}
			if m.grpc != nil {
				r.bindings = append(r.bindings, m.grpc)
			}
		}
		s.tables = append(s.tables, t)
	}
	r.services = append(r.services, s)
	return s, nil
}

func (t *table) config(id int64) GroupConfig {
	return GroupConfig{Key: Ref{Kind: t.Members[0].kind, ID: id}, Role: t.Role, Capacity: t.Capacity, Reserve: t.Reserve}
}

func closeInstance(instance any) (err error) {
	defer func() {
		if v := recover(); v != nil {
			err = fmt.Errorf("%w: close: %v", ErrPanic, v)
		}
	}()
	if c, ok := instance.(io.Closer); ok {
		return c.Close()
	}
	return nil
}

func (t *table) release(g *ExecutionGroup) error {
	if g.spread != nil {
		return closeInstance(g.spread)
	}
	var err error
	for i := len(t.Members) - 1; i >= 0; i-- {
		if member := g.members[Ref{Kind: t.Members[i].kind, ID: g.key.ID}]; member != nil {
			err = errors.Join(err, closeInstance(member))
		}
	}
	return err
}

// build 在分片锁外构建整组，任一成员失败时按逆序释放已交付的成员。
func (t *table) build(ctx context.Context, id int64) (g *ExecutionGroup, err error) {
	cfg := t.config(id)
	group, err := NewExecutionGroup(t.service.limiter, cfg)
	if err != nil {
		return nil, err
	}
	defer func() {
		if v := recover(); v != nil {
			err = fmt.Errorf("%w: activate %s: %v", ErrPanic, cfg.Key.Kind, v)
		}
		if err != nil {
			err = errors.Join(err, t.release(group))
		}
	}()
	group.service = t.service
	group.events = t.events
	if t.Strategy == Keyed {
		group.members = make(map[Ref]any, len(t.Members))
	}
	for i, create := range t.factories {
		if err = ctx.Err(); err != nil {
			return nil, err
		}
		a, e := create(ctx, id)
		if e != nil {
			return nil, e
		}
		if t.Strategy == Spread {
			group.spread = a
		} else {
			group.members[Ref{Kind: t.Members[i].kind, ID: id}] = a
		}
	}
	if err = ctx.Err(); err != nil {
		return nil, err
	}
	if t.IdleTimeout > 0 {
		group.clock = &t.service.runtime.seconds
		group.idleSince = group.clock.Load()
	}
	return group, nil
}
