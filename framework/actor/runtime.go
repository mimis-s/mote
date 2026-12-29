package actor

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/mimis-s/mote/framework/app"
	"github.com/mimis-s/mote/framework/config"
	"github.com/mimis-s/mote/framework/di"
	"github.com/mimis-s/mote/framework/event"
	"github.com/mimis-s/mote/framework/registry"
	"github.com/mimis-s/mote/framework/router"
	"github.com/mimis-s/mote/framework/tracing"
	"github.com/mimis-s/mote/framework/transport/rpc"
)

// DispatchObserver 只观测进入执行组的请求，包含准入、排队和执行耗时。
type DispatchObserver interface {
	ObserveDispatch(service, kind string, elapsed time.Duration, err error)
}

// RangeLimits 读取活跃服务的额度快照，不遍历玩家实例，也不等待停服锁。
func (r *Runtime) RangeLimits(visit func(string, LimiterStats)) {
	for _, s := range r.services {
		if !s.gate.TryRLock() {
			continue
		}
		stats := s.limiter.Stats()
		s.gate.RUnlock()
		visit(s.name, stats)
	}
}

// Runtime 在节点构建时填充类型表，运行期只读。不同服务的实例与并发额度相互隔离。
type Runtime struct {
	tracer      tracing.Provider          // 可选的节点追踪器。
	traceGroups bool                      // 是否追踪执行组入口，构造时确定。
	traceCalls  bool                      // 是否追踪组内调用。
	traceEvents bool                      // 是否追踪本地事件。
	observer    DispatchObserver          // 可选的执行组耗时统计。
	eventTypes  map[string]event.Type     // 校验多个服务之间的事件名称冲突。
	targets     map[string]EventRoute     // 网关可见的玩家事件路由，不持有玩家实例。
	routes      map[string]RouteInfo      // 全部声明的逻辑路由，不持有节点地址或远端工厂。
	kinds       map[string]*table         // 任一成员类型均可直接找到所属组。
	services    []*serviceRuntime         // 已选中的服务，供轮询使用。
	bindings    []grpcBinding             // 本节点启用的 gRPC 适配器，按服务和成员声明顺序排列。
	router      *router.Router            // 可选的跨节点选址组件。
	settings    *config.Live[routeConfig] // 按来源服务和目标服务配置的路由策略。
	owner       OwnerResolver             // 固定归属的权威查询，由启动层按需注入。
	clients     *rpc.ClientCache          // 本机共享的远端连接，选到远端才使用。
	seconds     atomic.Int64              // 自启动以来经过的真实秒数。
	cancel      context.CancelFunc        // 取消节点唯一的回收协程。
	wg          sync.WaitGroup            // 等待回收结束。
}

type serviceRuntime struct {
	spans       map[string]*actorSpans // 仅在启用执行组追踪时按成员类型预建共享描述。
	publisher   event.Publisher        // 可选的节点级消息发布入口。
	runtime     *Runtime               // 所属节点。
	name        string                 // 服务作用域名称。
	scope       *di.Container          // 仅用于启动装配。
	limiter     *Limiter               // 本服务共享的执行和等待额度。
	tables      []*table               // 每种执行组只登记一次。
	gate        sync.RWMutex           // 准入使用非阻塞读锁，停服独占后不再开放。
	started     bool                   // 由应用按顺序调用启停钩子。
	sealed      atomic.Bool            // 封闭外部请求，已有组内调用仍可按服务顺序排空。
	maintenance context.Context        // 本服务后台补充实例的生存期。
	cancel      context.CancelFunc     // 单独停服时立即打断后台构造。
	drain       sync.Once              // 多次停服只启动一次排空等待。
	done        chan struct{}          // 在途调用和维护操作已经结束。
}

// RouteInfo 只描述目标服务和默认策略。每次调用仍由 Router 从注册中心选择实际节点。
type RouteInfo struct {
	Service string        // 声明该类型的逻辑服务名。
	Policy  router.Policy // 该服务的默认节点选择策略。
}

// OwnerResolver 仅用于 Direct，调用方无需保存或传递节点身份。
type OwnerResolver func(context.Context, Ref) (registry.Target, error)

type routeConfig struct {
	Routes   map[string]map[string]string `yaml:"routes"` // 来源服务 → 目标服务 → 策略。
	services map[string]router.Policy     // 构建期收集的服务默认策略，供启动和重载时校验。
}

var policies = map[string]router.Policy{"balanced": router.Balanced, "affinity": router.Affinity, "direct": router.Direct}

func (c *routeConfig) Validate() error {
	for from, targets := range c.Routes {
		if _, ok := c.services[from]; !ok || len(targets) == 0 {
			return fmt.Errorf("actor: invalid route source %q", from)
		}
		for to, name := range targets {
			base, known := c.services[to]
			policy, ok := policies[name]
			if !known || !ok || base == router.Direct && policy != router.Direct {
				return fmt.Errorf("actor: invalid route %s -> %s: %q", from, to, name)
			}
		}
	}
	return nil
}

func (r *Runtime) Constructor(routes di.Optional[*router.Router], services di.Optional[app.Declarations],
	clients di.Optional[*rpc.ClientCache], file di.Optional[*config.Config], owner di.Optional[OwnerResolver],
	tracer di.Optional[tracing.Provider], observer di.Optional[DispatchObserver],
) error {
	r.tracer, r.observer = tracer.Value, observer.Value
	if r.tracer != nil {
		level := r.tracer.Level()
		r.traceGroups = level != tracing.Transport
		r.traceEvents = level == tracing.Full
		r.traceCalls = r.traceEvents || level == tracing.Actor
	}
	r.router = routes.Value
	r.clients = clients.Value
	r.owner = owner.Value
	r.routes = make(map[string]RouteInfo)
	defaults := make(map[string]router.Policy)
	err := services.Value.Range(func(name string, meta any) error {
		d, ok := meta.(routeDeclaration)
		if !ok {
			return nil
		}
		if err := r.registerEvents(name, d.events); err != nil {
			return err
		}
		defaults[name] = d.policy
		for _, kind := range d.kinds {
			if prev, exists := r.routes[kind]; exists {
				return fmt.Errorf("actor: duplicate kind %s in %s and %s", kind, prev.Service, name)
			}
			r.routes[kind] = RouteInfo{Service: name, Policy: d.policy}
		}
		return nil
	})
	if err != nil || file.Value == nil {
		return err
	}
	r.settings, err = config.Section[routeConfig]("actor").WithDefaults(file.Value, func() routeConfig {
		return routeConfig{services: defaults}
	})
	return err
}

// policy 每次跨组只读一次配置快照。未配置该调用方向时沿用服务声明。
func (r *Runtime) policy(group *ExecutionGroup, info RouteInfo) router.Policy {
	if r.settings != nil && group.service != nil {
		if cfg := r.settings.Get(); cfg != nil {
			if p, ok := policies[cfg.Routes[group.service.name][info.Service]]; ok {
				return p
			}
		}
	}
	return info.Policy
}

// Close 在所有服务释放后取消路由配置订阅。
func (r *Runtime) Close() error {
	if r.settings != nil {
		return r.settings.Close()
	}
	return nil
}

// LookupRoute 按类型读取静态路由。服务停服只撤下节点，不改变类型归属。
func (r *Runtime) LookupRoute(kind string) (RouteInfo, bool) {
	info, ok := r.routes[kind]
	if !ok {
		// 兼容通过 Register 手动装配的本地服务。
		if t := r.kinds[kind]; t != nil {
			return RouteInfo{Service: t.service.name, Policy: router.Balanced}, true
		}
	}
	return info, ok
}

func (r *Runtime) Init(context.Context) error { return nil }

func (r *Runtime) Start(context.Context) error {
	ctx, cancel := context.WithCancel(context.Background())
	r.cancel = cancel
	r.wg.Add(1)
	go func() {
		defer r.wg.Done()
		start := time.Now()
		timer := time.NewTicker(time.Second)
		defer timer.Stop()
		for i := 0; ; i++ {
			select {
			case <-ctx.Done():
				return
			case <-timer.C:
				r.seconds.Store(int64(time.Since(start) / time.Second))
				r.maintain(ctx, i%shardCount)
			}
		}
	}()
	return nil
}

// Seal 在等待服务读锁前取消后台维护，避免停服与补池互相等待。
func (r *Runtime) Seal() {
	if r.cancel != nil {
		r.cancel()
	}
}

func (r *Runtime) Stop(context.Context) error {
	r.Seal()
	r.wg.Wait()
	return r.Close()
}

func (r *Runtime) maintain(ctx context.Context, index int) {
	for _, s := range r.services {
		if s.sealed.Load() || !s.gate.TryRLock() {
			continue
		}
		for _, t := range s.tables {
			if ctx.Err() != nil || s.sealed.Load() {
				break
			}
			var err error
			if t.Strategy == Spread {
				err = t.refill(ctx)
			} else if t.IdleTimeout > 0 {
				err = t.sweep(index)
			}
			if err != nil && !s.sealed.Load() && ctx.Err() == nil {
				slog.Error("Actor 实例维护失败", "service", s.name, "kind", t.Members[0].kind, "error", err)
			}
		}
		s.gate.RUnlock()
	}
}

func (s *serviceRuntime) Init(context.Context) error { return nil }

func (s *serviceRuntime) Start(ctx context.Context) error {
	for _, t := range s.tables {
		for i, m := range t.Members {
			create, err := m.bind(s.scope)
			if err != nil {
				return err
			}
			t.factories = append(t.factories, create)
			t.Members[i] = Member{kind: m.kind}
		}
		if t.Strategy == Keyed {
			t.shards = make([]shard, shardCount)
		} else {
			t.slots = make([]atomic.Pointer[ExecutionGroup], t.PoolSize)
			if err := t.refill(ctx); err != nil {
				return err
			}
		}
	}
	s.scope = nil
	s.started = true
	s.gate.Unlock()
	return nil
}

func (s *serviceRuntime) Seal() {
	s.sealed.Store(true)
	if s.cancel != nil {
		s.cancel()
	}
}

// Quiesce 封闭该服务。超时后继续保留实例和依赖，下一次停服沿用原先的等待。
func (s *serviceRuntime) Quiesce(ctx context.Context) error {
	s.Seal()
	if !s.started {
		return nil
	}
	s.drain.Do(func() { go func() { s.gate.Lock(); close(s.done) }() })
	select {
	case <-s.done:
		return nil
	case <-ctx.Done():
		select {
		case <-s.done:
			return nil
		default:
			return ctx.Err()
		}
	}
}

func (s *serviceRuntime) Stop(ctx context.Context) error {
	if err := s.Quiesce(ctx); err != nil {
		return err
	}
	var err error
	for _, t := range s.tables {
		for i := range t.shards {
			for _, e := range t.shards[i].entries {
				err = errors.Join(err, t.dispose(ctx, e.group))
			}
		}
		for i := range t.slots {
			if g := t.slots[i].Load(); g != nil {
				err = errors.Join(err, t.dispose(ctx, g))
			}
		}
		t.shards, t.slots, t.factories = nil, nil, nil
	}
	s.scope, s.limiter = nil, nil
	return err
}

func (t *table) dispose(ctx context.Context, g *ExecutionGroup) error {
	if err := g.Drain(ctx); err != nil {
		return err
	}
	return t.release(g)
}

// Create 显式创建一个完整执行组，重复创建返回 ErrExists。
func (r *Runtime) Create(ctx context.Context, ref Ref) error {
	t, err := r.keyed(ctx, ref)
	if err != nil {
		return err
	}
	defer t.service.gate.RUnlock()
	_, err = t.get(ctx, ref.ID, true, false)
	return err
}

// Destroy 等待已接收的消息后逆序关闭所有成员。排空超时可再次调用，不会开放旧组。
func (r *Runtime) Destroy(ctx context.Context, ref Ref) error {
	t, err := r.keyed(ctx, ref)
	if err != nil {
		return err
	}
	defer t.service.gate.RUnlock()
	sh := t.shard(ref.ID)
	sh.RLock()
	e := sh.entries[ref.ID]
	if e == nil {
		sh.RUnlock()
		return ErrNotFound
	}
	g := e.group
	sh.RUnlock()
	if g == nil {
		return ErrBusy
	}
	if err = g.Drain(ctx); err != nil {
		return err
	}
	return t.remove(g)
}

func (r *Runtime) keyed(ctx context.Context, ref Ref) (*table, error) {
	if ctx == nil || !ref.Valid() {
		return nil, ErrInvalidRequest
	}
	if ctx.Value(actorContextKey{}) != nil {
		return nil, ErrForbidden
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	t := r.kinds[ref.Kind]
	if t == nil {
		return nil, ErrNotFound
	}
	if t.Strategy != Keyed {
		return nil, ErrInvalidRequest
	}
	if t.service.sealed.Load() || !t.service.gate.TryRLock() {
		return nil, ErrClosed
	}
	return t, nil
}
