package actor

import (
	"context"
	"fmt"
	"maps"
	"runtime/debug"
	"sync"
	"sync/atomic"
)

// Role 决定执行组的准入方式和允许的跨组方向。
type Role uint8

const (
	Gateway Role = iota + 1 // 按会话排队，只能同步进入玩家组。
	Player                  // 直接执行，不建立第二条玩家队列。
	Public                  // 普通请求排队，公共组之间只尝试立即执行。
)

// GroupConfig 用主 Actor 的 Ref 标识执行组。独立 Actor 只需提供自己的 Key。
type GroupConfig struct {
	Key      Ref         // 组的逻辑身份，同组成员共用。
	Role     Role        // 受信装配层指定的服务角色。
	Members  map[Ref]any // 已激活成员，构造时复制索引，实例仍由业务持有。
	Capacity int         // 含控制预留的最大等待条数，零值使用默认值。
	Reserve  int         // 普通消息不能占用的尾部容量，不改变 FIFO 顺序。
}

// ExecutionGroup 只在准入和交接时持锁。permit 非空表示执行权已被占用。
type ExecutionGroup struct {
	events    eventTable      // 所属类型共享的只读订阅表。
	service   *serviceRuntime // 工厂创建时绑定，提供来源服务和节点运行时。
	preferred *affinityRecord // 当前会话上次成功命中的目标。只在持有组执行权时读写。
	key       Ref             // 组身份，不依赖节点地址。
	role      Role            // 组的调用权限。
	members   map[Ref]any     // 组内只读成员表。
	limiter   *Limiter        // 所属服务的共享限制器。
	mu        sync.Mutex      // 保护执行权、邮箱、排空状态和统计。
	permit    *atomic.Int64   // 当前占用的服务额度，同时代表运行状态。
	box       *Mailbox        // 仅排队模式持有。
	drained   chan struct{}   // 非空即停止新准入，最后一个消费者退出时关闭。
	stats     GroupStats      // 当前组累计计数。
	spread    any             // 池化组唯一成员，业务身份取自本次请求。
	load      atomic.Int64    // 池化组运行中和排队总数，负数表示入口已关闭。
	clock     *atomic.Int64   // 空闲回收使用的节点运行秒数。
	idleSince int64           // 上一次进入空闲状态的秒数，受组锁保护。
}

func NewExecutionGroup(l *Limiter, cfg GroupConfig) (*ExecutionGroup, error) {
	if l == nil || l.current() == nil || !cfg.Key.Valid() || cfg.Role < Gateway || cfg.Role > Public {
		return nil, ErrInvalidRequest
	}
	for ref, member := range cfg.Members {
		if !ref.Valid() || member == nil {
			return nil, ErrInvalidRequest
		}
	}
	g := &ExecutionGroup{key: cfg.Key, role: cfg.Role, members: maps.Clone(cfg.Members), limiter: l}
	if cfg.Role == Player {
		if cfg.Capacity != 0 || cfg.Reserve != 0 {
			return nil, ErrInvalidRequest
		}
		return g, nil
	}
	if cfg.Capacity == 0 {
		cfg.Capacity = 64
	}
	if cfg.Reserve == 0 {
		cfg.Reserve = min(4, cfg.Capacity/4)
	}
	if cfg.Capacity < 1 || cfg.Reserve < 0 || cfg.Reserve >= cfg.Capacity {
		return nil, ErrInvalidRequest
	}
	g.box = &Mailbox{capacity: cfg.Capacity, reserve: cfg.Reserve}
	return g, nil
}

// Run 是已认证的根入口。组内使用 actor.Call，跨组使用目标组的 Call。
func (g *ExecutionGroup) Run(ctx context.Context, req Request, handle func(Context) error) error {
	return g.enter(ctx, req, handle, false)
}

// Control 只供受信生命周期操作使用，不越过在途任务和已经排队的普通请求。
func (g *ExecutionGroup) Control(ctx context.Context, req Request, handle func(Context) error) error {
	return g.enter(ctx, req, handle, true)
}

func (g *ExecutionGroup) enter(ctx context.Context, req Request, handle func(Context) error, control bool) error {
	if ctx == nil || handle == nil {
		return ErrInvalidRequest
	}
	if ctx.Value(actorContextKey{}) != nil {
		return ErrForbidden
	}
	if err := req.prepare(ctx); err != nil {
		return err
	}
	return g.dispatch(message{ctx: ctx, req: req, handle: handle}, control, g.role == Player)
}

// Call 挂起当前帧，保留调用方的服务额度和组执行权，目标组独立准入。
func (g *ExecutionGroup) Call(c Context, target Ref, handle func(Context) error) error {
	if !c.claim() {
		return ErrInactive
	}
	defer c.release()
	e := c.exec
	if handle == nil || !target.Valid() {
		return ErrInvalidRequest
	}
	if e.group == nil || e.eventAt != 0 {
		return ErrForbidden
	}
	if err := c.Err(); err != nil {
		return err
	}
	if err := e.checkTarget(target); err != nil {
		return err
	}
	for p := e; p != nil; p = p.previous {
		if p.group.key == g.key {
			return ErrReentrant
		}
	}
	from := e.group.role
	if !allowed(from, g.role) {
		return ErrForbidden
	}
	req := Request{Self: target, Caller: e.current().self, Origin: e.request.Origin, RequestID: e.request.RequestID}
	return g.dispatch(message{ctx: c.parent, req: req, handle: handle, previous: e}, false, from != Player)
}

func allowed(from, to Role) bool {
	return from == Gateway && to == Player || (from == Player || from == Public) && to == Public
}

type message struct {
	ctx      context.Context     // 根请求的真实截止时间和取消信号。
	req      Request             // 进入目标组时的请求身份。
	handle   func(Context) error // 在取得组执行权后调用的业务入口。
	invoke   Handler             // 运行时入口，取得执行权后才读取实例。
	previous *execution          // 同步等待中的上游调用路径。
}

// execute 将 panic 转换为带栈错误并隔离当前组，避免继续操作可能损坏的实例。
func (g *ExecutionGroup) execute(m message) (err error, fault, skipped bool) {
	defer func() {
		if v := recover(); v != nil {
			err = fmt.Errorf("%w: %v\n%s", ErrPanic, v, debug.Stack())
			fault = true
		}
	}()
	if err := m.ctx.Err(); err != nil {
		return err, false, true
	}
	handle := m.handle
	if invoke := m.invoke; invoke != nil {
		instance := g.spread
		if instance == nil {
			instance = g.members[m.req.Self]
		}
		handle = func(c Context) error { return invoke(instance, c) }
	}
	return run(m.ctx, &m.req, handle, g, m.previous), false, false
}

// Drain 封闭入口并等待已接收的消息。调用方超时不提前释放仍在执行的组。
func (g *ExecutionGroup) Drain(ctx context.Context) error {
	if ctx == nil {
		return ErrInvalidRequest
	}
	if ctx.Value(actorContextKey{}) != nil {
		return ErrForbidden
	}
	g.mu.Lock()
	if g.drained == nil {
		g.drained = make(chan struct{})
		if g.spread != nil {
			g.load.Store(-1)
		}
		if g.permit == nil {
			close(g.drained)
		}
	}
	done := g.drained
	g.mu.Unlock()
	// 已经排空时，即使清理预算刚好耗尽也能安全释放实例。
	select {
	case <-done:
		return nil
	default:
	}
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// 入口检查与空闲封闭使用同一把组锁。查到旧指针的请求仍须通过 submit。
func (g *ExecutionGroup) tryDrainIdle(cutoff int64) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.drained != nil || g.permit != nil || g.idleSince > cutoff {
		return false
	}
	g.drained = make(chan struct{})
	close(g.drained)
	return true
}

// GroupStats 可在业务运行期间读取，无需持有执行权。
type GroupStats struct {
	Running     bool   // 是否持有执行额度。
	Draining    bool   // 是否已封闭新请求。
	Pending     int    // 等待出队的消息数。
	PeakPending int    // 等待条数历史峰值。
	Accepted    uint64 // 已取得执行权或已入队的消息。
	Finished    uint64 // 已结束的消息，含出错、过期及隔离时退回的消息。
	Rejected    uint64 // 进入调度后因繁忙、队满或排空而拒绝的消息。
	Skipped     uint64 // 取消、过期或隔离后没有进入业务的消息。
	Panics      uint64 // 触发实例隔离的异常次数。
}

func (g *ExecutionGroup) Stats() GroupStats {
	g.mu.Lock()
	defer g.mu.Unlock()
	s := g.stats
	s.Running, s.Draining = g.permit != nil, g.drained != nil
	if g.box != nil {
		s.Pending = g.box.size
	}
	return s
}
