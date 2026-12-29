package clock

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/mimis-s/mote/framework/app"
	"github.com/mimis-s/mote/framework/di"
)

// Options 由节点启动入口提供，同一注册域的节点应使用相同的校准周期。
type Options struct {
	PollInterval time.Duration  // 校准周期，默认 5 秒，调时提前两个周期提交。
	AllowChanges bool           // 仅受信任的管理节点允许提交调时，默认只读。
	Notifier     Notifier       // 优先使用显式广播器，其次由 DI 注入，缺省只轮询。
	OnChange     func(Snapshot) // 新版本生效后在后台串行调用，适合通知调度器。
	Logger       *slog.Logger   // 可选日志，默认使用 slog.Default。
}

// Cluster 持有进程内共享时钟和管理权限。业务通过 GameClock 读取。
type Cluster struct {
	bus     Notifier                 // 启动时选定的变更广播器，停止前保持不变。
	store   Store                    // 共享快照的权威存储。
	opts    Options                  // 启动时确定的同步参数。
	current atomic.Pointer[timeline] // 业务读取路径只访问本地快照。
	mu      sync.Mutex               // 串行发布本地快照，锁内不访问网络。
	wake    chan struct{}            // 校准或本地写入后唤醒生效检查。
	refresh chan struct{}            // 合并来自广播的同步请求。
	life    sync.Mutex               // 串行启停，保护运行上下文和在途操作登记。
	run     context.Context          // 启动成功后可用，停服时取消。
	cancel  context.CancelFunc       // 取消后台同步及管理请求。
	done    chan struct{}            // 后台任务和在途操作全部退出后关闭。
	ops     sync.WaitGroup           // 在途管理请求，停服后禁止新增。
}

func NewCluster(store Store, opts Options) (*Cluster, error) {
	if store == nil {
		return nil, errors.New("clock: cluster requires a store")
	}
	if opts.PollInterval == 0 {
		opts.PollInterval = 5 * time.Second
	}
	if opts.PollInterval < time.Millisecond || opts.PollInterval > time.Hour {
		return nil, errors.New("clock: invalid poll interval")
	}
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	return &Cluster{store: store, opts: opts, wake: make(chan struct{}, 1), refresh: make(chan struct{}, 1)}, nil
}

// Register 让 Application 先启动同步任务，再启动依赖只读时钟的组件。
func (c *Cluster) Register(b *app.Builder) {
	b.Add(di.SingleProvide(clusterFactory{c}), di.Provide(viewFactory{}))
}

type clusterFactory struct {
	cluster *Cluster // 调用方保留控制器，DI 只登记私有生命周期适配器。
}

type managedClock struct {
	notifier Notifier // 节点提供的可选广播器。
	*Cluster          // 接入应用启停，业务通过 viewFactory 取得独立的只读视图。
}

func (f clusterFactory) Constructor(bus di.Optional[Notifier]) (*managedClock, error) {
	return &managedClock{Cluster: f.cluster, notifier: bus.Value}, nil
}
func (m *managedClock) Start(ctx context.Context) error { return m.start(ctx, m.notifier) }
func (*managedClock) Init(context.Context) error        { return nil }

type viewFactory struct{}

func (viewFactory) Constructor(c *managedClock) (GameClock, error) { return c.Clock(), nil }

type clusterView struct {
	c *Cluster // 隐藏调时和启停权限。
}

// Clock 可在构造时注入，必须在 Start 成功后读取。
func (c *Cluster) Clock() GameClock { return clusterView{c} }

func (v clusterView) Now() time.Time {
	now := time.Now()
	return v.c.load().at(now)
}

func (v clusterView) Unix() int64      { return v.Now().Unix() }
func (v clusterView) UnixMilli() int64 { return v.Now().UnixMilli() }
func (v clusterView) Rate() int64 {
	now := time.Now()
	l := v.c.load()
	return l.snapshot.active(l.wall(now)).Rate
}

func (c *Cluster) load() *timeline {
	if l := c.current.Load(); l != nil {
		return l
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if l := c.current.Load(); l != nil {
		return l
	}
	panic("clock: read before initial synchronization")
}

// Snapshot 返回已加载的完整计划，未启动时版本为零。
func (c *Cluster) Snapshot() Snapshot {
	c.mu.Lock()
	defer c.mu.Unlock()
	if l := c.current.Load(); l != nil {
		return l.snapshot
	}
	return Snapshot{}
}

func signal(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}

// 旧响应不能覆盖新版本。同版本不同内容意味着权威记录异常。
func (c *Cluster) install(s Snapshot) error {
	if !s.valid() {
		return ErrInvalid
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	prev := c.current.Load()
	if prev != nil && s.Revision <= prev.snapshot.Revision {
		if s.Revision < prev.snapshot.Revision {
			return ErrConflict
		}
		if s != prev.snapshot {
			return ErrInvalid
		}
		return nil
	}
	c.current.Store(nil)
	next := &timeline{snapshot: s, sample: time.Now()}
	if prev != nil {
		next.floor = prev.at(next.sample)
		// 同一进程终身沿用首次采样的时间基准。重新采样墙钟会把两种时钟的
		// 微小精度差放大为虚假的时间回退，即使新计划尚未生效。
		next.sample = prev.sample
	}
	c.current.Store(next)
	if c.opts.OnChange != nil {
		signal(c.wake)
	}
	return nil
}

const operationTimeout = 5 * time.Second

func (c *Cluster) reload(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	s, err := c.store.Load(ctx)
	if err != nil {
		return err
	}
	return c.install(s)
}

// 迟到的暂停可能使本机曾读到的时间超过暂停点。保留读数下界，结算方可据此暂停提交。
func (c *Cluster) checkTime() error {
	l := c.load()
	if l.project(time.Now()).Before(l.floor) {
		return ErrAhead
	}
	return nil
}

// Start 先订阅再读库，启动期间收到的通知由后台循环合并处理。
func (c *Cluster) Start(ctx context.Context) error { return c.start(ctx, nil) }

func (c *Cluster) start(ctx context.Context, bus Notifier) error {
	c.life.Lock()
	defer c.life.Unlock()
	if c.run != nil {
		return errors.New("clock: already started")
	}
	run, cancel := context.WithCancel(context.Background())
	var unsubscribe func()
	if c.opts.Notifier != nil {
		bus = c.opts.Notifier
	}
	if bus != nil {
		var err error
		stop := context.AfterFunc(ctx, cancel)
		unsubscribe, err = bus.Subscribe(run, func(s Snapshot) {
			if s.Revision > c.Snapshot().Revision {
				signal(c.refresh)
			}
		})
		if !stop() && err == nil {
			err = ctx.Err()
		}
		if err != nil {
			cancel()
			if unsubscribe != nil {
				unsubscribe()
			}
			return err
		}
	}
	if err := c.reload(ctx); err != nil {
		cancel()
		if unsubscribe != nil {
			unsubscribe()
		}
		return err
	}
	c.bus = bus
	c.run, c.cancel, c.done = run, cancel, make(chan struct{})
	initial := c.load()
	go func() {
		c.loop(run, initial)
		if unsubscribe != nil {
			unsubscribe()
		}
		c.ops.Wait()
		close(c.done)
	}()
	return nil
}

func (c *Cluster) Stop(ctx context.Context) error {
	c.life.Lock()
	if c.cancel == nil {
		c.life.Unlock()
		return nil
	}
	c.cancel()
	done := c.done
	c.life.Unlock()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// 每次管理操作同时受调用方、节点生命周期和存储超时约束。
func (c *Cluster) begin(ctx context.Context) (context.Context, func(), error) {
	c.life.Lock()
	defer c.life.Unlock()
	if c.run == nil || c.run.Err() != nil {
		return nil, nil, ErrStopped
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	c.ops.Add(1)
	op, cancel := context.WithTimeout(ctx, operationTimeout)
	stop := context.AfterFunc(c.run, cancel)
	return op, func() {
		stop()
		cancel()
		c.ops.Done()
	}, nil
}

// Refresh 主动校准，用于管理操作或结算前检查。普通读时无需调用。
func (c *Cluster) Refresh(ctx context.Context) error {
	ctx, done, err := c.begin(ctx)
	if err != nil {
		return err
	}
	defer done()
	if err := c.reload(ctx); err != nil {
		return err
	}
	return c.checkTime()
}

// Advance 按指定版本提交快进。集群时间以毫秒为单位，禁止静默截断。
func (c *Cluster) Advance(ctx context.Context, revision uint64, d time.Duration) error {
	if d < 0 {
		return ErrBackward
	}
	if d%time.Millisecond != 0 {
		return errors.New("clock: advance requires whole milliseconds")
	}
	return c.change(ctx, revision, func(a *Anchor) { a.GameMillis += d.Milliseconds() })
}

// SetRate 调整倍率，设为零保留暂停前的倍率。
func (c *Cluster) SetRate(ctx context.Context, revision uint64, rate int64) error {
	if rate < 0 || rate > MaxRate {
		return ErrRate
	}
	return c.change(ctx, revision, func(a *Anchor) {
		a.Rate = rate
		if rate != 0 {
			a.ResumeRate = rate
		}
	})
}

func (c *Cluster) Pause(ctx context.Context, revision uint64) error {
	return c.SetRate(ctx, revision, 0)
}

func (c *Cluster) Resume(ctx context.Context, revision uint64) error {
	return c.change(ctx, revision, func(a *Anchor) { a.Rate = a.ResumeRate })
}

// 以调用方看到的版本为前提。超时重试同一版本不会重复快进。
func (c *Cluster) change(ctx context.Context, revision uint64, edit func(*Anchor)) error {
	if !c.opts.AllowChanges {
		return ErrReadOnly
	}
	ctx, done, err := c.begin(ctx)
	if err != nil {
		return err
	}
	defer done()
	if err := c.reload(ctx); err != nil {
		return err
	}
	prev := c.Snapshot()
	if prev.Revision != revision {
		return ErrConflict
	}
	now := c.load().wall(time.Now())
	if prev.Next.RealMillis > now.UnixMilli() {
		return ErrPending
	}
	current := prev.active(now)
	at := now.Add(2 * c.opts.PollInterval).UnixMilli()
	// 向上取整，避免低倍率运行时切换锚点丢失不足一毫秒的进度。
	game := current.at(time.UnixMilli(at)).Add(time.Millisecond - time.Nanosecond)
	base := Anchor{RealMillis: at, GameMillis: game.UnixMilli(), Rate: current.Rate, ResumeRate: current.ResumeRate}
	next := base
	edit(&next)
	if next == base {
		return nil
	}
	s := Snapshot{Revision: revision + 1, Current: current, Next: next}
	if !s.valid() {
		return ErrInvalid
	}
	if err := c.store.CompareAndSwap(ctx, revision, s); err != nil {
		return err
	}
	// 已确认的提交不能因广播失败回滚，漏收的节点通过下一轮校准恢复。
	if err := c.install(s); err != nil && !errors.Is(err, ErrConflict) {
		return err
	}
	if bus := c.bus; bus != nil {
		if err := bus.Publish(ctx, s); err != nil {
			c.opts.Logger.Warn("游戏时钟已保存，广播失败", "revision", s.Revision, "error", err)
		}
	}
	return nil
}

func (c *Cluster) loop(ctx context.Context, initial *timeline) {
	poll := time.NewTicker(c.opts.PollInterval)
	defer poll.Stop()
	// 启动时已有的生效状态由业务初始化读取。只通知此后生效的变更。
	notified := initial.snapshot.Revision
	if initial.snapshot.Next.RealMillis > initial.sample.UnixMilli() {
		notified--
	}
	var failed bool
	for ctx.Err() == nil {
		l := c.load()
		s := l.snapshot
		var due <-chan time.Time
		if c.opts.OnChange != nil && s.Revision > notified {
			wait := time.UnixMilli(s.Next.RealMillis).Sub(l.wall(time.Now()))
			if wait > 0 {
				due = time.After(wait)
			} else {
				notified = s.Revision
				c.notify(s)
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-due:
			continue
		case <-c.wake:
			continue
		case <-poll.C:
		case <-c.refresh:
		}
		err := c.reload(ctx)
		if err == nil {
			err = c.checkTime()
		}
		if err != nil && !failed && ctx.Err() == nil {
			c.opts.Logger.Warn("游戏时钟校准失败，保留本地计划", "error", err)
		} else if err == nil && failed {
			c.opts.Logger.Info("游戏时钟校准恢复")
		}
		failed = err != nil
	}
}

func (c *Cluster) notify(s Snapshot) {
	defer func() {
		if recover() != nil {
			c.opts.Logger.Error("游戏时钟变更回调异常", "revision", s.Revision)
		}
	}()
	c.opts.OnChange(s)
}
