package app_test

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/mimis-s/mote/framework/app"
	"github.com/mimis-s/mote/framework/di"
)

func register(t *testing.T, scope *di.Container, providers ...di.Provider) {
	t.Helper()
	if err := scope.Add(providers...); err != nil {
		t.Fatal(err)
	}
}

func resolve[T any](t *testing.T, scope *di.Container) T {
	t.Helper()
	v, err := di.Resolve[T](scope)
	if err != nil {
		t.Fatal(err)
	}
	return v
}

type probe struct {
	name   string                              // 写入事件记录的组件名称。
	events *[]string                           // 多个组件共享的事件序列，用于校验启停顺序。
	hook   func(context.Context, string) error // 在指定阶段模拟失败、阻塞或检查上下文的回调。
}

func (p *probe) record(ctx context.Context, phase string) error {
	if p.events != nil {
		*p.events = append(*p.events, p.name+"."+phase)
	}
	if p.hook != nil {
		return p.hook(ctx, phase)
	}
	return nil
}

func (p *probe) Init(ctx context.Context) error  { return p.record(ctx, "init") }
func (p *probe) Start(ctx context.Context) error { return p.record(ctx, "start") }
func (p *probe) Drain(ctx context.Context) error { return p.record(ctx, "drain") }
func (p *probe) Stop(ctx context.Context) error  { return p.record(ctx, "stop") }
func (p *probe) Name() string                    { return p.name }

type factory[T any] func() (T, error)

func (f factory[T]) Constructor() (T, error) { return f() }

func supplyProbe(p *probe) factory[*probe] {
	return func() (*probe, error) { return p, nil }
}

type testDirectory struct {
	*probe            // 记录目录组件的启停顺序。
	lost   chan error // 模拟节点永久失去租约。
}

func (d *testDirectory) PublishServices(context.Context, []string) error { return nil }
func (d *testDirectory) Lost() <-chan error                              { return d.lost }

func TestLeaseLostBeforeReady(t *testing.T) {
	node := di.NewNode()
	lost := make(chan error, 1)
	cause := errors.New("发布期间失去租约")
	lost <- cause
	register(t, node, di.SingleProvide(factory[*testDirectory](func() (*testDirectory, error) {
		return &testDirectory{probe: &probe{}, lost: lost}, nil
	})))
	a := app.New(node)
	if err := a.Start(context.Background()); !errors.Is(err, cause) {
		t.Fatal(err)
	}
	select {
	case <-a.Ready():
		t.Fatal("已失权的节点不应开启消费")
	default:
	}
}

type testEntrance struct {
	*probe // 记录启动和回滚顺序。
}

func (e *testEntrance) BeforePublish(ctx context.Context, fail func(error)) error {
	fail(e.record(ctx, "open"))
	return nil
}

func TestEntranceFailureRollsBackServices(t *testing.T) {
	var events []string
	failure := errors.New("入口提前退出")
	node := di.NewNode()
	register(t, node, di.SingleProvide(factory[*testEntrance](func() (*testEntrance, error) {
		return &testEntrance{&probe{name: "node", events: &events, hook: func(_ context.Context, phase string) error {
			if phase == "open" {
				return failure
			}
			return nil
		}}}, nil
	})))
	register(t, node.Service("player"), di.ScopeProvide(supplyProbe(&probe{name: "player", events: &events})))
	a := app.New(node)
	if err := a.Start(context.Background()); !errors.Is(err, failure) {
		t.Fatal(err)
	}
	want := []string{"node.init", "node.start", "player.init", "player.start", "node.open", "player.stop", "node.stop"}
	if !reflect.DeepEqual(events, want) {
		t.Fatal(events)
	}
}

func TestDuplicateDirectoryRejectedBeforeInit(t *testing.T) {
	type another struct{ *testDirectory }
	var events []string
	node := di.NewNode()
	newDirectory := func() *testDirectory { return &testDirectory{probe: &probe{events: &events}} }
	register(t, node,
		di.SingleProvide(factory[*testDirectory](func() (*testDirectory, error) { return newDirectory(), nil })),
		di.SingleProvide(factory[*another](func() (*another, error) { return &another{newDirectory()}, nil })),
	)
	if err := app.New(node).Start(context.Background()); err == nil || len(events) != 0 {
		t.Fatalf("重复目录应在初始化前失败，得到 %v，事件 %v", err, events)
	}
}

type guardedEntrance struct {
	*probe                // 记录组件的启停。
	sealed  bool          // 入口是否已停止接收请求。
	release chan struct{} // 模拟尚未退出的业务处理。
}

func (g *guardedEntrance) Seal() { g.sealed = true }

func (g *guardedEntrance) Quiesce(ctx context.Context) error {
	if !g.sealed {
		return errors.New("入口尚未封闭")
	}
	select {
	case <-g.release:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func TestRollbackQuiesceRetry(t *testing.T) {
	node := di.NewNode()
	var events []string
	g := &guardedEntrance{probe: &probe{name: "gate", events: &events}, release: make(chan struct{})}
	failure := errors.New("监听失败")
	register(t, node,
		di.SingleProvide(factory[*guardedEntrance](func() (*guardedEntrance, error) { return g, nil })),
		di.SingleProvide(factory[*testEntrance](func() (*testEntrance, error) {
			return &testEntrance{&probe{hook: func(_ context.Context, op string) error {
				if op == "open" {
					return failure
				}
				return nil
			}}}, nil
		})),
	)
	a := app.New(node)
	a.StopTimeout = 30 * time.Millisecond
	if err := a.Start(context.Background()); !errors.Is(err, failure) || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("启动错误和等待超时应同时保留: %v", err)
	}
	checkEvents(t, events, "gate.init", "gate.start")
	close(g.release)
	if err := a.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}
	checkEvents(t, events, "gate.init", "gate.start", "gate.stop")
}

func TestRunReturnsOnLeaseLossDuringUse(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	node := di.NewNode()
	d := &testDirectory{probe: &probe{}, lost: make(chan error, 1)}
	g := &guardedEntrance{probe: &probe{}, release: make(chan struct{})}
	close(g.release)
	register(t, node,
		di.SingleProvide(factory[*guardedEntrance](func() (*guardedEntrance, error) { return g, nil })),
		di.SingleProvide(factory[*testDirectory](func() (*testDirectory, error) { return d, nil })),
		di.TransientProvide(factory[*probe](func() (*probe, error) { return &probe{}, nil })),
	)
	a := app.New(node)
	a.StopTimeout = 30 * time.Millisecond
	done := make(chan error, 1)
	go func() { done <- a.Run(ctx) }()
	select {
	case <-a.Ready():
	case err := <-done:
		t.Fatal(err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	lost := errors.New("租约失效")
	// 在途回调阻止容器关闭，Run 仍应在自动停服超时后返回。
	err := di.Use(ctx, node, func(*probe) error {
		d.lost <- lost
		select {
		case err := <-done:
			if !g.sealed || a.IsReady() {
				t.Error("失权后等待 DI 时入口仍然开放")
			}
			if !errors.Is(err, lost) || !errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("停服原因不完整 %v", err)
			}
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := a.Stop(ctx); !errors.Is(err, lost) || errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("回调结束后重试停服失败 %v", err)
	}
}

func checkEvents(t *testing.T, got []string, want ...string) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("执行顺序为 %v，期望 %v", got, want)
	}
}

func startNode(t *testing.T, node *di.Container) *app.Application {
	t.Helper()
	a := app.New(node)
	if err := a.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	return a
}

type named interface{ Name() string }
type adapter struct {
	source named // 通过接口注入的上游组件。
}
type adapterCtor struct{}

func (adapterCtor) Constructor(n named) (*adapter, error) { return &adapter{n}, nil }

type worker struct {
	*probe // 记录下游组件的生命周期事件。
}
type workerCtor struct {
	events *[]string // 构造工作组件时传入的共享事件序列。
}

func (w workerCtor) Constructor(a *adapter) (*worker, error) {
	return &worker{&probe{name: a.source.Name() + "-worker", events: w.events}}, nil
}

func TestManagedDependencyOrder(t *testing.T) {
	ctx := context.Background()
	var events []string
	node := di.NewNode()
	// 通过普通包装和接口别名依赖最后登记的组件。
	register(t, node,
		di.SingleProvide(workerCtor{&events}),
		di.Provide(adapterCtor{}),
		di.Bind[named, *probe](),
		di.Bind[app.Component, *probe](),
		di.SingleProvide(supplyProbe(&probe{name: "db", events: &events})),
	)
	a := app.New(node)
	if err := node.Build(); err != nil || len(events) != 0 {
		t.Fatalf("构建只应装配组件，得到 %v, %v", err, events)
	}
	for i := 0; i < 2; i++ {
		if err := a.Start(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if resolve[app.Component](t, node) != resolve[*probe](t, node) {
		t.Fatal("接口别名应复用受管实例")
	}
	for i := 0; i < 2; i++ {
		if err := a.Stop(ctx); err != nil {
			t.Fatal(err)
		}
	}
	checkEvents(t, events, "db.init", "db.start", "db-worker.init", "db-worker.start",
		"db-worker.drain", "db.drain", "db-worker.stop", "db.stop")
	if err := a.Start(ctx); err == nil {
		t.Fatal("已经释放的组件不能重新启动")
	}
}

func TestManagedRollback(t *testing.T) {
	for _, phase := range []string{"init", "start"} {
		t.Run(phase, func(t *testing.T) {
			var events []string
			failure, cleanup := errors.New("启动失败"), errors.New("清理失败")
			node := di.NewNode()
			register(t, node, di.SingleProvide(supplyProbe(&probe{name: "db", events: &events})))
			register(t, node.Service("player"), di.ScopeProvide(supplyProbe(&probe{name: "player", events: &events,
				hook: func(_ context.Context, op string) error {
					if op == "stop" {
						return cleanup
					}
					return nil
				}})))
			register(t, node.Service("world"), di.ScopeProvide(supplyProbe(&probe{name: "world", events: &events,
				hook: func(_ context.Context, op string) error {
					if op == phase {
						return failure
					}
					return nil
				}})))
			register(t, node.Service("late"), di.ScopeProvide(supplyProbe(&probe{name: "late", events: &events})))
			if err := node.Build(); err != nil {
				t.Fatal(err)
			}
			a := app.New(node)
			err := a.Start(context.Background())
			if !errors.Is(err, failure) || !errors.Is(err, cleanup) || !strings.Contains(err.Error(), "world/") {
				t.Fatalf("未保留原始错误、作用域及回滚错误：%v", err)
			}
			if err := a.Stop(context.Background()); !errors.Is(err, cleanup) {
				t.Fatalf("重复停止结果为 %v", err)
			}
			want := []string{"db.init", "db.start", "player.init", "player.start", "world.init"}
			if phase == "start" {
				want = append(want, "world.start", "world.stop")
			}
			checkEvents(t, events, append(want, "player.stop", "db.stop")...)
		})
	}
}

type resource func() error

func (r resource) Close() error { return r() }

type managedConnection struct {
	*probe // 用于区分应用调用 Stop 和容器调用 Close 的探针。
}

func (c *managedConnection) Close() error { return c.record(context.Background(), "close") }

func TestRollbackOnlyClosesUninitializedComponents(t *testing.T) {
	var events []string
	node := di.NewNode()
	failure := errors.New("初始化失败")
	register(t, node, di.SingleProvide(factory[*managedConnection](func() (*managedConnection, error) {
		return &managedConnection{&probe{name: "first", events: &events, hook: func(_ context.Context, phase string) error {
			if phase == "init" {
				return failure
			}
			return nil
		}}}, nil
	})))
	register(t, node.Service("later"), di.ScopeProvide(factory[*managedConnection](func() (*managedConnection, error) {
		return &managedConnection{&probe{name: "later", events: &events}}, nil
	})))
	if err := app.New(node).Start(context.Background()); !errors.Is(err, failure) {
		t.Fatal(err)
	}
	checkEvents(t, events, "first.init", "later.close")
}

func TestRollbackClosesOnlyOwnedResources(t *testing.T) {
	var events []string
	node := di.NewNode()
	closer := func(name string) factory[resource] {
		return func() (resource, error) {
			return func() error { events = append(events, name+".close"); return nil }, nil
		}
	}
	failure := errors.New("启动失败")
	register(t, node, di.SingleProvide(closer("connection")),
		di.SingleProvide(factory[*managedConnection](func() (*managedConnection, error) {
			return &managedConnection{&probe{name: "managed", events: &events, hook: func(_ context.Context, phase string) error {
				if phase == "start" {
					return failure
				}
				return nil
			}}}, nil
		})))
	register(t, node.Service("later"), di.ScopeProvide(closer("session")))
	if err := app.New(node).Start(context.Background()); !errors.Is(err, failure) {
		t.Fatal(err)
	}
	checkEvents(t, events, "managed.init", "managed.start", "managed.stop", "session.close", "connection.close")
}

type config struct {
	name string // 区分节点和服务配置来源的名称。
}

func TestUseWaitsForReadinessAndRespectsServiceShutdown(t *testing.T) {
	ctx := context.Background()
	node := di.NewNode()
	player := node.Service("player")
	world := node.Service("world")
	created := 0
	register(t, node, di.TransientProvide(factory[*probe](func() (*probe, error) {
		created++
		return &probe{}, nil
	})))
	use := func(scope *di.Container) error {
		return di.Use(ctx, scope, func(*probe) error { return nil })
	}
	register(t, world, di.ScopeProvide(supplyProbe(&probe{
		hook: func(_ context.Context, phase string) error {
			if phase == "start" && (use(player) == nil || created != 0) {
				t.Fatal("应用就绪前不应创建一次性对象")
			}
			return nil
		},
	})))
	a := startNode(t, node)
	if err := use(player); err != nil {
		t.Fatal(err)
	}
	if err := a.StopService(ctx, "player"); err != nil {
		t.Fatal(err)
	}
	if use(player) == nil || created != 1 {
		t.Fatal("服务已关闭，不能再借用节点的一次性对象")
	}
	if err := use(node); err != nil || created != 2 {
		t.Fatalf("节点仍应可用，得到 %v，创建次数 %d", err, created)
	}
	if err := a.Stop(ctx); err != nil {
		t.Fatal(err)
	}
}

type taskConstructor struct {
	events *[]string // 每次创建任务时共用的事件记录。
}

func (f taskConstructor) Constructor(cfg *config) (*probe, error) {
	return &probe{name: cfg.name, events: f.events}, nil
}

func TestUseCreatesAndReleasesEachInstance(t *testing.T) {
	ctx := context.Background()
	var events []string
	node := di.NewNode()
	player, world := node.Service("player"), node.Service("world")
	register(t, node, di.TransientProvide(taskConstructor{&events}), di.Supply(&config{"node"}))
	register(t, player, di.TransientProvide(taskConstructor{&events}), di.Supply(&config{"player"}))
	register(t, world, di.Supply(&config{"world"}))
	a := startNode(t, node)
	if _, err := di.Resolve[*probe](player); err == nil {
		t.Fatal("一次性实例不能从缓存获取")
	}
	var previous *probe
	for _, scope := range []*di.Container{player, player, world} {
		err := di.Use(ctx, scope, func(p *probe) error {
			if p == previous {
				t.Fatal("不能复用上一次的组件")
			}
			previous = p
			return p.record(ctx, "use")
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	if err := a.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	checkEvents(t, events,
		"player.init", "player.start", "player.use", "player.drain", "player.stop",
		"player.init", "player.start", "player.use", "player.drain", "player.stop",
		"node.init", "node.start", "node.use", "node.drain", "node.stop")
}

func TestUseChecksScopeAndContext(t *testing.T) {
	ctx := context.Background()
	node := di.NewNode()
	player := node.Service("player")
	register(t, node, di.TransientProvide(supplyProbe(nil)))
	register(t, player, di.Supply(&probe{}))
	fn := func(*probe) error { t.Fatal("不应调用回调"); return nil }
	if err := di.Use(ctx, node, fn); err == nil {
		t.Fatal("构建前不能使用")
	}
	a := startNode(t, node)
	if err := di.Use(ctx, player, fn); err == nil {
		t.Fatal("服务内的普通绑定应覆盖节点的一次性绑定")
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if err := di.Use(canceled, node, fn); !errors.Is(err, context.Canceled) {
		t.Fatalf("预期取消，得到 %v", err)
	}
	if err := a.Stop(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestUseFailure(t *testing.T) {
	failure, cleanup := errors.New("任务失败"), errors.New("释放失败")
	for _, tc := range []struct {
		phase string   // 模拟一次性任务失败的阶段。
		want  []string // 失败后预期执行的钩子及其顺序。
	}{
		{"construct", nil},
		{"nil", nil},
		{"init", []string{"task.init"}},
		{"start", []string{"task.init", "task.start", "task.stop"}},
		{"use", []string{"task.init", "task.start", "task.use", "task.drain", "task.stop"}},
	} {
		t.Run(tc.phase, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			var events []string
			node := di.NewNode()
			register(t, node, di.TransientProvide(factory[*probe](func() (*probe, error) {
				switch tc.phase {
				case "construct":
					return nil, failure
				case "nil":
					return nil, nil
				}
				return &probe{name: "task", events: &events, hook: func(ctx context.Context, op string) error {
					if op == tc.phase {
						cancel()
						return failure
					}
					if ctx.Err() != nil {
						t.Fatal("一次性组件清理不应沿用已取消的上下文")
					}
					if op == "stop" {
						return cleanup
					}
					return nil
				}}, nil
			})))
			startNode(t, node)
			err := di.Use(ctx, node, func(p *probe) error { return p.record(ctx, "use") })
			if err == nil || (tc.phase != "nil" && !errors.Is(err, failure)) {
				t.Fatalf("未保留 %s 错误：%v", tc.phase, err)
			}
			if errors.Is(err, cleanup) != (tc.phase == "start" || tc.phase == "use") {
				t.Fatalf("清理错误不符合预期：%v", err)
			}
			checkEvents(t, events, tc.want...)
		})
	}
}

func TestUsePanicReleasesInstance(t *testing.T) {
	ctx := context.Background()
	node := di.NewNode()
	var events []string
	register(t, node, di.TransientProvide(taskConstructor{&events}), di.Supply(&config{"task"}))
	a := startNode(t, node)
	func() {
		defer func() {
			if recover() != "panic" {
				t.Fatal("回调 panic 应继续传播")
			}
		}()
		_ = di.Use(ctx, node, func(*probe) error { panic("panic") })
	}()
	if err := a.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	checkEvents(t, events, "task.init", "task.start", "task.drain", "task.stop")
}

func TestStopWaitsForConcurrentUse(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	node := di.NewNode()
	player := node.Service("player")
	var events []string
	register(t, node, di.SingleProvide(supplyProbe(&probe{name: "shared", events: &events})))
	register(t, player, di.TransientProvide(factory[*probe](func() (*probe, error) { return &probe{}, nil })))
	a := startNode(t, node)
	entered, release := make(chan struct{}, 2), make(chan struct{})
	results := make(chan error, 2)
	for i := 0; i < 2; i++ {
		go func() {
			results <- di.Use(ctx, player, func(*probe) error {
				entered <- struct{}{}
				select {
				case <-release:
					return nil
				case <-ctx.Done():
					return ctx.Err()
				}
			})
		}()
	}
	for i := 0; i < 2; i++ {
		select {
		case <-entered:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	expired, abort := context.WithCancel(ctx)
	abort()
	if err := a.Stop(expired); !errors.Is(err, context.Canceled) {
		t.Fatalf("等待在途回调应超时：%v", err)
	}
	checkEvents(t, events, "shared.init", "shared.start")
	if err := di.Use(ctx, player, func(*probe) error { return nil }); err == nil {
		t.Fatal("已开始停服，不应接受新回调")
	}
	done := make(chan error, 2)
	for i := 0; i < 2; i++ {
		go func() { done <- a.Stop(ctx) }()
	}
	close(release)
	for i := 0; i < 2; i++ {
		if err := <-results; err != nil {
			t.Fatal(err)
		}
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
	checkEvents(t, events, "shared.init", "shared.start", "shared.drain", "shared.stop")
}
