package actor

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mimis-s/mote/framework/app"
	"github.com/mimis-s/mote/framework/config"
	"github.com/mimis-s/mote/framework/di"
	"github.com/mimis-s/mote/framework/tracing"
)

type testActor struct {
	id    int64        // 玩家编号或槽位编号。
	close func() error // 验证资源关闭时机。
}

func (a *testActor) Close() error {
	if a.close != nil {
		return a.close()
	}
	return nil
}
func (a *testActor) read(c Context, _ int) (int64, error) { return a.id, nil }

type testDeps struct {
	Limiter *Limiter // 验证工厂从服务作用域装配。
}

func testMember(kind string) Member {
	return Factory(kind, func(_ context.Context, id int64, d *testDeps) (*testActor, error) {
		if d.Limiter == nil {
			return nil, ErrInvalidRequest
		}
		return &testActor{id: id}, nil
	})
}

func definition(role Role, kinds ...string) Definition {
	d := Definition{Role: role}
	for _, kind := range kinds {
		d.Members = append(d.Members, testMember(kind))
	}
	return d
}

func poolDef(kind string, n int) Definition {
	d := definition(Public, kind)
	d.Strategy, d.PoolSize = Spread, n
	return d
}

func setupRuntime(t testing.TB, defs ...Definition) (*Runtime, *app.Application, *Limiter) {
	t.Helper()
	return setupTracedRuntime(t, nil, defs...)
}

func setupTracedRuntime(t testing.TB, tr tracing.Provider, defs ...Definition) (*Runtime, *app.Application, *Limiter) {
	t.Helper()
	node := di.NewNode()
	if tr != nil {
		check(t, node.Add(di.Supply[tracing.Provider](tr)))
	}
	check(t, node.Add(di.Single[*Runtime]()))
	scope := node.Service("game")
	l, err := NewLimiter(DefaultLimits())
	check(t, err)
	check(t, scope.Add(di.Supply(l)))
	check(t, Register(scope, defs...))
	a := app.New(node)
	check(t, a.Start(context.Background()))
	t.Cleanup(func() {
		if err := a.Stop(context.Background()); err != nil {
			t.Error(err)
		}
	})
	r, err := di.Resolve[*Runtime](node)
	check(t, err)
	return r, a, l
}

func check(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func task(ref Ref) Request      { return Request{Origin: ref, Self: ref, RequestID: 123} }
func ignore(any, Context) error { return nil }

func TestRuntimeRegistrationRollback(t *testing.T) {
	ctx := context.Background()
	if Register(nil) != ErrInvalidRequest {
		t.Fatal("未校验空声明")
	}
	for _, d := range []Definition{{}, poolDef("Activity", 0), {Role: Player, Members: []Member{Factory[testActor, testDeps]("Player", nil)}}, definition(Public, "/bad")} {
		if err := Register(di.NewNode().Service("bad"), d); !errors.Is(err, ErrInvalidRequest) {
			t.Fatal(err)
		}
	}
	build := func(defs ...Definition) *di.Container {
		node := di.NewNode()
		check(t, node.Add(di.Single[*Runtime]()))
		scope := node.Service("player")
		check(t, scope.Add(di.ScopeProvide(LimitSection("limits"))))
		check(t, Register(scope, defs...))
		return node
	}
	if err := build(definition(Player, "Player"), definition(Public, "Player")).Build(); err == nil {
		t.Fatal("重复类型")
	}
	bad := definition(Player, "Hero")
	bad.Capacity = 1
	if err := build(bad).Build(); err == nil {
		t.Fatal("Player 不允许邮箱")
	}
	var closed int
	d := poolDef("Activity", 4)
	d.Members[0] = Factory("Activity", func(_ context.Context, id int64, _ *testDeps) (*testActor, error) {
		if id == 3 {
			return nil, ErrBusy
		}
		return &testActor{close: func() error { closed++; return nil }}, nil
	})
	if err := app.New(build(d)).Start(ctx); !errors.Is(err, ErrBusy) || closed != 2 {
		t.Fatal(err, closed)
	}
	if !errors.Is(closeInstance(&testActor{close: func() error { panic("关闭失败") }}), ErrPanic) || closeInstance(struct{}{}) != nil {
		t.Fatal("异常清理")
	}
}

func TestRuntimeStopRetry(t *testing.T) {
	ref := Ref{"Session", 8}
	var closed atomic.Bool
	d := definition(Gateway, "Session")
	d.Members[0] = Factory("Session", func(context.Context, int64, *testDeps) (*testActor, error) {
		return &testActor{close: func() error { closed.Store(true); return nil }}, nil
	})
	r, a, _ := setupRuntime(t, d)
	entered, release := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	done := make(chan error, 1)
	go func() {
		done <- r.Run(context.Background(), task(ref), func(any, Context) error { close(entered); <-release; return nil })
	}()
	<-entered
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	if err := a.StopService(ctx, "game"); !errors.Is(err, context.DeadlineExceeded) || closed.Load() {
		t.Fatal(err)
	}
	unblock()
	check(t, <-done)
	check(t, a.StopService(context.Background(), "game"))
	if !closed.Load() {
		t.Fatal("未释放玩家资源")
	}
}

func TestRuntimeSealBeforeDIWait(t *testing.T) {
	ctx := context.Background()
	node := di.NewNode()
	check(t, node.Add(di.Single[*Runtime](), di.Transient[*struct{}]()))
	scope := node.Service("game")
	check(t, scope.Add(di.ScopeProvide(LimitSection("limits"))))
	check(t, Register(scope, definition(Gateway, "Session"), definition(Player, "Player")))
	a := app.New(node)
	check(t, a.Start(ctx))
	defer a.Stop(ctx)
	r, err := di.Resolve[*Runtime](node)
	check(t, err)
	check(t, di.Use(ctx, node, func(*struct{}) error {
		short, cancel := context.WithTimeout(ctx, 30*time.Millisecond)
		defer cancel()
		if err := a.Stop(short); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("应等待 DI 回调: %v", err)
		}
		if r.Run(ctx, task(Ref{"Session", 1}), ignore) != ErrClosed ||
			r.dispatch(message{ctx: ctx, req: task(Ref{"Player", 1}), invoke: ignore}, Gateway) != ErrClosed {
			t.Fatal("等待 DI 时仍接受入口或远端调用")
		}
		return nil
	}))
	check(t, a.Stop(ctx))
}

func TestRuntimeReleasesRouteConfig(t *testing.T) {
	path := filepath.Join(t.TempDir(), "node.yaml")
	check(t, os.WriteFile(path, []byte("actor: {}\n"), 0600))
	for _, early := range []bool{false, true} {
		file, err := config.Load(path)
		check(t, err)
		node := di.NewNode()
		check(t, node.Add(di.Supply(file), di.Single[*Runtime]()))
		check(t, node.Build())
		r, err := di.Resolve[*Runtime](node)
		check(t, err)
		a := app.New(node)
		ctx, cancel := context.WithCancel(context.Background())
		if early {
			cancel()
		}
		err = a.Start(ctx)
		cancel()
		if early && !errors.Is(err, context.Canceled) || !early && err != nil {
			t.Fatal(err)
		}
		check(t, a.Stop(context.Background()))
		if r.settings.Get() != nil {
			t.Fatalf("未释放路由订阅，启动前取消=%v", early)
		}
	}
}

func TestRuntimeStopCancelsRefill(t *testing.T) {
	d := poolDef("Activity", 1)
	var calls atomic.Int32
	entered := make(chan struct{})
	d.Members[0] = Factory("Activity", func(ctx context.Context, _ int64, _ *testDeps) (*testActor, error) {
		if calls.Add(1) == 1 {
			return new(testActor), nil
		}
		close(entered)
		<-ctx.Done()
		return nil, ctx.Err()
	})
	r, a, _ := setupRuntime(t, d)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	// 手动推进一轮维护，避免依赖一秒定时器。
	check(t, r.Stop(ctx))
	err := r.dispatch(message{ctx: ctx, req: task(Ref{"Activity", 1}), invoke: func(any, Context) error {
		panic("触发补池")
	}}, Player)
	if !errors.Is(err, ErrPanic) {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() { r.maintain(ctx, 0); close(done) }()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	stop, release := context.WithTimeout(ctx, time.Second)
	defer release()
	check(t, a.StopService(stop, "game"))
	<-done
}

// 直接复用同一个环境，避免依赖 sync.Pool 是否恰好返回了上次的对象。
func TestExecutionReuse(t *testing.T) {
	target := Ref{Kind: "test.Player", ID: 1}
	e := new(execution)
	old := e.push(context.Background(), target, 101, false)
	if !old.pop(busy) || e.depth != 0 || e.frames[0] != (frame{}) {
		t.Fatal("退出没有清理帧")
	}
	// 同一入口、同一逻辑 CallID 的重试也必须获得不同的执行资格。
	current := e.push(context.Background(), target, 101, false)
	if current.token == old.token || old.Self() != (Ref{}) {
		t.Fatal("旧令牌在新请求中复活")
	}
	done := make(chan bool, 1)
	go func() {
		for range 10000 {
			if _, err := old.CallID(); err != ErrInactive {
				done <- false
				return
			}
		}
		done <- true
	}()
	for range 10000 {
		if id, err := current.CallID(); id != 101 || err != nil {
			t.Fatal(id, err)
		}
	}
	if !<-done || !current.pop(busy) {
		t.Fatal("旧调用干扰了当前请求")
	}
}

func TestTokenNeverWraps(t *testing.T) {
	player := Ref{Kind: "test.Player", ID: 1}
	bag := Ref{Kind: "test.Bag", ID: 1}
	e := &execution{sequence: lastToken - 1, request: Request{Members: map[Ref]any{bag: 1}}}
	root := e.push(context.Background(), player, 0, false)
	_, err := Call(root, bag, func(int, Context, int) (int, error) { t.Fatal("令牌耗尽后仍进入业务"); return 0, nil }, 0)
	if err != ErrInactive || !root.pop(busy) || e.sequence != lastToken {
		t.Fatal(err)
	}
}

// 模拟父方法在子调用取得栈操作权后、发布新令牌前退出。
func TestRetiredExecutionCannotResume(t *testing.T) {
	e := new(execution)
	root := e.push(context.Background(), Ref{Kind: "test.Player", ID: 1}, 0, false)
	if !root.claim() || root.finish() {
		t.Fatal("执行权被占用时不能回收根请求")
	}
	child := e.push(context.Background(), Ref{Kind: "test.Bag", ID: 1}, 0, false)
	if child.exec != nil || root.release() || e.active.Load() != retired {
		t.Fatal("已隔离的环境被重新激活")
	}
}

// 分开测量执行组复用、实例选择与包含邮箱消费的完整进程内调用链。
func BenchmarkRuntime(b *testing.B) {
	r, _, _ := setupRuntime(b, definition(Gateway, "Session"), definition(Player, "Player", "Bag"), poolDef("Activity", 32))
	ctx := context.Background()
	p := r.kinds["Player"]
	a := r.kinds["Activity"]
	_, err := p.get(ctx, 1, false, false)
	check(b, err)
	b.Run("KeyedHit", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if _, err := p.get(ctx, 1, false, false); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("SpreadPick", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if x, y := a.pick(nil, false); x == nil || x == y {
				b.Fatal("无可用实例")
			}
		}
	})
	b.Run("MMO", func(b *testing.B) {
		var seq atomic.Int64
		b.ReportAllocs()
		b.RunParallel(func(pb *testing.PB) {
			id := seq.Add(1)
			req := task(Ref{"Session", id})
			player, bag, activity := Ref{"Player", id}, Ref{"Bag", id}, Ref{"Activity", 1001}
			play := func(_ any, c Context) error {
				if _, err := Call(c, bag, (*testActor).read, 0); err != nil {
					return err
				}
				return r.Call(c, activity, ignore)
			}
			login := func(_ any, c Context) error { return r.Call(c, player, play) }
			for pb.Next() {
				if err := r.Run(ctx, req, login); err != nil {
					b.Error(err)
					return
				}
			}
		})
	})
}
