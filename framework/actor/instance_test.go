package actor

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestRuntimeKeyedActivation(t *testing.T) {
	var builds atomic.Int32
	entered, release := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	d := definition(Public, "Guild")
	d.Members[0] = Factory("Guild", func(_ context.Context, id int64, _ *testDeps) (*testActor, error) {
		if builds.Add(1) == 1 {
			close(entered)
			<-release
		}
		return &testActor{id: id}, nil
	})
	r, _, l := setupRuntime(t, d)
	defer unblock()
	check(t, l.SetLimits(Limits{Concurrency: 1, Control: 1, Pending: 1}))
	ctx := context.Background()
	ref := Ref{"Guild", 7}
	tbl := r.kinds[ref.Kind]
	type result struct {
		g   *ExecutionGroup // 查询结果。
		err error           // 激活错误。
	}
	get := func(ch chan result) { g, err := tbl.get(ctx, 7, false, true); ch <- result{g, err} }
	ch := make(chan result, 2)
	go get(ch)
	<-entered
	if l.Stats().Active != 1 || r.Create(ctx, Ref{"Guild", 9}) != ErrBusy || r.Create(ctx, ref) != ErrExists || r.Destroy(ctx, ref) != ErrBusy {
		t.Fatal(l.Stats())
	}
	if _, err := tbl.get(ctx, 7, false, false); err != ErrBusy {
		t.Fatal(err)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := tbl.get(canceled, 7, false, true); err != context.Canceled {
		t.Fatal(err)
	}
	go get(ch)
	until(t, func() bool { return l.Stats().Pending == 1 })
	if _, err := tbl.get(ctx, 7, false, true); err != ErrBusy {
		t.Fatal(err)
	}
	unblock()
	a, b := <-ch, <-ch
	if a.err != nil || b.err != nil || a.g != b.g || builds.Load() != 1 || l.Stats().Pending != 0 || l.Stats().Active != 0 {
		t.Fatal(a, b, l.Stats())
	}
}

func until(t *testing.T, fn func() bool) {
	t.Helper()
	end := time.Now().Add(3 * time.Second)
	for !fn() {
		if time.Now().After(end) {
			t.Fatal("等待状态变化超时")
		}
		time.Sleep(time.Millisecond)
	}
}

func TestRuntimeActivationFailure(t *testing.T) {
	var order []int64
	var fail atomic.Bool
	fail.Store(true)
	d := definition(Player, "Player", "Bag", "Hero")
	for i, name := range []string{"Player", "Bag", "Hero"} {
		d.Members[i] = Factory(name, func(_ context.Context, _ int64, _ *testDeps) (*testActor, error) {
			if i == 2 && fail.Load() {
				panic("初始化异常")
			}
			return &testActor{close: func() error { order = append(order, int64(i)); return nil }}, nil
		})
	}
	r, _, l := setupRuntime(t, d)
	ctx := context.Background()
	ref := Ref{"Hero", 100}
	if err := r.Create(ctx, ref); !errors.Is(err, ErrPanic) || len(order) != 2 || order[0] != 1 || order[1] != 0 || l.Stats().Active != 0 {
		t.Fatal(err, order)
	}
	fail.Store(false)
	check(t, r.Create(ctx, ref))
	check(t, r.Destroy(ctx, ref))
	if len(order) != 5 || order[2] != 2 {
		t.Fatal(order)
	}
}

func TestRuntimeIdleAndDestroy(t *testing.T) {
	d := definition(Gateway, "Session")
	d.IdleTimeout = time.Second
	closing, release := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	var closed atomic.Int32
	d.Members[0] = Factory("Session", func(context.Context, int64, *testDeps) (*testActor, error) {
		return &testActor{close: func() error {
			if closed.Add(1) == 1 {
				close(closing)
				<-release
			}
			return nil
		}}, nil
	})
	r, _, _ := setupRuntime(t, d)
	defer unblock()
	// 暂停真实扫描，手动推进共享时钟，避免依赖墙钟和测试机器速度。
	check(t, r.Stop(context.Background()))
	ctx := context.Background()
	ref := Ref{"Session", 11}
	tbl := r.kinds[ref.Kind]
	check(t, r.Run(ctx, task(ref), ignore))
	old, err := tbl.get(ctx, 11, false, false)
	check(t, err)
	sweep := func() {
		for i := range tbl.shards {
			r.maintain(ctx, i)
		}
	}
	sweep()
	if closed.Load() != 0 {
		t.Fatal("提前回收")
	}
	check(t, r.Run(ctx, task(ref), func(any, Context) error {
		r.seconds.Store(60)
		sweep()
		return nil
	}))
	sweep()
	if closed.Load() != 0 {
		t.Fatal("活跃组被回收")
	}
	r.seconds.Store(62)
	done := make(chan struct{})
	go func() { sweep(); close(done) }()
	<-closing
	if r.Run(ctx, task(ref), ignore) != ErrClosed || r.Create(ctx, ref) != ErrExists || old.Run(ctx, task(ref), func(Context) error { return nil }) != ErrClosed {
		t.Fatal("销毁期间发生重建或旧指针准入")
	}
	unblock()
	<-done
	check(t, r.Run(ctx, task(ref), ignore))
	if err := tbl.remove(old); err != ErrClosed {
		t.Fatal(err)
	}
	check(t, r.Destroy(ctx, ref))
	if closed.Load() != 2 {
		t.Fatal(closed.Load())
	}
}

func TestRuntimeExplicit(t *testing.T) {
	d := definition(Public, "Battle")
	d.Explicit = true
	r, _, _ := setupRuntime(t, d)
	ctx := context.Background()
	ref := Ref{"Battle", 42}
	call := func() error { return r.dispatch(message{ctx: ctx, req: task(ref), invoke: ignore}, Player) }
	if call() != ErrNotFound {
		t.Fatal("迟到请求创建了比赛")
	}
	check(t, r.Create(ctx, ref))
	check(t, call())
	check(t, r.Destroy(ctx, ref))
	if call() != ErrNotFound {
		t.Fatal("已结束的比赛被重新创建")
	}
}

func TestRuntimeDestroyTimeout(t *testing.T) {
	ctx := context.Background()
	r, _, _ := setupRuntime(t, definition(Gateway, "Session"))
	ref := Ref{"Session", 13}
	entered, release := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	done := make(chan error, 1)
	go func() {
		done <- r.Run(ctx, task(ref), func(any, Context) error { close(entered); <-release; return nil })
	}()
	<-entered
	short, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
	defer cancel()
	if err := r.Destroy(short, ref); err != context.DeadlineExceeded || r.Run(ctx, task(ref), ignore) != ErrClosed {
		t.Fatal(err)
	}
	unblock()
	check(t, <-done)
	check(t, r.Destroy(ctx, ref))
}

func TestRuntimeConcurrentActivation(t *testing.T) {
	var count atomic.Int64
	d := definition(Public, "Guild")
	d.Members[0] = Factory("Guild", func(context.Context, int64, *testDeps) (*testActor, error) {
		count.Add(1)
		return &testActor{}, nil
	})
	d.Capacity = 256
	r, _, _ := setupRuntime(t, d)
	var wg sync.WaitGroup
	start := make(chan struct{})
	for range 100 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			err := r.dispatch(message{ctx: context.Background(), req: task(Ref{"Guild", 9}), invoke: ignore}, Player)
			if err != nil {
				t.Error(err)
			}
		}()
	}
	close(start)
	wg.Wait()
	if count.Load() != 1 {
		t.Fatal(count.Load())
	}
}

func TestRuntimePanicPolicy(t *testing.T) {
	ctx := context.Background()
	d := definition(Public, "Map")
	d.Explicit = true
	r, _, _ := setupRuntime(t, d, definition(Player, "Player", "Bag"))
	for _, ref := range []Ref{{"Player", 1}, {"Map", 2}} {
		from := Gateway
		if ref.Kind == "Map" {
			check(t, r.Create(ctx, ref))
			from = Player
		}
		m := message{ctx: ctx, req: task(ref), invoke: func(any, Context) error { panic("执行异常") }}
		if err := r.dispatch(m, from); !errors.Is(err, ErrPanic) {
			t.Fatal(err)
		}
		m.invoke = ignore
		err := r.dispatch(m, from)
		if from == Gateway && err != nil || from == Player && err != ErrNotFound {
			t.Fatal(err)
		}
	}
}

func TestSpreadIdentity(t *testing.T) {
	r, _, _ := setupRuntime(t, poolDef("Activity", 2), poolDef("Rank", 1))
	ctx := context.Background()
	first := Ref{"Activity", 1001}
	other := Ref{"Activity", 1002}
	rank := Ref{"Rank", 10}
	err := r.dispatch(message{ctx: ctx, req: task(first), invoke: func(slot any, a Context) error {
		if a.Self() != first {
			return errors.New("业务身份被槽号覆盖")
		}
		visit := func(_ any, b Context) error {
			if b.Caller() != first || r.Call(b, first, ignore) != ErrReentrant {
				return errors.New("逻辑重入保护失效")
			}
			return r.Call(b, other, func(instance any, c Context) error {
				if instance == slot || c.Self() != other || c.Caller() != rank {
					return errors.New("复用了祖先槽位")
				}
				if r.Call(c, Ref{"Rank", 11}, ignore) != ErrBusy {
					return errors.New("未排除唯一祖先槽")
				}
				return nil
			})
		}
		if err := r.Call(a, rank, visit); err != nil {
			return err
		}
		return r.Call(a, rank, visit)
	}}, Player)
	check(t, err)
	if r.Create(ctx, first) != ErrInvalidRequest {
		t.Fatal("不能显式创建槽")
	}
}

func TestSpreadLoadAndFailure(t *testing.T) {
	var opens, closes atomic.Int64
	d := poolDef("Activity", 2)
	d.Members[0] = Factory("Activity", func(_ context.Context, id int64, _ *testDeps) (*testActor, error) {
		opens.Add(1)
		return &testActor{id: id, close: func() error { closes.Add(1); return nil }}, nil
	})
	r, _, l := setupRuntime(t, d)
	ctx := context.Background()
	check(t, r.Stop(ctx))
	tbl := r.kinds["Activity"]
	if opens.Load() != 2 {
		t.Fatal("没有预热")
	}
	ref := Ref{"Activity", 123}
	m := message{ctx: ctx, req: task(ref)}
	hold, release := make(chan int64, 1), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	done := make(chan error, 1)
	m.invoke = func(a any, c Context) error { hold <- a.(*testActor).id; <-release; return nil }
	go func(m message) { done <- r.dispatch(m, Player) }(m)
	busy := <-hold
	if tbl.slots[busy-1].Load().load.Load() != 1 {
		t.Fatal("未发布运行负载")
	}
	calls := 0
	m.invoke = func(a any, c Context) error {
		if a.(*testActor).id == busy {
			return errors.New("选中繁忙槽")
		}
		calls++
		return ErrMailboxFull
	}
	if r.dispatch(m, Player) != ErrMailboxFull || calls != 1 {
		t.Fatal("业务错误被重放", calls)
	}
	m.invoke = func(any, Context) error { panic("故障") }
	if err := r.dispatch(m, Public); !errors.Is(err, ErrPanic) || closes.Load() != 1 {
		t.Fatal(err, closes.Load())
	}
	if err := r.dispatch(m, Public); err != ErrBusy {
		t.Fatal(err)
	}
	m.invoke = ignore
	go func() { done <- r.dispatch(m, Player) }()
	until(t, func() bool { return tbl.slots[busy-1].Load().load.Load() == 2 })
	unblock()
	check(t, <-done)
	check(t, <-done)
	r.maintain(ctx, 0)
	if opens.Load() != 3 || l.Stats().Active != 0 || l.Stats().Pending != 0 {
		t.Fatal(opens.Load(), l.Stats())
	}
	for i := range tbl.slots {
		g := tbl.slots[i].Load()
		if g == nil || g.load.Load() != 0 {
			t.Fatal("故障槽没有恢复")
		}
	}
}
