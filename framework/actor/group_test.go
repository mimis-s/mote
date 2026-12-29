package actor_test

import (
	"context"
	"errors"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mimis-s/mote/framework/actor"
)

var (
	guildRef = actor.Ref{Kind: "mote.cluster.v1.GuildActor", ID: 101}
	rankRef  = actor.Ref{Kind: "mote.cluster.v1.RankActor", ID: 201}
)

func limiter(t testing.TB, active, pending int) *actor.Limiter {
	t.Helper()
	l, err := actor.NewLimiter(actor.Limits{Concurrency: active, Control: 1, Pending: pending})
	if err != nil {
		t.Fatal(err)
	}
	return l
}

func group(t testing.TB, l *actor.Limiter, cfg actor.GroupConfig) *actor.ExecutionGroup {
	t.Helper()
	g, err := actor.NewExecutionGroup(l, cfg)
	if err != nil {
		t.Fatal(err)
	}
	return g
}

func request(ref actor.Ref) actor.Request {
	return actor.Request{Self: ref, Origin: gateway, RequestID: 123}
}

func noop(actor.Context) error { return nil }

func async(fn func() error) <-chan error {
	done := make(chan error, 1)
	go func() { done <- fn() }()
	return done
}

func result(t testing.TB, ch <-chan error, want error) {
	t.Helper()
	select {
	case err := <-ch:
		if !errors.Is(err, want) {
			t.Fatalf("返回 %v，预期 %v", err, want)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("执行组未按时返回")
	}
}

func waitPending(t testing.TB, g *actor.ExecutionGroup, n int) {
	t.Helper()
	end := time.Now().Add(5 * time.Second)
	for g.Stats().Pending != n {
		if time.Now().After(end) {
			t.Fatalf("期望积压 %d，当前 %+v", n, g.Stats())
		}
		runtime.Gosched()
	}
}

// 在业务已经持有执行权后再发后续请求，不依赖 sleep 制造竞争。
func hold(t testing.TB, fn func(func(actor.Context) error) error) (func(), <-chan error) {
	t.Helper()
	entered, release := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	t.Cleanup(unblock)
	done := async(func() error { return fn(func(actor.Context) error { close(entered); <-release; return nil }) })
	select {
	case <-entered:
	case err := <-done:
		t.Fatalf("未进入处理方法 %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("等待进入处理方法超时")
	}
	return unblock, done
}

func TestGroupPath(t *testing.T) {
	edge := group(t, limiter(t, 1, 10), actor.GroupConfig{Key: gateway, Role: actor.Gateway})
	req := playerRequest()
	player := group(t, limiter(t, 1, 10), actor.GroupConfig{Key: playerRef, Role: actor.Player, Members: req.Members})
	delete(req.Members, heroRef)
	l := limiter(t, 2, 10)
	guild := group(t, l, actor.GroupConfig{Key: guildRef, Role: actor.Public})
	rank := group(t, l, actor.GroupConfig{Key: rankRef, Role: actor.Public})
	var stale actor.Context
	err := edge.Run(context.Background(), request(gateway), func(s actor.Context) error {
		if guild.Call(s, guildRef, noop) != actor.ErrForbidden {
			return errors.New("网关绕过玩家组")
		}
		return player.Call(s, playerRef, func(p actor.Context) error {
			if p.Caller() != gateway || p.Self() != playerRef || s.Self() != (actor.Ref{}) {
				return errors.New("父帧未挂起")
			}
			if _, err := actor.Call(p, heroRef, (*hero).upgrade, int64(3)); err != nil {
				return err
			}
			if err := guild.Call(p, guildRef, func(g actor.Context) error {
				if g.Caller() != playerRef || g.Origin() != gateway || g.RequestID() != 123 {
					return errors.New("跨组身份丢失")
				}
				if player.Call(g, playerRef, noop) != actor.ErrReentrant || edge.Call(g, gateway, noop) != actor.ErrReentrant {
					return errors.New("允许回到祖先组")
				}
				return rank.Call(g, rankRef, func(r actor.Context) error {
					stale = r
					if guild.Call(r, guildRef, noop) != actor.ErrReentrant {
						return errors.New("跨组环未拒绝")
					}
					return nil
				})
			}); err != nil {
				return err
			}
			return guild.Call(p, guildRef, noop)
		})
	})
	if err != nil {
		t.Fatal(err)
	}
	assertExpired(t, stale)
	if guild.Call(stale, guildRef, noop) != actor.ErrInactive || req.Members[inventory.Ref()].(*bag).total != 3 {
		t.Fatal("跨组返回后状态错误")
	}
}

func TestGroupValidation(t *testing.T) {
	l := limiter(t, 1, 10)
	for _, bad := range []actor.GroupConfig{
		{}, {Key: playerRef, Role: actor.Player, Capacity: 2},
		{Key: guildRef, Role: actor.Public, Capacity: 1, Reserve: 1},
		{Key: guildRef, Role: actor.Public, Members: map[actor.Ref]any{playerRef: nil}},
	} {
		if _, err := actor.NewExecutionGroup(l, bad); err != actor.ErrInvalidRequest {
			t.Fatal(err)
		}
	}
	g := group(t, l, actor.GroupConfig{Key: guildRef, Role: actor.Public})
	ctx := context.Background()
	if g.Run(nil, request(guildRef), noop) != actor.ErrInvalidRequest || g.Run(ctx, actor.Request{}, noop) != actor.ErrInvalidRequest || g.Run(ctx, request(rankRef), noop) != actor.ErrNotMember || g.Drain(nil) != actor.ErrInvalidRequest {
		t.Fatal("接受了无效请求")
	}
	if err := actor.Run(ctx, playerRequest(), func(c actor.Context) error { return g.Call(c, guildRef, noop) }); err != actor.ErrForbidden {
		t.Fatal(err)
	}
	player := group(t, l, actor.GroupConfig{Key: playerRef, Role: actor.Player})
	cancelCtx, cancel := context.WithCancel(ctx)
	err := g.Run(cancelCtx, request(guildRef), func(c actor.Context) error {
		defer cancel()
		wrapped, stop := context.WithCancel(c)
		defer stop()
		if g.Run(wrapped, request(guildRef), noop) != actor.ErrForbidden || g.Drain(c) != actor.ErrForbidden || player.Call(c, playerRef, noop) != actor.ErrForbidden || player.Call(c, actor.Ref{}, noop) != actor.ErrInvalidRequest {
			return errors.New("绕过跨组检查")
		}
		cancel()
		return player.Call(c, playerRef, noop)
	})
	if err != context.Canceled {
		t.Fatal(err)
	}
	if err := g.Drain(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestGroupDepth(t *testing.T) {
	l := limiter(t, actor.MaxDepth+1, 10)
	var enter func(actor.Context) error
	n := 0
	groups := make([]*actor.ExecutionGroup, actor.MaxDepth+1)
	for i := range groups {
		groups[i] = group(t, l, actor.GroupConfig{Key: actor.Ref{Kind: "test.Guild", ID: int64(i + 1)}, Role: actor.Public})
	}
	enter = func(c actor.Context) error {
		n++
		return groups[n].Call(c, actor.Ref{Kind: "test.Guild", ID: int64(n + 1)}, enter)
	}
	err := groups[0].Run(context.Background(), request(actor.Ref{Kind: "test.Guild", ID: 1}), enter)
	if err != actor.ErrDepth || n != actor.MaxDepth || l.Stats().Active != 0 {
		t.Fatal(err, n, l.Stats())
	}
}

// 两个独立根请求分别占用公会和排行。互调的双方都必须立即得到 Busy。
func TestPublicGroupsNeverWait(t *testing.T) {
	l := limiter(t, 3, 10)
	a := group(t, l, actor.GroupConfig{Key: guildRef, Role: actor.Public})
	b := group(t, l, actor.GroupConfig{Key: rankRef, Role: actor.Public})
	entered, attempted := make(chan struct{}, 2), make(chan struct{}, 2)
	start, exit := make(chan struct{}), make(chan struct{})
	var release sync.Once
	defer release.Do(func() { close(exit) })
	call := func(src, dst *actor.ExecutionGroup, self, target actor.Ref) <-chan error {
		return async(func() error {
			return src.Run(context.Background(), request(self), func(c actor.Context) error {
				entered <- struct{}{}
				<-start
				err := dst.Call(c, target, noop)
				attempted <- struct{}{}
				<-exit
				return err
			})
		})
	}
	x, y := call(a, b, guildRef, rankRef), call(b, a, rankRef, guildRef)
	for range 2 {
		select {
		case <-entered:
		case <-time.After(3 * time.Second):
			t.Fatal("执行组未启动")
		}
	}
	close(start)
	for range 2 {
		select {
		case <-attempted:
		case <-time.After(3 * time.Second):
			t.Fatal("公共组循环等待")
		}
	}
	release.Do(func() { close(exit) })
	result(t, x, actor.ErrBusy)
	result(t, y, actor.ErrBusy)
}

func TestIdleGatewayHandoff(t *testing.T) {
	l := limiter(t, 1, 1)
	g := group(t, l, actor.GroupConfig{Key: gateway, Role: actor.Gateway})
	ctx, req := context.Background(), request(gateway)
	release, first := hold(t, func(fn func(actor.Context) error) error { return g.Run(ctx, req, fn) })
	entered, finish := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(finish) })
	defer unblock()
	second := async(func() error {
		return g.Run(ctx, req, func(actor.Context) error {
			close(entered)
			<-finish
			return nil
		})
	})
	waitPending(t, g, 1)
	release()
	// 首条同步调用可以独立返回，后续消费者继续使用唯一的名额。
	result(t, first, nil)
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("排队请求未接手执行权")
	}
	if s := l.Stats(); s.Active != 1 || s.Pending != 0 {
		t.Fatal(s)
	}
	unblock()
	result(t, second, nil)
	if s := l.Stats(); s.Active != 0 || s.Pending != 0 {
		t.Fatal(s)
	}
}

func TestInlineHandoff(t *testing.T) {
	ctx := context.Background()
	l := limiter(t, 2, 10)
	guild := group(t, l, actor.GroupConfig{Key: guildRef, Role: actor.Public})
	rank := group(t, l, actor.GroupConfig{Key: rankRef, Role: actor.Public})
	release, first := hold(t, func(fn func(actor.Context) error) error {
		return guild.Run(ctx, request(guildRef), func(g actor.Context) error { return rank.Call(g, rankRef, fn) })
	})
	second := async(func() error { return rank.Run(ctx, request(rankRef), noop) })
	waitPending(t, rank, 1)
	release()
	result(t, first, nil)
	result(t, second, nil)
	if s := l.Stats(); s.Active != 0 || s.Pending != 0 {
		t.Fatal(s)
	}
}

// 先让环形缓冲区绕回，再触发扩容。控制请求只能占预留位，不能插队。
func TestMailboxFIFO(t *testing.T) {
	ctx := context.Background()
	l := limiter(t, 1, 64)
	g := group(t, l, actor.GroupConfig{Key: guildRef, Role: actor.Public, Capacity: 17, Reserve: 1})
	req := request(guildRef)
	release, first := hold(t, func(fn func(actor.Context) error) error { return g.Run(ctx, req, fn) })
	second := make(chan struct{})
	next := sync.OnceFunc(func() { close(second) })
	defer next()
	var got, want []int
	var tasks []<-chan error
	push := func(i, depth int, control bool) {
		fn := g.Run
		if control {
			fn = g.Control
		}
		want = append(want, i)
		tasks = append(tasks, async(func() error {
			return fn(ctx, req, func(actor.Context) error {
				if i == 3 {
					<-second
				}
				got = append(got, i)
				return nil
			})
		}))
		waitPending(t, g, depth)
	}
	for i := 1; i <= 8; i++ {
		push(i, i, false)
	}
	release()
	result(t, first, nil)
	waitPending(t, g, 5)
	for i := 9; i <= 19; i++ {
		push(i, i-3, false)
	}
	if err := g.Run(ctx, req, noop); err != actor.ErrMailboxFull || !errors.Is(err, actor.ErrBusy) {
		t.Fatal(err)
	}
	push(20, 17, true)
	if err := g.Control(ctx, req, noop); err != actor.ErrMailboxFull {
		t.Fatal(err)
	}
	next()
	for _, done := range tasks {
		result(t, done, nil)
	}
	if !slices.Equal(got, want) {
		t.Fatal(got, want)
	}
	if s := g.Stats(); s.PeakPending != 17 || s.Rejected != 2 || s.Running || s.Finished != 21 {
		t.Fatal(s)
	}
}

func TestMailboxCancelAndDrain(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	l := limiter(t, 1, 1)
	g := group(t, l, actor.GroupConfig{Key: guildRef, Role: actor.Public})
	req := request(guildRef)
	release, first := hold(t, func(fn func(actor.Context) error) error { return g.Run(ctx, req, fn) })
	second := async(func() error { return g.Run(ctx, req, func(actor.Context) error { panic("已取消") }) })
	waitPending(t, g, 1)
	if err := g.Run(ctx, req, noop); err != actor.ErrBusy {
		t.Fatal(err)
	}
	last := async(func() error { return g.Control(context.Background(), req, noop) })
	waitPending(t, g, 2)
	cancel()
	result(t, second, context.Canceled)
	select {
	case <-first:
		t.Fatal("实际业务尚未退出")
	default:
	}
	if g.Drain(ctx) != context.Canceled || g.Control(context.Background(), req, noop) != actor.ErrClosed || l.Stats().Active != 1 {
		t.Fatal(g.Stats(), l.Stats())
	}
	release()
	result(t, first, nil)
	result(t, last, nil)
	if err := g.Drain(context.Background()); err != nil {
		t.Fatal(err)
	}
	if s := g.Stats(); s.Skipped != 1 || s.Finished != 3 || s.Running || !s.Draining || s.Pending != 0 {
		t.Fatal(s)
	}
	if s := l.Stats(); s.Active != 0 || s.Pending != 0 || s.Rejected != 1 {
		t.Fatal(s)
	}
}

func TestMailboxPanic(t *testing.T) {
	l := limiter(t, 1, 10)
	g := group(t, l, actor.GroupConfig{Key: guildRef, Role: actor.Public})
	req := request(guildRef)
	ctx := context.Background()
	release, first := hold(t, func(fn func(actor.Context) error) error {
		return g.Run(ctx, req, func(c actor.Context) error { _ = fn(c); panic("公会异常") })
	})
	second := async(func() error { return g.Run(ctx, req, noop) })
	waitPending(t, g, 1)
	release()
	result(t, first, actor.ErrPanic)
	result(t, second, actor.ErrClosed)
	if g.Run(ctx, req, noop) != actor.ErrClosed || g.Stats().Panics != 1 || l.Stats().Active != 0 || l.Stats().Pending != 0 {
		t.Fatal(g.Stats(), l.Stats())
	}
}

// 反复触发空闲与繁忙的切换，验证无重复执行、无遗漏唤醒。
func TestMailboxContention(t *testing.T) {
	const workers, rounds = 16, 200
	l := limiter(t, 1, workers)
	g := group(t, l, actor.GroupConfig{Key: guildRef, Role: actor.Public})
	count := 0
	var done []<-chan error
	for range workers {
		done = append(done, async(func() error {
			for range rounds {
				if err := g.Run(context.Background(), request(guildRef), func(actor.Context) error { count++; return nil }); err != nil {
					return err
				}
			}
			return nil
		}))
	}
	for _, d := range done {
		result(t, d, nil)
	}
	if count != workers*rounds || g.Stats().Accepted != g.Stats().Finished || l.Stats().Active != 0 {
		t.Fatal(count, g.Stats())
	}
}

// 每次调用都有独立结果，验证取消和出队竞争时对象池不会串用旧应答。
func TestMailboxCancellationRace(t *testing.T) {
	l := limiter(t, 1, 32)
	g := group(t, l, actor.GroupConfig{Key: guildRef, Role: actor.Public})
	var executed atomic.Uint64
	var jobs []<-chan error
	for range 8 {
		jobs = append(jobs, async(func() error {
			for i := range 150 {
				ctx, cancel := context.WithCancel(context.Background())
				want := errors.New("本次调用的独立结果")
				if i%2 == 0 {
					go cancel()
				}
				err := g.Run(ctx, request(guildRef), func(actor.Context) error {
					executed.Add(1)
					return want
				})
				cancel()
				if err != want && (i%2 != 0 || err != context.Canceled && !errors.Is(err, actor.ErrBusy)) {
					return errors.New("应答与请求不一致")
				}
			}
			return nil
		}))
	}
	for _, job := range jobs {
		result(t, job, nil)
	}
	if err := g.Drain(context.Background()); err != nil {
		t.Fatal(err)
	}
	if s := g.Stats(); s.Accepted != s.Finished || s.Finished != s.Skipped+executed.Load() {
		t.Fatal(s, executed.Load())
	}
}
