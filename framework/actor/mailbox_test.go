package actor_test

import (
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/mimis-s/mote/framework/actor"
)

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
