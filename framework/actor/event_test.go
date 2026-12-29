package actor

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"runtime"
	"slices"
	"sync/atomic"
	"testing"

	"github.com/mimis-s/mote/framework/registry"
	"github.com/mimis-s/mote/framework/router"
)

type itemAdded struct {
	LocalEvent       // 本地事件标记。
	ItemID     int64 // 道具编号。
	Count      int64 // 增加数量。
}

type taskDone struct {
	LocalEvent // 本地事件标记。
}

type eventActor struct {
	total int64 // 当前玩家累计获得的道具数量。
}

func newEventActor(context.Context, int64, *struct{}) (*eventActor, error) {
	return &eventActor{}, nil
}

func (a *eventActor) onItem(_ Context, e itemAdded) error {
	a.total += e.Count
	return nil
}

func (a *eventActor) direct(c Context, e itemAdded) (struct{}, error) {
	return struct{}{}, a.onItem(c, e)
}

func eventGroup(t testing.TB, n int) (*ExecutionGroup, []Ref) {
	t.Helper()
	d := definition(Player, "Bag")
	refs := make([]Ref, n)
	for i := range refs {
		refs[i] = Ref{Kind: fmt.Sprintf("Receiver%d", i), ID: 1}
		d.Members = append(d.Members, Factory(refs[i].Kind, newEventActor, On((*eventActor).onItem)))
	}
	r, _, _ := setupRuntime(t, d)
	g, err := r.kinds["Bag"].get(context.Background(), 1, false, true)
	check(t, err)
	return g, refs
}

// 直接调用与事件走相同的业务方法，计时区间不包含激活和根请求准入。
func deliver(c Context, refs []Ref, publish bool, e itemAdded) error {
	if publish {
		return Publish(c, e)
	}
	for _, ref := range refs {
		if _, err := Call(c, ref, (*eventActor).direct, e); err != nil {
			return err
		}
	}
	return nil
}

func BenchmarkLocalEvent(b *testing.B) {
	for _, n := range []int{0, 1, 4} {
		for _, publish := range []bool{false, true} {
			if !publish && n == 0 {
				continue
			}
			name := "Call"
			if publish {
				name = "Publish"
			}
			b.Run(fmt.Sprintf("%s/%d", name, n), func(b *testing.B) {
				g, refs := eventGroup(b, n)
				check(b, g.Run(context.Background(), task(g.key), func(c Context) error {
					e := itemAdded{ItemID: 10001, Count: 3}
					b.ReportAllocs()
					b.ResetTimer()
					for range b.N {
						if err := deliver(c, refs, publish, e); err != nil {
							return err
						}
					}
					b.StopTimer()
					for _, ref := range refs {
						if g.members[ref].(*eventActor).total != int64(b.N)*e.Count {
							b.Fatal("消费数量不匹配")
						}
					}
					return nil
				}))
			})
		}
	}
}

// 每个工作协程固定一个玩家，每次迭代重新进入一次已激活的执行组。
func BenchmarkParallelLocalEvent(b *testing.B) {
	for _, publish := range []bool{false, true} {
		name := "Call"
		if publish {
			name = "Publish"
		}
		b.Run(name, func(b *testing.B) {
			first, targets := eventGroup(b, 4)
			table := first.service.runtime.kinds[first.key.Kind]
			ctx := context.Background()
			groups := make([]*ExecutionGroup, runtime.GOMAXPROCS(0))
			for i := range groups {
				g, err := table.get(ctx, int64(i+1), false, true)
				check(b, err)
				groups[i] = g
			}
			var next atomic.Int64
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				g := groups[next.Add(1)-1]
				refs := slices.Clone(targets)
				for i := range refs {
					refs[i].ID = g.key.ID
				}
				req := task(g.key)
				handle := func(c Context) error {
					return deliver(c, refs, publish, itemAdded{ItemID: 10001, Count: 3})
				}
				for pb.Next() {
					if err := g.Run(ctx, req, handle); err != nil {
						b.Error(err)
						return
					}
				}
			})
			b.StopTimer()
			for _, target := range targets {
				var total int64
				for _, g := range groups {
					target.ID = g.key.ID
					total += g.members[target].(*eventActor).total
				}
				if total != int64(b.N)*3 {
					b.Fatal("并发消费数量不匹配")
				}
			}
		})
	}
}

func TestLocalEventAllocations(t *testing.T) {
	g, refs := eventGroup(t, 4)
	// 排除启动后异步创建维护定时器的开销，保留已激活的执行组。
	check(t, g.service.runtime.Stop(context.Background()))
	check(t, g.Run(context.Background(), task(g.key), func(c Context) error {
		e := itemAdded{ItemID: 10001, Count: 3}
		for _, publish := range []bool{false, true} {
			run := func() {
				if err := deliver(c, refs, publish, e); err != nil {
					t.Fatal(err)
				}
			}
			if n := testing.AllocsPerRun(1000, run); n != 0 {
				t.Fatalf("Publish=%v，每轮分配 %v 次", publish, n)
			}
			if testing.Short() {
				continue
			}
			// 进程级统计可能包含后台维护分配，单独运行本用例核对总量。
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			for range 100000 {
				run()
			}
			runtime.ReadMemStats(&after)
			t.Logf("Publish=%v，10 万轮、40 万次处理，累计分配 %d 次、%d 字节",
				publish, after.Mallocs-before.Mallocs, after.TotalAlloc-before.TotalAlloc)
		}
		return nil
	}))
}

func TestLocalEventRegistration(t *testing.T) {
	sub := On((*eventActor).onItem)
	var nilHandler func(*eventActor, Context, itemAdded) error
	ptr := On(func(*eventActor, Context, *itemAdded) error { return nil })
	for _, subs := range [][]Subscription[eventActor]{{sub, sub}, {On(nilHandler)}, {{}}, {ptr}} {
		_, err := Declare(router.Balanced, Definition{Role: Player, Members: []Member{Factory("Task", newEventActor, subs...)}})
		if !errors.Is(err, ErrInvalidRequest) {
			t.Fatalf("应拒绝无效订阅，实际返回 %v", err)
		}
	}
}

func TestLocalEventIsolation(t *testing.T) {
	g, refs := eventGroup(t, 1)
	table := g.service.runtime.kinds[g.key.Kind]
	other, err := table.get(context.Background(), 2, false, true)
	check(t, err)
	typ := reflect.TypeFor[itemAdded]()
	if &g.events[typ][0] != &other.events[typ][0] {
		t.Fatal("同类型执行组应共享订阅表")
	}
	var saved Context
	for _, group := range []*ExecutionGroup{g, other, g} {
		check(t, group.Run(context.Background(), task(group.key), func(c Context) error {
			saved = c
			if Publish(c, &itemAdded{}) != ErrInvalidRequest {
				t.Fatal("应拒绝事件指针")
			}
			check(t, Publish(c, taskDone{}))
			return Publish(c, itemAdded{Count: group.key.ID*3 + 1})
		}))
		if Publish(saved, itemAdded{}) != ErrInactive {
			t.Fatal("过期上下文仍能发布")
		}
	}
	if g.members[refs[0]].(*eventActor).total != 8 || other.members[Ref{Kind: refs[0].Kind, ID: 2}].(*eventActor).total != 7 {
		t.Fatal("不同玩家的事件相互干扰")
	}
}

func TestLocalEventSynchronous(t *testing.T) {
	var order string
	halt := errors.New("停止分发")
	bag := Ref{Kind: "Bag", ID: 1}
	taskRef := Ref{Kind: "Task", ID: 1}
	start := On(func(_ *eventActor, c Context, e itemAdded) error {
		if c.Self() != taskRef || c.Caller() != bag || c.Origin() != bag || c.RequestID() != 123 {
			t.Fatal("发布者、订阅者或请求身份不匹配")
		}
		order += "A"
		if _, err := Call(c, bag, (*testActor).read, 0); err != ErrReentrant {
			t.Fatal("应禁止重新进入发布者", err)
		}
		if err := Publish(c, e); err != ErrReentrant {
			t.Fatal("应禁止订阅者递归进入自身", err)
		}
		if err := Publish(c, taskDone{}); err != nil {
			return err
		}
		order += "B"
		if e.Count == 0 {
			return halt
		}
		e.Count = 0
		return nil
	})
	nested := On(func(_ *eventActor, c Context, _ taskDone) error {
		if c.Caller() != taskRef {
			t.Fatal("嵌套发布者错误")
		}
		order += "C"
		return nil
	})
	last := On(func(_ *eventActor, c Context, e itemAdded) error {
		if c.Caller() != bag || e.Count != 1 {
			t.Fatal("前一个订阅者修改了后一个订阅者的事件或调用身份")
		}
		order += "D"
		return nil
	})
	d := definition(Player, "Bag")
	d.Members = append(d.Members, Factory("Task", newEventActor, start), Factory("Hero", newEventActor, last, nested))
	r, _, _ := setupRuntime(t, d)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	g, err := r.kinds["Bag"].get(ctx, 1, false, true)
	check(t, err)
	check(t, g.Run(ctx, task(bag), func(c Context) error {
		check(t, Publish(c, itemAdded{Count: 1}))
		if order != "ACBD" {
			t.Fatal(order)
		}
		if err := Publish(c, itemAdded{}); err != halt || order != "ACBDACB" {
			t.Fatal("未在首次错误时中断", order, err)
		}
		cancel()
		if err := Publish(c, itemAdded{}); err != context.Canceled {
			t.Fatal(err)
		}
		return nil
	}))
}

func TestLocalEventGroupBoundary(t *testing.T) {
	var r *Runtime
	var public *ExecutionGroup
	target := Ref{Kind: "Activity", ID: 1}
	probe := func(_ *testActor, c Context, _ int) (int, error) {
		remote := func(context.Context, registry.Target) error { return nil }
		if _, err := r.Route(c, target, router.Request{}, ignore, remote); err != ErrForbidden {
			t.Fatal("订阅者不能调用路由", err)
		}
		if r.Call(c, target, ignore) != ErrForbidden || public.Call(c, target, func(Context) error { return nil }) != ErrForbidden {
			t.Fatal("订阅者的子调用绕过了跨组限制")
		}
		if _, _, err := Invoke(c, target, router.Request{}, 1, (*testActor).read, nil); err != ErrForbidden {
			t.Fatal("生成引用不应进入路由", err)
		}
		return 0, nil
	}
	sub := On(func(_ *eventActor, c Context, _ itemAdded) error {
		_, err := Call(c, Ref{Kind: "Hero", ID: 1}, probe, 0)
		return err
	})
	d := definition(Player, "Bag", "Hero")
	d.Members = append(d.Members, Factory("Task", newEventActor, sub))
	r, _, _ = setupRuntime(t, d, definition(Public, "Activity"))
	r.router = new(router.Router)
	ctx := context.Background()
	public, err := r.kinds["Activity"].get(ctx, 1, false, true)
	check(t, err)
	g, err := r.kinds["Bag"].get(ctx, 1, false, true)
	check(t, err)
	check(t, g.Run(ctx, task(g.key), func(c Context) error {
		check(t, Publish(c, itemAdded{}))
		// 订阅者退栈后，发布者可以正常调用公共服务。
		return r.Call(c, target, ignore)
	}))
}
