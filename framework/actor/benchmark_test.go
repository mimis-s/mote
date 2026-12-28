package actor_test

import (
	"context"
	"errors"
	"runtime"
	"testing"

	"github.com/mimis-s/mote/framework/actor"
)

// 每个兄弟调用都经过成员查找、重入校验、调用帧切换和实际的业务方法。
func tenCalls(c actor.Context) (int64, error) {
	var total int64
	for range 10 {
		n, err := inventory.consume(c, 1)
		if err != nil {
			return 0, err
		}
		total = n
	}
	return total, nil
}

func BenchmarkDirect(b *testing.B) {
	var target bag
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_, _ = target.consume(actor.Context{}, 1)
	}
	if target.total != int64(b.N) {
		b.Fatal(target.total)
	}
}

func (b *bag) inspect(c actor.Context, n int64) (int64, error) {
	if c.Self() != inventory.Ref() || c.Caller() != playerRef || c.Origin() != gateway || c.RequestID() != 10 {
		return 0, errors.New("调用身份异常")
	}
	return b.consume(c, n)
}

func BenchmarkSameGroup(b *testing.B) {
	req, first := deepRequest(actor.MaxDepth)
	cases := []struct {
		name   string                    // 压测场景。
		invoke func(actor.Context) error // 每轮执行一次完整场景。
	}{
		{"Bag", func(c actor.Context) error { _, err := inventory.consume(c, 1); return err }},
		{"BagWithIdentity", func(c actor.Context) error {
			_, err := actor.Call(c, inventory.Ref(), (*bag).inspect, int64(1))
			return err
		}},
		{"HeroBag", func(c actor.Context) error { _, err := actor.Call(c, heroRef, (*hero).upgrade, int64(1)); return err }},
		{"Sibling10", func(c actor.Context) error { _, err := tenCalls(c); return err }},
		{"Depth16", func(c actor.Context) error { _, err := actor.Call(c, first, (*link).step, 1); return err }},
		{"RejectReentry", func(c actor.Context) error {
			_, err := actor.Call(c, playerRef, (*bag).consume, int64(1))
			if err != actor.ErrReentrant {
				return errors.New("没有拒绝重入")
			}
			return nil
		}},
	}
	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			err := actor.Run(context.Background(), req, func(c actor.Context) error {
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					if err := tc.invoke(c); err != nil {
						return err
					}
				}
				b.StopTimer()
				return nil
			})
			if err != nil {
				b.Fatal(err)
			}
		})
	}
}

func (b *bag) withID(c actor.Context, n int64) (int64, error) {
	id, err := c.CallID()
	if err != nil {
		return 0, err
	}
	return b.consume(c, (id&1)+n)
}

func BenchmarkRequest(b *testing.B) {
	for _, name := range []string{"KnownRequestID", "NewRequestID", "NewRequestAndCallID"} {
		b.Run(name, func(b *testing.B) {
			req := playerRequest()
			if name != "KnownRequestID" {
				startUID(b)
				req.RequestID = 0
			}
			handler := func(c actor.Context) error {
				if name == "NewRequestAndCallID" {
					_, err := actor.Call(c, inventory.Ref(), (*bag).withID, int64(1))
					return err
				}
				_, err := inventory.consume(c, 1)
				return err
			}
			if err := actor.Run(context.Background(), req, handler); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if err := actor.Run(context.Background(), req, handler); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// 每个并发工作协程拥有独立的玩家状态，单次请求同步调用十次背包。
func BenchmarkParallelPlayers(b *testing.B) {
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		req := playerRequest()
		for pb.Next() {
			if err := actor.Run(context.Background(), req, func(c actor.Context) error {
				_, err := tenCalls(c)
				return err
			}); err != nil {
				b.Error(err)
				return
			}
		}
	})
}

func TestSameGroupAllocs(t *testing.T) {
	req, first := deepRequest(actor.MaxDepth)
	if err := actor.Run(context.Background(), req, func(c actor.Context) error {
		allocs := testing.AllocsPerRun(1000, func() {
			if _, err := actor.Call(c, heroRef, (*hero).upgrade, int64(1)); err != nil {
				t.Fatal(err)
			}
			if _, err := tenCalls(c); err != nil {
				t.Fatal(err)
			}
			if _, err := actor.Call(c, first, (*link).step, 1); err != nil {
				t.Fatal(err)
			}
		})
		if allocs != 0 {
			t.Fatalf("同组调用平均分配 %.2f 次", allocs)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

// 使用独立进程单跑该测试，检查整数平均值可能掩盖的低频分配。
func TestAllocationTotals(t *testing.T) {
	if testing.Short() {
		t.Skip("跳过累计分配统计")
	}
	const count = 100000
	req := playerRequest()
	invoke := func(c actor.Context) error {
		_, err := tenCalls(c)
		return err
	}
	measure := func(name string, fn func() error) {
		t.Helper()
		if err := fn(); err != nil {
			t.Fatal(err)
		}
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		for range count {
			if err := fn(); err != nil {
				t.Fatal(err)
			}
		}
		runtime.ReadMemStats(&after)
		t.Logf("%s，共 %d 次组内调用，累计分配 %d 次、%d 字节", name, count*10, after.Mallocs-before.Mallocs, after.TotalAlloc-before.TotalAlloc)
	}
	if err := actor.Run(context.Background(), req, func(c actor.Context) error {
		measure("同一根请求", func() error { return invoke(c) })
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	measure("每十次重新进入根请求", func() error { return actor.Run(context.Background(), req, invoke) })
	if req.Members[inventory.Ref()].(*bag).total != 2*(count+1)*10 {
		t.Fatal("调用数量不一致")
	}
}
