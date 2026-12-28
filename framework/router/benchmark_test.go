package router

import (
	"math/rand/v2"
	"strconv"
	"sync/atomic"
	"testing"
)

// 用原子计数模拟调用方观测的在途量。所有测试从运行中的 Registry 取快照。
func BenchmarkSelect(b *testing.B) {
	for _, n := range []int{1, 16, 128, 1024} {
		b.Run(strconv.Itoa(n), func(b *testing.B) {
			active := make([]atomic.Int64, n+2)
			for i := range active {
				active[i].Store(int64(i % 16))
			}
			r, _ := setup(b, n, func(route Route, _ string) (int64, bool) {
				v := active[route.Target.MachineID].Load()
				return v, v >= 0
			})
			s, _ := r.reg.Snapshot()
			target, _ := s.At("activity", 0)
			balanced := Request{Service: "activity", Policy: Balanced}
			run := func(name string, req Request, expected error) {
				b.Run(name, func(b *testing.B) {
					b.ReportAllocs()
					for i := 0; i < b.N; i++ {
						if _, err := r.Select(req); err != expected {
							b.Fatal(err)
						}
					}
				})
			}
			run("Balanced", balanced, nil)
			if n != 128 {
				return
			}
			affinity := Request{Service: "player", Policy: Affinity, Node: target}
			run("AffinityHit", affinity, nil)
			affinity.Node.Generation++
			run("AffinityStale", affinity, nil)
			run("Direct", Request{Service: "player", Policy: Direct, Node: target}, nil)
			run("DirectStale", Request{Service: "player", Policy: Direct, Node: affinity.Node}, ErrUnavailable)
			for i := 2; i < len(active); i++ {
				if i%10 != 0 {
					active[i].Store(-1)
				}
			}
			run("Down90Pct", balanced, nil)
			for i := range active {
				active[i].Store(-1)
			}
			run("AllDown", balanced, ErrUnavailable)
		})
	}
}

// 每个并发调用者保存自己的会话首选节点，模拟登录后的混合流量。
// 这里只测选址，调用后立即归还计数，不包含业务处理或网络等待。
func BenchmarkMMO(b *testing.B) {
	const nodes = 128
	var active [nodes + 2]atomic.Int64
	r, _ := setup(b, nodes, func(route Route, _ string) (int64, bool) {
		return active[route.Target.MachineID].Load(), true
	})
	s, _ := r.reg.Snapshot()
	b.Run("Parallel", func(b *testing.B) {
		b.ReportAllocs()
		b.RunParallel(func(pb *testing.PB) {
			player, _ := s.At("player", rand.IntN(s.Count("player")))
			world, _ := s.At("map", rand.IntN(s.Count("map")))
			requests := [3]Request{
				{Service: "player", Policy: Affinity, Node: player},
				{Service: "activity", Policy: Balanced},
				{Service: "map", Policy: Direct, Node: world},
			}
			for pb.Next() {
				i := rand.IntN(10)
				k := 0
				if i >= 9 {
					k = 2
				} else if i >= 7 {
					k = 1
				}
				route, err := r.Select(requests[k])
				if err != nil {
					b.Error(err)
					return
				}
				counter := &active[route.Target.MachineID]
				counter.Add(1)
				if k == 0 {
					requests[0].Node = route.Target
				}
				counter.Add(-1)
			}
		})
	})
}
