package di_test

import (
	"context"
	"testing"

	"github.com/mimis-s/mote/framework/di"
)

type benchTask struct {
	cache *cache // 一次性任务构造时注入的共享缓存。
}

func (t *benchTask) Constructor(c *cache) { t.cache = c }

func BenchmarkDI(b *testing.B) {
	node := di.NewNode()
	scope := node.Service("player")
	if err := node.Add(di.Single[*config]()); err != nil {
		b.Fatal(err)
	}
	if err := scope.Add(di.Scoped[*cache](), di.Transient[*benchTask]()); err != nil {
		b.Fatal(err)
	}
	if err := node.Build(); err != nil {
		b.Fatal(err)
	}
	defer node.Close()
	b.Run("ResolveParallel", func(b *testing.B) {
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				if v, err := di.Resolve[*config](node); err != nil || v == nil {
					b.Error(err)
					return
				}
			}
		})
	})
	b.Run("Resolve", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			if _, err := di.Resolve[*config](node); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("Scoped", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			if _, err := di.Resolve[*cache](scope); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("Inject", func(b *testing.B) {
		var target benchTask
		if err := di.Inject(scope, &target); err != nil {
			b.Fatal(err)
		}
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if err := di.Inject(scope, &target); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("Transient", func(b *testing.B) {
		ctx := context.Background()
		for i := 0; i < b.N; i++ {
			if err := di.Use(ctx, scope, func(*benchTask) error { return nil }); err != nil {
				b.Fatal(err)
			}
		}
	})
}
