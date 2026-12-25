package registry

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/mimis-s/mote/framework/app"
)

var sampleTime = func() time.Duration { return time.Duration(time.Now().UnixNano()) }

// TestRegistryLoad 仅在显式提供隔离测试环境时运行。Kubernetes 释放后保留 Lease 对象。
// 三种后端顺序压测，使用相同的租期、服务比例和并发度，不调整客户端限流。
func TestRegistryLoad(t *testing.T) {
	redis, etcd, kube := os.Getenv("MOTE_BENCH_REDIS"), os.Getenv("MOTE_BENCH_ETCD"), os.Getenv("MOTE_BENCH_KUBECONFIG")
	if redis == "" || etcd == "" || kube == "" {
		t.Skip("仅用于临时独占的三套注册中心")
	}
	for _, size := range []int{32, 128} {
		for _, kind := range []string{"redis", "etcd", "kubernetes"} {
			t.Run(fmt.Sprintf("%d/%s", size, kind), func(t *testing.T) {
				c := Config{
					Backend:    kind,
					Namespace:  fmt.Sprintf("bench-%d", time.Now().UnixNano()),
					Redis:      RedisConfig{Addrs: []string{redis}},
					Etcd:       EtcdConfig{Endpoints: []string{etcd}},
					Kubernetes: KubernetesConfig{Kubeconfig: kube},
				}
				runRegistryLoad(t, c, size)
			})
		}
	}
}

func runRegistryLoad(t *testing.T, c Config, size int) {
	log := slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelError}))
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	nodes := make([]*Registry, size)
	for i := range nodes {
		c.Endpoint = fmt.Sprintf("node-%03d:9100", i)
		r, err := newRegistry(app.Cluster, c, nil, log)
		if err != nil {
			t.Fatal(err)
		}
		nodes[i] = r
	}
	// 批量操作每个节点只执行一次，记录排到工作协程后各次调用的耗时。
	batch := func(name string, op func(int) error) {
		lat := make([]time.Duration, size)
		start := time.Now()
		var wg sync.WaitGroup
		for w := 0; w < 16; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := w; i < size; i += 16 {
					at := time.Now()
					err := op(i)
					lat[i] = time.Since(at)
					if err != nil {
						t.Errorf("%s node=%d: %v", name, i, err)
					}
				}
			}()
		}
		wg.Wait()
		reportLoad(t, name, lat, time.Since(start))
	}
	defer func() {
		cleanup, done := context.WithTimeout(context.Background(), 15*time.Second)
		defer done()
		batch("stop", func(i int) error { return nodes[i].Stop(cleanup) })
	}()
	batch("start", func(i int) error { return nodes[i].Start(ctx) })
	if t.Failed() {
		return
	}
	seen := map[uint16]bool{}
	for _, r := range nodes {
		id := r.UIDLease().MachineID
		if id == 0 || seen[id] {
			t.Fatalf("编号冲突 %d", id)
		}
		seen[id] = true
	}
	services := []string{"player", "gateway"}
	batch("publish", func(i int) error {
		return nodes[i].PublishServices(ctx, []string{services[i%2]})
	})
	if t.Failed() {
		return
	}
	// 等待所有节点收敛。服务变更耗时从发布前算起，包含远端提交和最慢观察者。
	await := func(count int) {
		deadline := time.Now().Add(9 * time.Second)
		for i, r := range nodes {
			for {
				s, err := r.Snapshot()
				if err == nil && s.Count("player") == count {
					break
				}
				if time.Now().After(deadline) {
					t.Fatalf("节点 %d 未同步，期望 %d，得到 %d，状态 %+v", i, count, s.Count("player"), r.Stats())
				}
				time.Sleep(time.Millisecond)
			}
		}
	}
	await(size / 2)
	before := time.Now()
	if err := nodes[0].PublishServices(ctx, nil); err != nil {
		t.Fatal(err)
	}
	await(size/2 - 1)
	down := time.Since(before)
	before = time.Now()
	if err := nodes[0].PublishServices(ctx, []string{"player"}); err != nil {
		t.Fatal(err)
	}
	await(size / 2)
	t.Logf("withdraw_all_ms=%.3f publish_all_ms=%.3f", float64(down)/1e6, float64(time.Since(before))/1e6)
	query := func(r *Registry) error {
		result, err := r.Discover(ctx, "player")
		if err == nil && len(result) != size/2 {
			return fmt.Errorf("返回节点数 %d，预期 %d", len(result), size/2)
		}
		return err
	}
	// 轮换调用方，单次只发一个请求，观察没有持续排队时的基线。
	var serial []time.Duration
	for round := 0; round < 3; round++ {
		for _, r := range nodes {
			start := sampleTime()
			if err := query(r); err != nil {
				t.Fatal(err)
			}
			serial = append(serial, sampleTime()-start)
		}
	}
	reportLoad(t, "serial", serial, 0)
	// 模拟单个 Gateway 上 8 个调用方共享一个 Registry。
	// 保留后台自动续租。按完成时间采样，预热与结束时在途请求不计入吞吐。
	const workers = 8
	const window = 8 * time.Second
	begin := time.Now().Add(4 * time.Second)
	end := begin.Add(window)
	var samples [workers][]time.Duration
	var totals [workers]int
	var failures [workers]int
	var wg sync.WaitGroup
	for i := range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			// 精确计数，延迟按固定间隔采样，避免高吞吐下保留数千万个耗时值。
			count := 0
			var sample []time.Duration
			for now := time.Now(); now.Before(end) && ctx.Err() == nil; {
				measuring := !now.Before(begin)
				sampling := measuring && count%64 == 0
				var at time.Duration
				if sampling {
					at = sampleTime()
				}
				err := query(nodes[0])
				now = time.Now()
				if err != nil {
					failures[i]++
					if failures[i] == 1 {
						t.Errorf("并发查询失败: %v", err)
					}
					continue
				}
				if measuring && now.Before(end) {
					if sampling {
						sample = append(sample, sampleTime()-at)
					}
					count++
				}
			}
			totals[i], samples[i] = count, sample
		}()
	}
	wg.Wait()
	var lat []time.Duration
	var failed, total int
	for i := range workers {
		lat = append(lat, samples[i]...)
		failed += failures[i]
		total += totals[i]
	}
	reportLoad(t, "discover8", lat, 0)
	t.Logf("success=%d rate=%.2f/s window=%v", total, float64(total)/window.Seconds(), window)
	// 等待首轮在途续租完成，单列高负载查询节点的续租耗时。
	deadline := time.Now().Add(5 * time.Second)
	for nodes[0].Stats().Renewals == 0 && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	var renew []time.Duration
	var renewErrors, lost, success, syncErrors, full uint64
	for _, r := range nodes {
		s := r.Stats()
		if s.Renewals == 0 || !s.LeaseValid {
			t.Error("租约未续期或已失效", s.MachineID)
		}
		renew = append(renew, s.LastRenewDuration)
		renewErrors += s.RenewErrors
		lost += s.LeaseLosses
		success += s.Renewals
		syncErrors += s.SyncErrors
		full += s.FullSyncs
	}
	reportLoad(t, "renew", renew, 0)
	t.Logf("busy_renew_ms=%.3f renewals=%d renew_errors=%d lost=%d query_failures=%d full_syncs=%d sync_errors=%d", float64(nodes[0].Stats().LastRenewDuration)/1e6, success, renewErrors, lost, failed, full, syncErrors)
	if renewErrors+lost+syncErrors != 0 {
		t.Error("出现续租错误、失权或目录同步错误")
	}
}

// 模拟 128 个节点，其中 64 个提供 player 服务。
func benchmarkRegistry(b *testing.B) *Registry {
	r, err := newRegistry(app.Standalone, Config{}, nil, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		b.Fatal(err)
	}
	ctx := context.Background()
	if err := r.Start(ctx); err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = r.Stop(ctx) })
	var entries []entry
	for i := 1; i <= 128; i++ {
		service := "gateway"
		if i%2 == 0 {
			service = "player"
		}
		entries = append(entries, entry{node: Node{MachineID: uint16(i), Services: []string{service}}})
	}
	r.directory.apply(entries, true)
	return r
}

func BenchmarkRegistryRebuild(b *testing.B) {
	d := &benchmarkRegistry(b).directory
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		d.publish(time.Now(), false)
	}
}

func BenchmarkRegistryReads(b *testing.B) {
	r := benchmarkRegistry(b)
	ctx := context.Background()
	b.Run("Discover", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if nodes, err := r.Discover(ctx, "player"); err != nil || len(nodes) != 64 {
				b.Fatal(err)
			}
		}
	})
	b.Run("SnapshotAt", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			s, err := r.Snapshot()
			if err != nil {
				b.Fatal(err)
			}
			if n, ok := s.At("player", i%s.Count("player")); !ok || n.MachineID == 0 {
				b.Fatal(n)
			}
		}
	})
}

func reportLoad(t *testing.T, name string, lat []time.Duration, elapsed time.Duration) {
	if len(lat) == 0 {
		t.Errorf("%s 没有样本", name)
		return
	}
	slices.Sort(lat)
	q := func(p int) float64 { return float64(lat[(p*len(lat)+99)/100-1]) / 1e6 }
	summary := ""
	if elapsed > 0 {
		summary = fmt.Sprintf(" rate=%.2f/s seconds=%.3f", float64(len(lat))/elapsed.Seconds(), elapsed.Seconds())
	}
	t.Logf("%s n=%d%s p50_ms=%.6f p95_ms=%.6f p99_ms=%.6f", name, len(lat), summary, q(50), q(95), q(99))
}
