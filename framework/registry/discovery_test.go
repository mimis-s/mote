package registry

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/mimis-s/mote/framework/app"
	"go.etcd.io/etcd/api/v3/mvccpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"
	typed "k8s.io/client-go/kubernetes/typed/coordination/v1"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/util/flowcontrol"
)

func TestDirectorySnapshots(t *testing.T) {
	ctx := context.Background()
	r, err := newRegistry(app.Standalone, Config{}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := r.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer r.Stop(ctx)
	d := &r.directory
	n := Node{MachineID: 7, Generation: 1, InstanceID: "old", Services: []string{"player", "battle"}}
	d.apply([]entry{{node: n}}, true)
	view, err := r.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	old, ok := view.At("player", 0)
	if !ok || old.InstanceID != "old" {
		t.Fatal(old)
	}
	if _, ok := view.At("player", -1); ok {
		t.Fatal("负下标")
	}
	if _, ok := view.At("player", 1); ok {
		t.Fatal("下标越界")
	}
	if allocs := testing.AllocsPerRun(1000, func() {
		s, err := r.Snapshot()
		item, ok := s.At("player", 0)
		if err != nil || !ok || item != old {
			panic("快照错误")
		}
	}); allocs != 0 {
		t.Fatalf("选址分配次数 %v", allocs)
	}
	nodes := assertServices(t, r, "player", 1)
	nodes[0].Services[0] = "bad"
	nodes[0].InstanceID = "bad"
	if newCopy := assertServices(t, r, "player", 1); newCopy[0].Services[0] != "player" || newCopy[0].InstanceID != "old" {
		t.Fatal(newCopy)
	}
	updates := r.Stats().SnapshotUpdates
	now := time.Now()
	d.apply([]entry{{node: n, expires: now.Add(time.Minute)}}, false)
	if r.Stats().SnapshotUpdates != updates {
		t.Fatal("心跳触发了重建")
	}
	n.Generation = 2
	n.InstanceID = "new"
	n.Services = []string{"battle"}
	d.apply([]entry{{node: n, expires: now.Add(time.Second)}}, false)
	fresh, _ := r.Snapshot()
	if got, ok := fresh.Lookup(7); !ok || got.InstanceID != "new" || fresh.Count("player") != 0 {
		t.Fatal(got)
	}
	d.expire(now.Add(2 * time.Second))
	assertServices(t, r, "", 0)
	if got, ok := view.Lookup(7); !ok || got != old || view.Count("player") != 1 {
		t.Fatal("旧快照被修改")
	}
}

func TestDirectoryExpiryAfterRenewal(t *testing.T) {
	d := &directory{stats: &counters{}}
	defer d.close()
	now := time.Now()
	n := Node{MachineID: 1, Services: []string{"player", "player", "battle"}}
	d.apply([]entry{{node: n, expires: now.Add(time.Minute)}}, true)
	d.apply([]entry{{node: n, expires: now.Add(2 * time.Minute)}}, false)
	d.expire(now.Add(time.Minute))
	view := d.view.Load().snapshot
	if view.Count("player") != 1 || view.Count("battle") != 1 || d.stats.rebuilds.Load() != 1 {
		t.Fatal("旧期限误删了已续租的节点，或重复计入同一服务")
	}
	// 插入更早的期限，验证无需新的后端事件也能自动剔除。
	other := Node{MachineID: 2, Services: []string{"gateway"}}
	d.apply([]entry{{node: other, expires: time.Now().Add(50 * time.Millisecond)}}, false)
	if d.view.Load().snapshot.Count("gateway") != 1 {
		t.Fatal("未发布短租期节点")
	}
	timeout := time.Now().Add(3 * time.Second)
	for d.view.Load().snapshot.Count("gateway") != 0 {
		if time.Now().After(timeout) {
			t.Fatal("未按新的到期时间触发检查")
		}
		time.Sleep(5 * time.Millisecond)
	}
	d.close()
	d.expire(now.Add(time.Hour))
	if d.view.Load() != nil || d.nextExpiry != (time.Time{}) {
		t.Fatal("关闭后仍有目录或过期任务")
	}
}

func TestDiscoveryStalenessAndLocalPublish(t *testing.T) {
	r := startNode(t, clusterConfig(miniredis.RunT(t).Addr()))
	ctx := context.Background()
	if err := r.PublishServices(ctx, []string{"player"}); err != nil {
		t.Fatal(err)
	}
	// 只模拟同步状态的时间推进，不改变真实租约。
	d := &r.directory
	d.mu.Lock()
	v := *d.view.Load()
	v.stale = true
	v.confirmed = time.Now().Add(-maxStale)
	d.view.Store(&v)
	if _, err := r.Discover(ctx, "player"); !errors.Is(err, ErrUnavailable) {
		d.mu.Unlock()
		t.Fatal(err)
	}
	if !r.Stats().LeaseValid || r.Stats().DiscoveryState != "unavailable" {
		d.mu.Unlock()
		t.Fatal("目录超期影响了授权")
	}
	d.mu.Unlock()
	d.apply(nil, true)
	assertServices(t, r, "player", 1)
	if err := r.PublishServices(ctx, nil); err != nil {
		t.Fatal(err)
	}
	old := r.self
	old.Services = []string{"player"}
	d.apply([]entry{{node: old}}, false)
	assertServices(t, r, "player", 0)
}

func TestDirectoryConcurrentReads(t *testing.T) {
	r, err := newRegistry(app.Standalone, Config{}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err = r.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer r.Stop(ctx)
	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 1000 {
				v, err := r.Snapshot()
				if err != nil {
					t.Error(err)
					return
				}
				if v.Count("player") != v.Count("battle") {
					t.Error("读取到半个批次")
					return
				}
				if nodes, err := r.Discover(ctx, "player"); err != nil {
					t.Error(err)
					return
				} else if len(nodes) > 0 {
					nodes[0].Services[0] = "modified"
				}
			}
		}()
	}
	for range 100 {
		if err := r.PublishServices(ctx, []string{"player", "battle"}); err != nil {
			t.Fatal(err)
		}
		if err := r.PublishServices(ctx, nil); err != nil {
			t.Fatal(err)
		}
	}
	wg.Wait()
}

func TestKubernetesIndependentLimiters(t *testing.T) {
	shared := flowcontrol.NewTokenBucketRateLimiter(1, 1)
	a, b := kubeClients(&rest.Config{RateLimiter: shared, Timeout: time.Second}, 30*time.Second)
	if a.RateLimiter == shared || b.RateLimiter == shared || a.RateLimiter == b.RateLimiter || a.Timeout != 5*time.Second || b.Timeout != 0 {
		t.Fatal("客户端没有正确隔离")
	}
	for range 5 {
		if !b.RateLimiter.TryAccept() {
			t.Fatal("发现突发额度不足")
		}
	}
	if b.RateLimiter.TryAccept() {
		t.Fatal("发现限流器未生效")
	}
	if !a.RateLimiter.TryAccept() || !a.RateLimiter.TryAccept() {
		t.Fatal("发现耗尽了续租额度")
	}
}

type expiredWatch struct {
	typed.LeaseInterface        // 其余请求仍走模拟服务。
	version              string // 记录续看的版本。
}

func (w *expiredWatch) Watch(_ context.Context, opts metav1.ListOptions) (watch.Interface, error) {
	w.version = opts.ResourceVersion
	stream := watch.NewRaceFreeFake()
	stream.Error(&metav1.Status{Status: metav1.StatusFailure, Code: 410, Reason: metav1.StatusReasonExpired})
	return stream, nil
}

func TestKubernetesExpiredWatch(t *testing.T) {
	b, err := connectKubernetes(kubeConfig(t))
	if err != nil {
		t.Fatal(err)
	}
	w := &expiredWatch{LeaseInterface: b.discover}
	b.discover = w
	b.version = "opaque-version"
	if err := b.follow(context.Background(), &directory{}); err == nil || w.version != "opaque-version" || b.version != "" {
		t.Fatal(err, w.version, b.version)
	}
	d := &directory{stats: &counters{}}
	d.view.Store(&directoryView{confirmed: time.Now().Add(-maxStale)})
	b.version = "old"
	if err := b.follow(context.Background(), d); err == nil || w.version != "0" || d.stats.loads.Load() != 1 {
		t.Fatal("过期目录未先重新 List", err, w.version)
	}
}

type watchHistory struct {
	clientv3.Watcher                    // 只覆盖测试所需的 Watch。
	events           clientv3.WatchChan // 按序回放同一修订的两次写入和一次压缩通知。
}

func (w watchHistory) Watch(context.Context, string, ...clientv3.OpOption) clientv3.WatchChan {
	return w.events
}

func TestEtcdAtomicBatchAndCompaction(t *testing.T) {
	events := make(chan clientv3.WatchResponse, 2)
	events <- clientv3.WatchResponse{Events: []*clientv3.Event{
		{Kv: &mvccpb.KeyValue{Key: []byte("/nodes/1"), Value: []byte(`{"machine_id":1,"services":["player"]}`), ModRevision: 10, Lease: 1}},
		{Kv: &mvccpb.KeyValue{Key: []byte("/nodes/2"), Value: []byte(`{"machine_id":2,"services":["player"]}`), ModRevision: 10, Lease: 2}},
	}}
	events <- clientv3.WatchResponse{CompactRevision: 20, Canceled: true}
	close(events)
	b := &etcdBackend{client: &clientv3.Client{Watcher: watchHistory{events: events}}, prefix: "/", revision: 9}
	d := &directory{stats: &counters{}}
	d.apply(nil, true)
	if err := b.follow(context.Background(), d); !errors.Is(err, rpctypes.ErrCompacted) || b.revision != 0 {
		t.Fatal(err, b.revision)
	}
	if d.stats.rebuilds.Load() != 2 || d.view.Load().snapshot.Count("player") != 2 {
		t.Fatal("同一修订未完整提交")
	}
}
