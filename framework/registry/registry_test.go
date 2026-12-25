package registry

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/mimis-s/mote/framework/app"
	"github.com/mimis-s/mote/framework/config"
	"github.com/mimis-s/mote/framework/di"
	"github.com/mimis-s/mote/framework/logger"
	"github.com/mimis-s/mote/framework/uid"
)

type service string

func (s service) Name() string                 { return string(s) }
func (s service) Register(*di.Container) error { return nil }

type capture struct {
	target **Registry // 将注入的节点实例交给测试调用方。
}

func (c capture) Constructor(r *Registry) (*service, error) {
	*c.target = r
	return new(service), nil
}

func TestLocalLifecycle(t *testing.T) {
	ctx := context.Background()
	var r *Registry
	b := app.NewBuilder().AddService(service("player")).AddService(service("world")).Add(di.Provide(capture{&r}))
	Register(b, Config{})
	a, err := b.Build()
	if err != nil {
		t.Fatal(err)
	}
	if _, err = r.Self(); !errors.Is(err, ErrClosed) {
		t.Fatal(err)
	}
	if err := a.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer a.Stop(ctx)
	if r.remote != nil || r.cancel != nil {
		t.Fatal("单点不应启动 Redis 或续租")
	}
	if id, err := uid.New(); err != nil || id.MachineID() != 0 {
		t.Fatal(id, err)
	}
	n, err := r.Self()
	if err != nil || !slices.Equal(n.Services, []string{"player", "world"}) {
		t.Fatal(n, err)
	}
	n.Services[0] = "changed"
	if err := a.StopService(ctx, "world"); err != nil {
		t.Fatal(err)
	}
	assertServices(t, r, "player", 1)
	assertServices(t, r, "world", 0)
	if s := r.Stats(); !s.LeaseValid || s.LeaseRemaining != 0 || s.PublishedServices != 1 || s.Publishes != 2 || s.Discoveries != 2 || s.EmptyDiscoveries != 1 {
		t.Fatal(s)
	}
	if err := a.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	if s := r.Stats(); s.LeaseValid || s.PublishedServices != 0 || s.Publishes != 3 || s.LeaseLosses != 0 {
		t.Fatal(s)
	}
	if _, err := uid.New(); !errors.Is(err, uid.ErrNotReady) {
		t.Fatal(err)
	}
	if _, err := r.Self(); !errors.Is(err, ErrClosed) {
		t.Fatal(err)
	}
}

func assertServices(t *testing.T, r *Registry, name string, want int) []Node {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if s, e := r.Snapshot(); e == nil && s.Count(name) == want {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	nodes, err := r.Discover(context.Background(), name)
	if err != nil || len(nodes) != want {
		t.Fatalf("查询 %q 期望 %d 个节点，得到 %+v, %v", name, want, nodes, err)
	}
	return nodes
}

func clusterConfig(addr string) Config {
	return Config{Namespace: fmt.Sprintf("test-%d", time.Now().UnixNano()), Endpoint: "player-1:9000",
		MachineID: uid.Cluster{Min: 21, Max: 22}, Redis: RedisConfig{Addrs: []string{addr}}}
}

func startNode(t *testing.T, c Config) *Registry {
	t.Helper()
	r, err := newRegistry(app.Cluster, c, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = r.Stop(context.Background()) })
	if err := r.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	return r
}

func TestOwnership(t *testing.T) {
	checkBackend(t, clusterConfig(miniredis.RunT(t).Addr()))
}

func TestConcurrentAllocation(t *testing.T) {
	c := clusterConfig(miniredis.RunT(t).Addr())
	c.MachineID = uid.Cluster{Min: 4088, Max: 4095}
	testConcurrentAllocation(t, c)
}

func testConcurrentAllocation(t *testing.T, c Config) {
	ctx := context.Background()
	var wg sync.WaitGroup
	const count = 16
	ids := make(chan uint16, count)
	for i := 0; i < count; i++ {
		r, err := newRegistry(app.Cluster, c, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = r.Stop(ctx) })
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := r.Start(ctx); err == nil {
				ids <- r.UIDLease().MachineID
			} else if !errors.Is(err, ErrExhausted) {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	close(ids)
	seen := map[uint16]bool{}
	for id := range ids {
		if seen[id] || id < c.MachineID.Min || id > c.MachineID.Max {
			t.Errorf("编号重复或越界 %d", id)
		}
		seen[id] = true
	}
	if len(seen) != 8 {
		t.Fatal(seen)
	}
}

func TestExternalRedis(t *testing.T) {
	addr := os.Getenv("MOTE_TEST_REDIS")
	if addr == "" {
		t.Skip("设置 MOTE_TEST_REDIS 以使用独立测试实例")
	}
	checkBackend(t, clusterConfig(addr))
	c := clusterConfig(addr)
	c.MachineID = uid.Cluster{Min: 4088, Max: 4095}
	testConcurrentAllocation(t, c)
}

func TestExpiredOwner(t *testing.T) {
	m := miniredis.RunT(t)
	now := time.Now()
	m.SetTime(now)
	c := clusterConfig(m.Addr())
	c.MachineID.Max = c.MachineID.Min
	r := startNode(t, c)
	ctx := context.Background()
	if err := r.PublishServices(ctx, []string{"player"}); err != nil {
		t.Fatal(err)
	}
	m.SetTime(now.Add(time.Minute))
	observer := c
	observer.MachineID = uid.Cluster{Min: 30, Max: 30}
	assertServices(t, startNode(t, observer), "player", 0)
	if err := r.renew(ctx, r.lease.Load()); !errors.Is(err, ErrLost) {
		t.Fatal(err)
	}
	other := startNode(t, c)
	if err := other.PublishServices(ctx, []string{"player"}); err != nil {
		t.Fatal(err)
	}
	if err := r.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	assertServices(t, other, "player", 1)
}

func TestClusterConfigAndLoss(t *testing.T) {
	m := miniredis.RunT(t)
	path := filepath.Join(t.TempDir(), "app.yaml")
	raw := fmt.Sprintf("registry:\n  endpoint: player-1:9000\n  machine_id: {min: 81, max: 81}\n  lease_ttl: 3s\n  renew_interval: 100ms\n  redis:\n    addrs: [%q]\n", m.Addr())
	if err := os.WriteFile(path, []byte(raw), 0600); err != nil {
		t.Fatal(err)
	}
	b, err := app.NewBuilderFromArgs([]string{"--config", path, "--mode", "cluster", "--services", "player"})
	if err != nil {
		t.Fatal(err)
	}
	var r *Registry
	b.AddService(service("player")).AddService(service("world")).Add(di.Provide(capture{&r}))
	RegisterFromConfig(b)
	a, err := b.Build()
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := a.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer a.Stop(ctx)
	assertServices(t, r, "player", 1)
	assertServices(t, r, "world", 0)
	id, err := uid.New()
	if err != nil || id.MachineID() != 81 {
		t.Fatal(id, err)
	}
	before := r.UIDLease()
	deadline := time.Now().Add(3 * time.Second)
	for !r.UIDLease().Deadline.After(before.Deadline) {
		if time.Now().After(deadline) {
			t.Fatal("没有按时续租")
		}
		time.Sleep(10 * time.Millisecond)
	}
	m.FlushAll()
	for {
		_, err = uid.New()
		if errors.Is(err, uid.ErrNotReady) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("清空 Redis 后未停服", err)
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err := a.Stop(ctx); !errors.Is(err, ErrLost) {
		t.Fatal(err)
	}
	if s := r.Stats(); s.LeaseLosses != 1 || s.RenewErrors == 0 || s.LeaseValid || s.PublishedServices != 0 {
		t.Fatal(s)
	}
}

type windowStore struct {
	mu  sync.Mutex // 保护持久化上界。
	end int64      // 模拟数据库中已预留的时间上界。
}

type failStart struct {
	directory *Registry // 业务启动时检查当前节点尚未对外发布。
}

func (p *failStart) Constructor(r *Registry)    { p.directory = r }
func (p *failStart) Init(context.Context) error { return nil }
func (p *failStart) Stop(context.Context) error { return nil }

var errTestStart = errors.New("模拟业务启动失败")

func (p *failStart) Start(ctx context.Context) error {
	nodes, err := p.directory.Discover(ctx, "")
	if err != nil || len(nodes) != 0 {
		return fmt.Errorf("提前发布节点 %v, %v", nodes, err)
	}
	return errTestStart
}

func TestRollbackReleasesMachine(t *testing.T) {
	c := clusterConfig(miniredis.RunT(t).Addr())
	c.MachineID.Max = c.MachineID.Min
	b := app.NewBuilder().WithMode(app.Cluster).AddService(service("player")).WithServices("player")
	Register(b, c)
	b.Add(di.Single[*failStart]())
	a, err := b.Build()
	if err != nil {
		t.Fatal(err)
	}
	if err := a.Start(context.Background()); !errors.Is(err, errTestStart) {
		t.Fatal(err)
	}
	if _, err := uid.New(); !errors.Is(err, uid.ErrNotReady) {
		t.Fatal(err)
	}
	next := startNode(t, c)
	if next.UIDLease().Generation != 2 {
		t.Fatal(next.UIDLease())
	}
}

func TestProtectedRenewalFailure(t *testing.T) {
	m := miniredis.RunT(t)
	c := clusterConfig(m.Addr())
	c.LeaseTTL = 600 * time.Millisecond
	c.RenewInterval = 75 * time.Millisecond
	store := new(windowStore)
	r, err := newRegistry(app.Cluster, c, store, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := r.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer r.Stop(ctx)
	first := r.UIDLease()
	if first.EndTick <= first.StartTick {
		t.Fatal(first)
	}
	// 模拟持久层拒绝进一步扩展，已确认的窗口仍然有效。
	store.mu.Lock()
	store.end = first.EndTick + 1
	store.mu.Unlock()
	select {
	case err := <-r.Lost():
		if !errors.Is(err, ErrLost) {
			t.Fatal(err)
		}
	case <-time.After(4 * time.Second):
		t.Fatal("窗口扩展失败后未停止发号")
	}
	if l := r.UIDLease(); l != (uid.Lease{}) {
		t.Fatal(l)
	}
	if s := r.Stats(); s.WindowReservations != 1 || s.WindowErrors == 0 || s.LeaseLosses != 1 {
		t.Fatal(s)
	}
}

func TestRegistryLoggerAndStats(t *testing.T) {
	m := miniredis.RunT(t)
	c := clusterConfig(m.Addr())
	c.Redis.Password = "test-redis-password"
	m.RequireAuth(c.Redis.Password)
	path := filepath.Join(t.TempDir(), "logging.yaml")
	if err := os.WriteFile(path, []byte("logger:\n  format: json\n  async: true\n"), 0600); err != nil {
		t.Fatal(err)
	}
	b, err := app.NewBuilderFromArgs([]string{"--config", path, "--mode", "cluster", "--services", "player"})
	if err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	var r *Registry
	b.AddService(service("player")).Add(di.Provide(capture{&r}),
		di.SingleProvide(config.Section[logger.Config]("logger")),
		di.SingleProvide(logger.Factory{Writer: &out}))
	Register(b, c, WithLogger())
	a, err := b.Build()
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := a.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer a.Stop(ctx)
	s := r.Stats()
	if !s.LeaseValid || s.LeaseRemaining <= 0 || s.MachineID != 21 || s.Generation != 1 || s.PublishedServices != 1 {
		t.Fatal(s)
	}
	m.SetError("ERR test-backend-secret")
	m.Publish(r.remote.(*redisBackend).channel, "dirty")
	waitState(t, r, "stale")
	for i := 0; i < 3; i++ {
		if err := r.renew(ctx, r.lease.Load()); err == nil {
			t.Fatal("续租应该失败")
		}
		if nodes, err := r.Discover(ctx, "player"); err != nil || len(nodes) != 1 {
			t.Fatal("短暂故障时应读取缓存", err)
		}
	}
	s = r.Stats()
	if s.RenewErrors != 3 || s.ConsecutiveRenewErrors != 3 || s.DiscoverErrors != 0 || s.Discoveries != 3 || s.LeaseLosses != 0 {
		t.Fatal(s)
	}
	m.SetError("")
	waitState(t, r, "healthy")
	if err := r.renew(ctx, r.lease.Load()); err != nil {
		t.Fatal(err)
	}
	assertServices(t, r, "player", 1)
	assertServices(t, r, "gateway", 0)
	s = r.Stats()
	if s.ConsecutiveRenewErrors != 0 || s.Renewals != 1 || s.LastRenewAt.IsZero() || s.Discoveries != 5 || s.DiscoverErrors != 0 || s.EmptyDiscoveries != 1 {
		t.Fatal(s)
	}
	if err := a.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	logs := out.String()
	for _, msg := range []string{"注册中心已取得节点身份", "节点服务已发布", "注册中心续租失败", "注册中心续租恢复", "服务目录读取失败", "服务目录读取恢复", "节点服务已撤下", "注册中心已停止"} {
		if strings.Count(logs, msg) != 1 {
			t.Fatalf("日志 %s 未出现恰好一次，实际输出 %s", msg, logs)
		}
	}
	if !strings.Contains(logs, `"service":"registry"`) || !strings.Contains(logs, `"machine_id":21`) ||
		strings.Contains(logs, c.Redis.Password) || strings.Contains(logs, "test-backend-secret") {
		t.Fatal(logs)
	}
}

func TestStatsConcurrent(t *testing.T) {
	ctx := context.Background()
	r, err := newRegistry(app.Standalone, Config{}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err = r.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer r.Stop(ctx)
	if err = r.PublishServices(ctx, []string{"player"}); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				if _, err := r.Discover(ctx, "player"); err != nil {
					t.Error(err)
					return
				}
				_ = r.Stats()
			}
		}()
	}
	wg.Wait()
	if s := r.Stats(); s.Discoveries != 800 || s.DiscoverErrors != 0 || s.EmptyDiscoveries != 0 {
		t.Fatal(s)
	}
	if allocs := testing.AllocsPerRun(100, func() { _ = r.Stats() }); allocs != 0 {
		t.Fatalf("采集快照分配了 %v 次", allocs)
	}
}

func TestExpiredRenewalNeverReopens(t *testing.T) {
	r := startNode(t, clusterConfig(miniredis.RunT(t).Addr()))
	old := r.lease.Load()
	r.revoke(ErrLost)
	if err := r.renew(context.Background(), old); !errors.Is(err, ErrLost) {
		t.Fatal(err)
	}
	if r.lease.Load() != nil {
		t.Fatal("撤销后迟到的响应恢复了租约")
	}
}

var errOverlap = errors.New("测试窗口重叠")

func (w *windowStore) Reserve(_ context.Context, _ uint16, from, until int64) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if from < w.end || from >= until {
		return errOverlap
	}
	w.end = until
	return nil
}

func TestWindowAtTimestampLimit(t *testing.T) {
	ctx := context.Background()
	end := time.UnixMilli(uid.EpochMillis + uid.TickLimit*uid.Tick.Milliseconds())
	store := new(windowStore)
	r := &Registry{cfg: Config{LeaseTTL: time.Minute}, store: store, anchor: end.Add(-uid.Tick)}
	var lease uid.Lease
	for range 2 {
		if err := r.reserve(ctx, &lease, r.anchor); err != nil {
			t.Fatal(err)
		}
	}
	if lease.StartTick != uid.TickLimit-1 || store.end != uid.TickLimit || r.Stats().WindowReservations != 1 {
		t.Fatal("最后一个窗口越界或重复预留", lease)
	}
	if err := r.reserve(ctx, &lease, end); !errors.Is(err, uid.ErrTime) {
		t.Fatal(err)
	}
}

func TestProtectedRestart(t *testing.T) {
	store := new(windowStore)
	ctx := context.Background()
	build := func() *app.Application {
		b := app.NewBuilder().Add(di.Supply(store))
		Register(b, Config{}, WithTimeWindowStore[*windowStore]())
		a, err := b.Build()
		if err != nil {
			t.Fatal(err)
		}
		return a
	}
	a := build()
	if err := a.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer a.Stop(ctx)
	if id, err := uid.New(); err != nil || id.MachineID() != 0 {
		t.Fatal(id, err)
	}
	if err := a.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	if err := build().Start(ctx); !errors.Is(err, errOverlap) {
		t.Fatal("重叠窗口未被拒绝", err)
	}
	if _, err := uid.New(); !errors.Is(err, uid.ErrNotReady) {
		t.Fatal(err)
	}
}

func TestInvalidConfig(t *testing.T) {
	for _, c := range []Config{{}, {Namespace: "x}"}, {MachineID: uid.Cluster{Min: 2, Max: 1}}, {LeaseTTL: -time.Second}, {RenewInterval: 29 * time.Second}, {Redis: RedisConfig{Addrs: []string{" "}}}} {
		if _, err := newRegistry(app.Cluster, c, nil, nil); err == nil {
			t.Fatal(c)
		}
	}
	b := app.NewBuilder()
	Register(b, Config{}, WithTimeWindowStore[*windowStore]())
	if _, err := b.Build(); err == nil {
		t.Fatal("存储未登记却构建成功")
	}
}
func waitState(t *testing.T, r *Registry, want string) {
	t.Helper()
	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		if r.Stats().DiscoveryState == want {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("未切换到目标目录状态", want, r.Stats())
}
