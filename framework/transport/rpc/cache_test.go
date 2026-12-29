package rpc

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/mimis-s/mote/framework/app"
	"github.com/mimis-s/mote/framework/config"
	"github.com/mimis-s/mote/framework/di"
	"github.com/mimis-s/mote/framework/registry"
	"github.com/mimis-s/mote/framework/tracing"
	"github.com/mimis-s/mote/framework/transport/rpc/wire"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	health "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/test/bufconn"
)

type observeFunc func(Result)

func (f observeFunc) ObserveRPC(r Result) { f(r) }

func TestCacheObservation(t *testing.T) {
	observed, previous := 0, 0
	f := cacheFactory{policy: Policy{Observe: func(Result) { previous++ }}}
	cache, err := f.Constructor(nil, di.Optional[*config.Live[Config]]{}, di.Optional[tracing.Provider]{}, di.Optional[ResultObserver]{Value: observeFunc(func(Result) { observed++ })})
	if err != nil {
		t.Fatal(err)
	}
	defer cache.Close()
	cache.policy.Observe(Result{Method: method})
	if observed != 1 || previous != 1 {
		t.Fatal(observed, previous)
	}
	client := new(Client)
	client.inFlight.Add(3)
	client.breakers.Store("open", &breaker{state: Open})
	client.breakers.Store("probe", &breaker{state: HalfOpen})
	cache.clients.Store(remoteNode, client)
	stats := cache.Stats()
	cache.clients.Delete(remoteNode)
	if stats != (CacheStats{Targets: 1, InFlight: 3, Open: 1, HalfOpen: 1}) || cache.Stats() != (CacheStats{}) {
		t.Fatal(stats)
	}
}

type cacheNode struct {
	scope *di.Container // 验证应用实际装配的缓存。
}

func (*cacheNode) Name() string                         { return "gateway" }
func (n *cacheNode) Register(scope *di.Container) error { n.scope = scope; return nil }

var remoteNode = registry.Target{MachineID: 2, InstanceID: "player-2", Generation: 1, Endpoint: "remote:9100"}

func publishTarget(t *testing.T, m *miniredis.Miniredis, target registry.Target) {
	t.Helper()
	id := strconv.Itoa(int(target.MachineID))
	body, err := json.Marshal(registry.Node{MachineID: target.MachineID, InstanceID: target.InstanceID, Generation: target.Generation, Endpoint: target.Endpoint, Services: []string{"player", "activity"}})
	if err != nil {
		t.Fatal(err)
	}
	m.HSet("{mote}:registry:nodes", id, string(body))
	if _, err = m.ZAdd("{mote}:registry:expires", float64(time.Now().Add(time.Hour).UnixMilli()), id); err != nil {
		t.Fatal(err)
	}
	m.Publish("{mote}:registry:changes", id)
}

func setupCache(t *testing.T, policy Policy, opts ...grpc.DialOption) (*ClientCache, *miniredis.Miniredis, *app.Application) {
	t.Helper()
	m := miniredis.RunT(t)
	publishTarget(t, m, remoteNode)
	svc := new(cacheNode)
	b := app.NewBuilder().WithMode(app.Cluster).WithServices("gateway").AddService(svc)
	registry.Register(b, registry.Config{Endpoint: "local:9100", Redis: registry.RedisConfig{Addrs: []string{m.Addr()}}})
	RegisterFromConfig(b)
	RegisterClientCache(b, policy, opts...)
	a, err := b.Build()
	if err != nil {
		t.Fatal(err)
	}
	if err = a.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := a.Stop(context.Background()); err != nil {
			t.Error(err)
		}
	})
	cache, err := di.Resolve[*ClientCache](svc.scope)
	if err != nil || cache.policy.Live == nil {
		t.Fatal("没有注入 RPC 配置", err)
	}
	return cache, m, a
}

func TestClientCacheReuse(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	ln := bufconn.Listen(1 << 20)
	entered := make(chan struct{})
	release := make(chan struct{})
	server := grpc.NewServer(ServerOptions(Target{InstanceID: remoteNode.InstanceID, Generation: remoteNode.Generation}, func(context.Context, string, *wire.Call) error { return nil })...)
	health.RegisterHealthServer(server, &testServer{check: func(ctx context.Context, _ string) error {
		close(entered)
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}})
	go server.Serve(ln)
	defer server.Stop()
	var dials atomic.Int32
	cache, _, a := setupCache(t, Policy{MaxInFlight: 1}, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithBlock(), grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
		dials.Add(1)
		return ln.DialContext(ctx)
	}))
	if n, ok := cache.Load(remoteNode, method); n != 0 || !ok || cache.pending != nil {
		t.Fatal("选址触发了拨号")
	}
	const count = 128
	start := make(chan struct{})
	got := make(chan *Client, count)
	for range count {
		go func() {
			<-start
			client, err := cache.Get(ctx, remoteNode)
			if err != nil {
				t.Error(err)
			}
			got <- client
		}()
	}
	close(start)
	first := receive(t, ctx, got)
	for range count - 1 {
		if receive(t, ctx, got) != first {
			t.Fatal("并发访问未复用同一个客户端")
		}
	}
	if first == nil || dials.Load() != 1 {
		t.Fatal("建连次数", dials.Load())
	}
	if n := testing.AllocsPerRun(1000, func() {
		if c, err := cache.Get(ctx, remoteNode); c != first || err != nil {
			t.Fatal(err)
		}
		if n, ok := cache.Load(remoteNode, method); n != 0 || !ok {
			t.Fatal(n, ok)
		}
	}); n != 0 {
		t.Fatalf("缓存命中和负载查询分配 %v 次", n)
	}
	done := make(chan error, 1)
	go func() {
		_, err := health.NewHealthClient(first.Conn()).Check(ctx, &health.HealthCheckRequest{})
		done <- err
	}()
	receive(t, ctx, entered)
	if n, ok := cache.Load(remoteNode, method); n != 1 || ok {
		t.Fatal("未识别已占满的并发额度", n, ok)
	}
	close(release)
	if err := receive(t, ctx, done); err != nil {
		t.Fatal(err)
	}
	cache.prune()
	if first.closed.Load() {
		t.Fatal("不应清理有效连接")
	}
	if err := cache.Remove(remoteNode); err != nil || !first.closed.Load() {
		t.Fatal("手动移除失败", err)
	}
	second, err := cache.Get(ctx, remoteNode)
	if err != nil || second == first || dials.Load() != 2 {
		t.Fatal("没有重新建连", err)
	}
	if err = a.Stop(ctx); err != nil || !second.closed.Load() {
		t.Fatal("停服没有关闭连接", err)
	}
	if _, ok := cache.Load(remoteNode, method); ok {
		t.Fatal("缓存关闭后仍报告可用")
	}
	if _, err = cache.Get(ctx, remoteNode); !errors.Is(err, ErrClosed) || !CanReroute(err) {
		t.Fatal(err)
	}
	if err = cache.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestClientCacheReplacement(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cache, m, _ := setupCache(t, Policy{}, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { <-ctx.Done(); return nil, ctx.Err() }))
	old := remoteNode
	client, err := cache.Get(ctx, old)
	if err != nil {
		t.Fatal(err)
	}
	for _, change := range []func(*registry.Target){
		func(t *registry.Target) { t.Generation++ },
		func(t *registry.Target) { t.InstanceID = "another" },
		func(t *registry.Target) { t.Endpoint = "remote:9200" },
	} {
		next := old
		change(&next)
		publishTarget(t, m, next)
		waitCacheTarget(t, ctx, cache, next)
		if _, err := cache.Get(ctx, old); !CanReroute(err) {
			t.Fatal("使用了过期身份", err)
		}
		current, err := cache.Get(ctx, next)
		if err != nil || current == client {
			t.Fatal("沿用了旧客户端", err)
		}
		cache.prune()
		if !client.closed.Load() || current.closed.Load() {
			t.Fatal("回收了错误的代次")
		}
		client, old = current, next
	}
	m.HDel("{mote}:registry:nodes", "2")
	m.Publish("{mote}:registry:changes", "2")
	waitCacheTarget(t, ctx, cache, registry.Target{})
	cache.prune()
	if !client.closed.Load() {
		t.Fatal("节点下线未关闭连接")
	}
}

func TestClientCachePendingDial(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	started := make(chan struct{}, 4)
	cache, _, _ := setupCache(t, Policy{Timeout: time.Minute}, grpc.WithBlock(), grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
		started <- struct{}{}
		<-ctx.Done()
		return nil, ctx.Err()
	}))
	get := func(parent context.Context) <-chan error {
		done := make(chan error, 1)
		go func() { _, err := cache.Get(parent, remoteNode); done <- err }()
		return done
	}
	first, stop := context.WithCancel(ctx)
	cancelled := get(first)
	receive(t, ctx, started)
	stop()
	if err := receive(t, ctx, cancelled); !errors.Is(err, context.Canceled) || CanReroute(err) {
		t.Fatal(err)
	}
	if _, err := cache.Get(first, remoteNode); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	cache.mu.Lock()
	pending := cache.pending[remoteNode]
	cache.mu.Unlock()
	if pending == nil {
		t.Fatal("调用者取消影响了共享拨号")
	}
	if err := cache.Remove(remoteNode); err != nil || !errors.Is(pending.err, ErrClosed) {
		t.Fatal(err, pending.err)
	}
	waiter := get(ctx)
	receive(t, ctx, started)
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := cache.Close(); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	if err := receive(t, ctx, waiter); !errors.Is(err, ErrClosed) {
		t.Fatal(err)
	}
}

func TestClientCacheDialFailure(t *testing.T) {
	ctx := context.Background()
	cache, _, _ := setupCache(t, Policy{})
	s, err := cache.reg.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	local, _ := s.Lookup(s.LocalID())
	if _, err = cache.Get(ctx, local); !errors.Is(err, ErrClosed) || cache.pending != nil {
		t.Fatal("禁止向本机建连", err)
	}
	for range 2 {
		if c, err := cache.Get(ctx, remoteNode); c != nil || err == nil || StageOf(err) != NotExecuted || CanReroute(err) {
			t.Fatal("缺少凭证不应成功", err)
		}
		if _, ok := cache.clients.Load(remoteNode); ok {
			t.Fatal("失败结果不应缓存")
		}
	}
}

func TestClientCacheDirectoryUnavailable(t *testing.T) {
	// 未就绪的注册中心返回 ErrClosed，不能把这个错误当成空快照。
	cache := NewClientCache(new(registry.Registry), Policy{})
	defer cache.Close()
	existing := new(Client)
	cache.clients.Store(remoteNode, existing)
	cache.prune()
	if existing.closed.Load() {
		t.Fatal("目录不可用时清掉了有效连接")
	}
	if c, err := cache.Get(context.Background(), remoteNode); c != nil || !errors.Is(err, registry.ErrClosed) || CanReroute(err) {
		t.Fatal("绕开了目录校验", err)
	}
}

func TestClientCacheLateDial(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	ln := bufconn.Listen(1 << 20)
	srv := grpc.NewServer()
	go srv.Serve(ln)
	defer srv.Stop()
	// 控制首次拨号完成的时刻，先让目标节点从目录中消失。
	started := make(chan struct{}, 1)
	release := make(chan struct{})
	cache, m, _ := setupCache(t, Policy{Timeout: 10 * time.Second}, grpc.WithBlock(), grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
		started <- struct{}{}
		select {
		case <-release:
			return ln.DialContext(ctx)
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}))
	done := make(chan error, 1)
	go func() { _, err := cache.Get(ctx, remoteNode); done <- err }()
	receive(t, ctx, started)
	m.HDel("{mote}:registry:nodes", "2")
	m.Publish("{mote}:registry:changes", "2")
	waitCacheTarget(t, ctx, cache, registry.Target{})
	close(release)
	if err := receive(t, ctx, done); !CanReroute(err) {
		t.Fatal("发布了已下线节点的迟到结果", err)
	}
	if _, ok := cache.clients.Load(remoteNode); ok {
		t.Fatal("失效客户端未回收")
	}
}

func waitCacheTarget(t *testing.T, ctx context.Context, cache *ClientCache, want registry.Target) {
	t.Helper()
	for {
		s, err := cache.reg.Snapshot()
		if err != nil {
			t.Fatal(err)
		}
		if got, _ := s.Lookup(remoteNode.MachineID); got == want {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(10 * time.Millisecond):
		}
	}
}
