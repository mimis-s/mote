package rpc

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/mimis-s/mote/framework/app"
	"github.com/mimis-s/mote/framework/config"
	"github.com/mimis-s/mote/framework/di"
	"github.com/mimis-s/mote/framework/transport/rpc/wire"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
)

type captureConfig struct {
	live *config.Live[Config] // 从节点构造器获取的实际订阅。
}

func (p *captureConfig) Constructor(live *config.Live[Config]) (*captureConfig, error) {
	p.live = live
	return p, nil
}

// 通过真实 Builder 注入配置，关闭自动轮询，让每次重载的时刻可控。
func setupLive(t *testing.T, body string) (*config.Live[Config], func(string) error) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "node.yaml")
	write := func(body string) error { return os.WriteFile(path, []byte(body), 0600) }
	b := app.NewBuilder()
	probe := new(captureConfig)
	b.Add(di.SingleProvide(probe))
	RegisterFromConfig(b)
	var file *config.Config
	if body != "" {
		if err := write(body); err != nil {
			t.Fatal(err)
		}
		var err error
		file, err = config.Load(path)
		if err != nil {
			t.Fatal(err)
		}
		if err = file.SetReloadInterval(0); err != nil {
			t.Fatal(err)
		}
		b.Add(di.Supply(file))
	}
	a, err := b.Build()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := a.Stop(context.Background()); err != nil {
			t.Error(err)
		}
	})
	return probe.live, func(body string) error {
		if err := write(body); err != nil {
			return err
		}
		return file.Reload()
	}
}

func TestRPCDefaultsAndValidation(t *testing.T) {
	for _, body := range []string{"", "node: {}", "rpc: {}"} {
		live, _ := setupLive(t, body)
		if !reflect.DeepEqual(*live.Get(), DefaultConfig()) || live.Get().Port != 9100 {
			t.Fatal(body, live.Get())
		}
	}
	live, reload := setupLive(t, "node: {}")
	if err := reload("rpc: {port: 9200, timeout: 600ms, push: {max_pending: 2}, batch: {max_bytes: 512}}"); err != nil {
		t.Fatal(err)
	}
	snapshot := live.Get()
	if snapshot.Timeout != 600*time.Millisecond || snapshot.Port != 9200 || snapshot.Push.MaxPending != 2 || snapshot.Push.QueueSize != 1024 || snapshot.Batch.MaxCount != 64 || snapshot.Batch.MaxBytes != 512 {
		t.Fatal(snapshot)
	}
	for _, bad := range []string{"port: 65536", "port: 0", "timeout: -1s", "connections: 0", "max_in_flight: 0", "breaker: {failure_rate: .nan}", "breaker: {max_cooldown: 2s}", "breaker: {window: 0s}", "push: {queue_size: -1}", "batch: {max_count: 65}", "batch: {typo: 1}", "bogus: 1"} {
		if err := reload("rpc: {" + bad + "}"); err == nil || live.Get() != snapshot {
			t.Fatalf("非法配置未拒绝或旧值被替换 %s", bad)
		}
	}
	if err := reload("rpc: {port: 9300}"); err != nil || live.Get().Timeout != 3*time.Second || live.Get().Push.MaxPending != 8 {
		t.Fatal(err, live.Get())
	}
	if err := reload("node: {}"); err != nil || !reflect.DeepEqual(*live.Get(), DefaultConfig()) {
		t.Fatal(err, live.Get())
	}
}

func TestLivePoolAndAdmission(t *testing.T) {
	live, reload := setupLive(t, "rpc: {max_in_flight: 2}")
	entered, release := make(chan struct{}), make(chan struct{})
	c, ctx := connected(t, &testServer{check: func(ctx context.Context, name string) error {
		switch name {
		case "hold":
			close(entered)
			select {
			case <-release:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		case "slow":
			<-ctx.Done()
			return ctx.Err()
		}
		return nil
	}}, Policy{Live: live})
	// 代理创建时只有一条连接，后续扩缩容不重新生成客户端。
	health := grpc_health_v1.NewHealthClient(c.Conn())
	call := func(service string) error {
		_, err := health.Check(ctx, &grpc_health_v1.HealthCheckRequest{Service: service})
		return err
	}
	if err := reload("rpc: {connections: 3, max_in_flight: 2}"); err != nil {
		t.Fatal(err)
	}
	c.wg.Wait()
	if len(c.conns) != 3 {
		t.Fatal("未扩容", len(c.conns))
	}
	if err := call(""); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- call("hold") }()
	receive(t, ctx, entered)
	if err := reload("rpc: {connections: 1, max_in_flight: 1}"); err != nil {
		t.Fatal(err)
	}
	c.mu.Lock()
	count, retiring := len(c.conns), len(c.retiring)
	c.mu.Unlock()
	if count != 1 || retiring != 1 {
		t.Fatal(count, retiring)
	}
	if err := call(""); !errors.Is(err, ErrBusy) {
		t.Fatal("缩容后仍允许超额请求", err)
	}
	if err := reload("rpc: {max_in_flight: 2, timeout: 150ms}"); err != nil {
		t.Fatal(err)
	}
	if err := call("slow"); status.Code(err) != codes.DeadlineExceeded {
		t.Fatal(err)
	}
	close(release)
	if err := receive(t, ctx, done); err != nil {
		t.Fatal("旧连接上的在途调用被中断", err)
	}
	if len(c.retiring) != 0 || c.inFlight.Load() != 0 {
		t.Fatal("旧额度未释放")
	}
	if err := call(""); err != nil {
		t.Fatal(err)
	}
}

func TestConcurrentPoolReload(t *testing.T) {
	live, reload := setupLive(t, "rpc: {}")
	c, ctx := connected(t, &testServer{deliver: func(context.Context, *wire.Update) error { return nil }}, Policy{Live: live})
	p, err := c.OpenPush(ctx, PushConfig{})
	if err != nil {
		t.Fatal(err)
	}
	client := grpc_health_v1.NewHealthClient(c.Conn())
	results := make(chan error, 4)
	for range cap(results) {
		go func() {
			for range 50 {
				if _, err := client.Check(ctx, &grpc_health_v1.HealthCheckRequest{}); err != nil {
					results <- err
					return
				}
			}
			results <- nil
		}()
	}
	for i := 0; i < 12; i++ {
		if err := reload(fmt.Sprintf("rpc: {connections: %d, batch: {max_count: %d}}", 1+(i+1)%2, i+1)); err != nil {
			t.Fatal(err)
		}
		enqueueUpdate(t, p, int64(i))
	}
	for range cap(results) {
		if err := receive(t, ctx, results); err != nil {
			t.Fatal(err)
		}
	}
	if err = p.Drain(ctx); err != nil {
		t.Fatal(err)
	}
	if s := p.Stats(); s.Gaps != 0 || s.Acked != s.Batches || s.Items != 0 {
		t.Fatal(s)
	}
	if s := c.Stats(method); s.Completed != 200 || s.Faults != 0 || s.Active != 0 {
		t.Fatal(s)
	}
}

func TestLiveBreaker(t *testing.T) {
	live, reload := setupLive(t, "rpc: {}")
	c, ctx := connected(t, &testServer{check: func(context.Context, string) error { return status.Error(codes.Unavailable, "down") }}, Policy{Live: live})
	client := grpc_health_v1.NewHealthClient(c.Conn())
	fail := func() {
		if _, err := client.Check(ctx, &grpc_health_v1.HealthCheckRequest{}); status.Code(err) != codes.Unavailable {
			t.Fatal(err)
		}
	}
	fail()
	if err := reload("rpc: {breaker: {window: 2s, min_requests: 2, failure_rate: 1, cooldown: 1s, max_cooldown: 1500ms, recovery_successes: 1}}"); err != nil {
		t.Fatal(err)
	}
	fail()
	if c.Stats(method).State != Closed {
		t.Fatal("窗口跨度变化后仍统计旧桶")
	}
	fail()
	if c.Stats(method).State != Open {
		t.Fatal("新熔断阈值未生效")
	}
	raw, _ := c.breakers.Load(method)
	b := raw.(*breaker)
	if b.cooldown != time.Second {
		t.Fatal(b.cooldown)
	}
	now := b.retryAt
	epoch, _ := b.acquire(now)
	b.record(epoch, now, fault, nil, false)
	if b.cooldown != 1500*time.Millisecond {
		t.Fatal(b.cooldown)
	}
	now = b.retryAt
	epoch, _ = b.acquire(now)
	b.record(epoch, now, healthy, nil, false)
	if c.Stats(method).State != Closed {
		t.Fatal("恢复阈值未生效")
	}
}

func TestLivePushBacklog(t *testing.T) {
	live, reload := setupLive(t, "rpc: {push: {max_pending: 1}}")
	gate := newGatewayGate()
	c, ctx := connected(t, &testServer{push: gate.serve}, Policy{Live: live})
	gaps := make(chan int64, 5)
	p, err := c.OpenPush(ctx, PushConfig{OnGap: func(b *wire.Binding) { gaps <- b.SessionId }})
	if err != nil {
		t.Fatal(err)
	}
	enqueueUpdate(t, p, 1)
	first := receive(t, ctx, gate.batches)
	for id := int64(2); id <= 4; id++ {
		enqueueUpdate(t, p, id)
	}
	// 缩小队列，同时放开确认窗口。旧批次未确认时应主动唤醒发送器。
	if err = reload("rpc: {push: {queue_size: 1, queue_bytes: 128, max_pending: 2, ack_timeout: 5s}, batch: {max_count: 1, max_delay: 5ms}}"); err != nil {
		t.Fatal(err)
	}
	if err = p.Enqueue(update(5), time.Time{}); !errors.Is(err, ErrBusy) || receive(t, ctx, gaps) != 5 {
		t.Fatal(err)
	}
	gate.ack <- 0
	for seq := first.Sequence + 1; seq <= 4; seq++ {
		b := receive(t, ctx, gate.batches)
		if b.Sequence != seq || len(b.Updates) != 1 || b.Updates[0].Binding.SessionId != int64(seq) {
			t.Fatal(b)
		}
		gate.ack <- seq
	}
	if err = p.Drain(ctx); err != nil {
		t.Fatal(err)
	}
	if s := p.Stats(); s.Items != 0 || s.Acked != 4 || s.Rejected != 1 || s.Gaps != 1 {
		t.Fatal(s)
	}
	if err = reload("rpc: {push: {queue_bytes: 1}}"); err != nil {
		t.Fatal(err)
	}
	p, err = c.OpenPush(ctx, PushConfig{QueueBytes: 1024})
	if err != nil {
		t.Fatal(err)
	}
	enqueueUpdate(t, p, 6)
	gate.ack <- receive(t, ctx, gate.batches).Sequence
	if err = p.Drain(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestLiveListener(t *testing.T) {
	freePort := func() int {
		ln, err := listenPort(0)
		if err != nil {
			t.Fatal(err)
		}
		defer ln.Close()
		return ln.Addr().(*net.TCPAddr).Port
	}
	body := func(port int) string { return fmt.Sprintf("rpc: {port: %d}", port) }
	initial := freePort()
	live, reload := setupLive(t, body(initial))
	ln, err := Listen(live)
	if err != nil {
		t.Fatal(err)
	}
	if duplicate, err := Listen(live); err == nil {
		duplicate.Close()
		t.Fatal("重复监听应返回错误")
	}
	srv := grpc.NewServer()
	grpc_health_v1.RegisterHealthServer(srv, &testServer{})
	defer srv.Stop()
	go func() { _ = srv.Serve(ln) }()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	dial := func(port int) grpc_health_v1.HealthClient {
		cc, err := grpc.DialContext(ctx, fmt.Sprintf("127.0.0.1:%d", port), grpc.WithBlock(), grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = cc.Close() })
		return grpc_health_v1.NewHealthClient(cc)
	}
	check := func(client grpc_health_v1.HealthClient) {
		if _, err := client.Check(ctx, &grpc_health_v1.HealthCheckRequest{}); err != nil {
			t.Fatal(err)
		}
	}
	old := dial(initial)
	check(old)
	if err := reload(fmt.Sprintf("rpc: {port: %d, timeout: 1s}", initial)); err != nil {
		t.Fatal(err)
	}
	check(old)
	occupied, err := listenPort(0)
	if err != nil {
		t.Fatal(err)
	}
	defer occupied.Close()
	if err = reload(body(occupied.Addr().(*net.TCPAddr).Port)); err != nil || ln.Addr().(*net.TCPAddr).Port != initial {
		t.Fatal(err, ln.Addr())
	}
	check(dial(initial))
	next := freePort()
	if err = reload(body(next)); err != nil || ln.Addr().(*net.TCPAddr).Port != next {
		t.Fatal(err, ln.Addr())
	}
	check(dial(next))
	check(old)
	srv.Stop()
	if _, err = ln.Accept(); !errors.Is(err, net.ErrClosed) {
		t.Fatal(err)
	}
	if err = ln.Close(); !errors.Is(err, net.ErrClosed) {
		t.Fatal(err)
	}
	_ = live.Close()
	if _, err = Listen(live); !errors.Is(err, ErrClosed) {
		t.Fatal(err)
	}
}
