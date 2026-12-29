// Package integration 使用同一份服务声明验证两种部署模式。
package integration

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	pb "github.com/mimis-s/mote/cmd/protoc-gen-mote/testdata/bagpb"
	"github.com/mimis-s/mote/framework/actor"
	"github.com/mimis-s/mote/framework/app"
	"github.com/mimis-s/mote/framework/config"
	"github.com/mimis-s/mote/framework/di"
	"github.com/mimis-s/mote/framework/event"
	"github.com/mimis-s/mote/framework/registry"
	"github.com/mimis-s/mote/framework/router"
	"github.com/mimis-s/mote/framework/transport/mq"
	"github.com/mimis-s/mote/framework/transport/rpc"
	"github.com/mimis-s/mote/framework/transport/rpc/wire"
	"github.com/mimis-s/mote/internal/testkit"
	"github.com/mimis-s/mote/plugins/management"
	"github.com/mimis-s/mote/plugins/prommetrics"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func resolve[T any](t *testing.T, scope *di.Container) T {
	t.Helper()
	v, err := di.Resolve[T](scope)
	must(t, err)
	return v
}

type consumed struct {
	event.GlobalEvent       // 从 Player 发给公共服务。
	event.Reliable          // 通过 JetStream 交付。
	Remaining         int64 // 处理后的余额。
	PID               int   // 验证实际执行进程。
	eventID           int64 // 接收端从上下文读取，不随业务载荷传输。
}

type bag struct {
	left         int64  // 两次调用复用同一份实例状态。
	afterPublish func() // 测试在事件发布成功、RPC 回包前注入故障。
}

func (b *bag) ConsumeItem(c actor.Context, in *pb.ConsumeRequest) (*pb.ConsumeResponse, error) {
	if c.Caller().Kind != "Session" || c.Self().ID != 7 || c.RequestID() <= 0 {
		return nil, errors.New("调用链丢失")
	}
	b.left -= in.Count
	err := mq.PublishGlobal(c, consumed{Remaining: b.left, PID: os.Getpid()})
	if err == nil && b.afterPublish != nil {
		b.afterPublish()
	}
	return &pb.ConsumeResponse{Remaining: b.left}, err
}

type audit struct {
	out       chan consumed // 将事件返回测试进程。
	beforeAck func()        // 测试在消费者返回成功前注入故障。
}

func (a *audit) record(c actor.Context, e consumed) error {
	e.eventID = event.ID(c)
	if e.eventID <= 0 {
		return errors.New("缺少事件编号")
	}
	if a.beforeAck != nil {
		a.beforeAck()
	}
	select {
	case a.out <- e:
		return nil
	case <-c.Done():
		return c.Err()
	}
}

type service struct {
	name  string           // 部署服务名。
	def   actor.Definition // 所有进程共享同一套声明。
	scope *di.Container    // 只有本机启动的服务才有作用域。
}

func (s *service) Name() string { return s.name }
func (s *service) Register(scope *di.Container) error {
	s.scope = scope
	return scope.Add(di.ScopeProvide(actor.LimitSection("limits")))
}
func (s *service) Declare() (app.Declaration, error) {
	return actor.Declare(router.Balanced, s.def)
}

type nodeOptions struct {
	playerOnly   bool   // 集群子进程只启用 Player。
	afterPublish func() // Player 已执行，尚未返回 RPC。
	beforeAck    func() // Audit 已收到事件，尚未确认。
}

func node(t *testing.T, mode app.Mode, url, addr string, opts nodeOptions) (*app.Application, *di.Container, <-chan consumed) {
	t.Helper()
	out := make(chan consumed, 4)
	gate := &service{name: "gateway", def: actor.Definition{Role: actor.Gateway, Members: []actor.Member{
		actor.Factory("Session", func(context.Context, int64, *struct{}) (*struct{}, error) { return &struct{}{}, nil }),
	}}}
	player := &service{name: "player", def: actor.Definition{Role: actor.Player, Members: []actor.Member{
		pb.BagFactory(func(context.Context, int64, *struct{}) (*bag, error) {
			return &bag{left: 10, afterPublish: opts.afterPublish}, nil
		}),
	}}}
	log := &service{name: "audit", def: actor.Definition{Role: actor.Public, Members: []actor.Member{
		actor.Factory("Audit", func(context.Context, int64, *struct{}) (*audit, error) {
			return &audit{out: out, beforeAck: opts.beforeAck}, nil
		}, actor.On((*audit).record)),
	}}}
	b := app.NewBuilder().WithMode(mode).AddService(gate, player, log).Add(di.Single[*actor.Runtime]())
	endpoint := "127.0.0.1:0"
	// 仅回环测试使用明文连接和固定对端角色。
	grpcOpts := actor.GRPCOptions{
		Role: func(context.Context) actor.Role { return actor.Gateway },
		Authorize: func(_ context.Context, method string, call *wire.Call) error {
			if method != pb.BagActor_ConsumeItem_FullMethodName || call.TargetId != 7 {
				return actor.ErrForbidden
			}
			return nil
		},
		Listen: func(*config.Live[rpc.Config]) (net.Listener, error) {
			return nil, errors.New("此节点不应监听 gRPC")
		},
	}
	if opts.playerOnly {
		b.WithServices("player")
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		must(t, err)
		t.Cleanup(func() { _ = ln.Close() })
		endpoint = ln.Addr().String()
		grpcOpts.Listen = func(*config.Live[rpc.Config]) (net.Listener, error) { return ln, nil }
	} else if mode == app.Cluster {
		b.WithServices("gateway", "audit")
	}
	// 测试缩短节点租期和可靠事件确认窗口，故障恢复仍由真实的续租和重投机制触发。
	registry.Register(b, registry.Config{Endpoint: endpoint, Redis: registry.RedisConfig{Addrs: []string{addr}},
		LeaseTTL: 3 * time.Second, RenewInterval: 500 * time.Millisecond})
	router.Register(b)
	rpc.RegisterClientCache(b, rpc.Policy{}, grpc.WithTransportCredentials(insecure.NewCredentials()))
	actor.RegisterGRPC(b, grpcOpts)
	mq.Register(b, mq.Config{URL: url, Replicas: 1, Workers: 1, Timeout: time.Second})
	management.Register(b, management.Config{Listen: "127.0.0.1:0"})
	prommetrics.Register(b, prommetrics.Config{})
	a, err := b.Build()
	must(t, err)
	return a, gate.scope, out
}

// UID 在进程内独占，集群模式通过当前测试程序的子进程运行 Player。
func TestPlayerProcess(t *testing.T) {
	addr := os.Getenv("MOTE_TEST_CHILD_REDIS")
	if addr == "" {
		t.Skip("仅由集群用例启动")
	}
	a, _, _ := node(t, app.Cluster, os.Getenv("MOTE_TEST_CHILD_NATS"), addr, nodeOptions{playerOnly: true})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _, _ = io.Copy(io.Discard, os.Stdin); cancel() }()
	must(t, a.RunWithSignals(ctx))
}

func startPlayer(t *testing.T, ctx context.Context, url, addr string) (int, func()) {
	t.Helper()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestPlayerProcess$")
	cmd.Env = append(os.Environ(), "MOTE_TEST_CHILD_REDIS="+addr, "MOTE_TEST_CHILD_NATS="+url)
	cmd.Stdout, cmd.Stderr = os.Stderr, os.Stderr
	in, err := cmd.StdinPipe()
	must(t, err)
	stop := prepareStop(t, cmd, in)
	must(t, cmd.Start())
	done := make(chan error, 1)
	go func() { done <- cmd.Wait(); close(done) }()
	t.Cleanup(func() { _ = in.Close(); <-done })
	return cmd.Process.Pid, func() {
		stop()
		must(t, <-done)
	}
}

func waitPlayer(t *testing.T, ctx context.Context, reg *registry.Registry, want int) []registry.Node {
	t.Helper()
	for {
		nodes, err := reg.Discover(ctx, "player")
		must(t, err)
		if len(nodes) == want {
			return nodes
		}
		select {
		case <-ctx.Done():
			t.Fatalf("玩家节点数量 %d，预期 %d", len(nodes), want)
		case <-time.After(20 * time.Millisecond):
		}
	}
}

func consumeItem(ctx context.Context, rt *actor.Runtime) (int64, error) {
	ref := actor.Ref{Kind: "Session", ID: 7}
	var remaining int64
	err := rt.Run(ctx, actor.Request{Self: ref, Origin: ref}, func(_ any, c actor.Context) error {
		res, err := pb.NewBagRef(7).ConsumeItem(c, &pb.ConsumeRequest{Count: 2})
		if err == nil {
			remaining = res.Remaining
		}
		return err
	})
	return remaining, err
}

func expectConsumed(t *testing.T, ctx context.Context, out <-chan consumed, pid int, remaining int64) int64 {
	t.Helper()
	select {
	case got := <-out:
		if got.PID != pid || got.Remaining != remaining {
			t.Fatalf("事件落点或余额错误 %+v，预期 PID=%d 余额=%d", got, pid, remaining)
		}
		return got.eventID
	case <-ctx.Done():
		t.Fatal("未收到背包事件", ctx.Err())
		return 0
	}
}

func TestDualMode(t *testing.T) {
	for _, mode := range []app.Mode{app.Standalone, app.Cluster} {
		t.Run(string(mode), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			url, addr := testkit.NATS(t), miniredis.RunT(t).Addr()
			a, scope, out := node(t, mode, url, addr, nodeOptions{})
			done := make(chan error, 1)
			go func() { done <- a.RunWithSignals(ctx); close(done) }()
			defer func() { cancel(); <-done }()
			select {
			case <-a.Ready():
			case err := <-done:
				t.Fatalf("启动失败 %v", err)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			server := resolve[*management.Server](t, scope)
			if resolve[*prommetrics.Server](t, scope).Addr() != server.Addr() {
				t.Fatal("管理入口未复用")
			}
			client := http.Client{Timeout: 3 * time.Second}
			resp, err := client.Get("http://" + server.Addr() + "/readyz")
			must(t, err)
			resp.Body.Close()
			if resp.StatusCode != 200 {
				t.Fatal(resp.Status)
			}
			reg := resolve[*registry.Registry](t, scope)
			pid := os.Getpid()
			var stop func()
			if mode == app.Cluster {
				pid, stop = startPlayer(t, ctx, url, addr)
			}
			waitPlayer(t, ctx, reg, 1)
			rt := resolve[*actor.Runtime](t, scope)
			for _, want := range []int64{8, 6} {
				got, err := consumeItem(ctx, rt)
				must(t, err)
				if got != want {
					t.Fatalf("背包余额 %d，预期 %d", got, want)
				}
				expectConsumed(t, ctx, out, pid, want)
			}
			if stop != nil {
				stop()
				waitPlayer(t, ctx, reg, 0)
			}
			cancel()
			must(t, <-done)
			if a.IsReady() {
				t.Fatal("进程停服后仍就绪")
			}
		})
	}
}
