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
}

type bag struct {
	left int64 // 两次调用复用同一份实例状态。
}

func (b *bag) ConsumeItem(c actor.Context, in *pb.ConsumeRequest) (*pb.ConsumeResponse, error) {
	if c.Caller().Kind != "Session" || c.Self().ID != 7 || c.RequestID() <= 0 {
		return nil, errors.New("调用链丢失")
	}
	b.left -= in.Count
	err := mq.PublishGlobal(c, consumed{Remaining: b.left, PID: os.Getpid()})
	return &pb.ConsumeResponse{Remaining: b.left}, err
}

type audit struct {
	out chan consumed // 将事件返回测试进程。
}

func (a *audit) record(c actor.Context, e consumed) error {
	if event.ID(c) <= 0 {
		return errors.New("缺少事件编号")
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

func node(t *testing.T, mode app.Mode, url, addr string, playerOnly bool) (*app.Application, *di.Container, <-chan consumed) {
	t.Helper()
	out := make(chan consumed, 4)
	gate := &service{name: "gateway", def: actor.Definition{Role: actor.Gateway, Members: []actor.Member{
		actor.Factory("Session", func(context.Context, int64, *struct{}) (*struct{}, error) { return &struct{}{}, nil }),
	}}}
	player := &service{name: "player", def: actor.Definition{Role: actor.Player, Members: []actor.Member{
		pb.BagFactory(func(context.Context, int64, *struct{}) (*bag, error) { return &bag{left: 10}, nil }),
	}}}
	log := &service{name: "audit", def: actor.Definition{Role: actor.Public, Members: []actor.Member{
		actor.Factory("Audit", func(context.Context, int64, *struct{}) (*audit, error) { return &audit{out: out}, nil }, actor.On((*audit).record)),
	}}}
	b := app.NewBuilder().WithMode(mode).AddService(gate, player, log).Add(di.Single[*actor.Runtime]())
	endpoint := "127.0.0.1:0"
	// 仅回环测试使用明文连接和固定对端角色。
	opts := actor.GRPCOptions{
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
	if playerOnly {
		b.WithServices("player")
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		must(t, err)
		t.Cleanup(func() { _ = ln.Close() })
		endpoint = ln.Addr().String()
		opts.Listen = func(*config.Live[rpc.Config]) (net.Listener, error) { return ln, nil }
	} else if mode == app.Cluster {
		b.WithServices("gateway", "audit")
	}
	registry.Register(b, registry.Config{Endpoint: endpoint, Redis: registry.RedisConfig{Addrs: []string{addr}}})
	router.Register(b)
	rpc.RegisterClientCache(b, rpc.Policy{}, grpc.WithTransportCredentials(insecure.NewCredentials()))
	actor.RegisterGRPC(b, opts)
	mq.Register(b, mq.Config{URL: url, Replicas: 1, Workers: 1})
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
	a, _, _ := node(t, app.Cluster, os.Getenv("MOTE_TEST_CHILD_NATS"), addr, true)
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

func waitPlayer(t *testing.T, ctx context.Context, reg *registry.Registry, want int) {
	t.Helper()
	for {
		nodes, err := reg.Discover(ctx, "player")
		must(t, err)
		if len(nodes) == want {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("玩家节点数量 %d，预期 %d", len(nodes), want)
		case <-time.After(20 * time.Millisecond):
		}
	}
}

func TestDualMode(t *testing.T) {
	for _, mode := range []app.Mode{app.Standalone, app.Cluster} {
		t.Run(string(mode), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			url, addr := testkit.NATS(t), miniredis.RunT(t).Addr()
			a, scope, out := node(t, mode, url, addr, false)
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
			ref := actor.Ref{Kind: "Session", ID: 7}
			for _, want := range []int64{8, 6} {
				must(t, rt.Run(ctx, actor.Request{Self: ref, Origin: ref}, func(_ any, c actor.Context) error {
					res, err := pb.NewBagRef(7).ConsumeItem(c, &pb.ConsumeRequest{Count: 2})
					if err != nil {
						return err
					}
					if res.Remaining != want {
						return errors.New("背包状态未保留")
					}
					return nil
				}))
				select {
				case got := <-out:
					if got.PID != pid || got.Remaining != want {
						t.Fatalf("事件落点或余额错误 %+v", got)
					}
				case <-ctx.Done():
					t.Fatal("未收到背包事件")
				}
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
