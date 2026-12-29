package main

import (
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	pb "github.com/mimis-s/mote/cmd/protoc-gen-mote/testdata/bagpb"
	"github.com/mimis-s/mote/framework/actor"
	"github.com/mimis-s/mote/framework/app"
	"github.com/mimis-s/mote/framework/config"
	"github.com/mimis-s/mote/framework/di"
	"github.com/mimis-s/mote/framework/registry"
	"github.com/mimis-s/mote/framework/router"
	"github.com/mimis-s/mote/framework/transport/rpc"
	"github.com/mimis-s/mote/framework/transport/rpc/wire"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

type bag struct {
	remaining int64 // 只允许所属执行组修改的物品数量。
}

var _ pb.BagHandler = (*bag)(nil)

type itemGranted struct {
	actor.LocalEvent // 仅在同一执行组内通知背包。
}

func (b *bag) onGrant(actor.Context, itemGranted) error {
	b.remaining++
	return nil
}

func TestGeneratedEventFactory(t *testing.T) {
	member := pb.BagFactory(func(context.Context, int64, *struct{}) (*bag, error) {
		return &bag{}, nil
	}, actor.On((*bag).onGrant))
	node := di.NewNode()
	scope := node.Service("gateway")
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	check(node.Add(di.Single[*actor.Runtime]()))
	check(scope.Add(di.ScopeProvide(actor.LimitSection("limits"))))
	check(actor.Register(scope, actor.Definition{Role: actor.Gateway, Members: []actor.Member{
		actor.Factory("Session", func(context.Context, int64, *struct{}) (*struct{}, error) { return &struct{}{}, nil }),
		member,
	}}))
	a := app.New(node)
	ctx := context.Background()
	check(a.Start(ctx))
	defer func() { check(a.Stop(ctx)) }()
	r, err := di.Resolve[*actor.Runtime](node)
	check(err)
	check(r.Run(ctx, actor.Request{Self: session, Origin: session, RequestID: 123}, func(_ any, c actor.Context) error {
		if err := actor.Publish(c, itemGranted{}); err != nil {
			return err
		}
		res, err := pb.NewBagRef(session.ID).ConsumeItem(c, &pb.ConsumeRequest{})
		if err != nil || res.Remaining != 1 {
			return errors.New("生成工厂没有将事件投递到同组背包")
		}
		return nil
	}))
}

func (b *bag) ConsumeItem(c actor.Context, in *pb.ConsumeRequest) (*pb.ConsumeResponse, error) {
	if c.Self().Kind != pb.BagKind || c.RequestID() != 123 || c.Origin().Kind != "Session" || c.Caller() != c.Origin() {
		return nil, errors.New("调用身份不匹配")
	}
	if in.Count < 0 {
		return nil, actor.ErrForbidden
	}
	b.remaining -= in.Count
	return &pb.ConsumeResponse{Remaining: b.remaining}, nil
}

var session = actor.Ref{Kind: "Session", ID: 9}

// 只返回预分配的只读响应，避免把业务响应分配计入生成引用的开销。
type staticBag struct {
	out pb.ConsumeResponse // 不可变响应。
}

func (b *staticBag) ConsumeItem(actor.Context, *pb.ConsumeRequest) (*pb.ConsumeResponse, error) {
	return &b.out, nil
}

func TestGeneratedSameGroup(t *testing.T) {
	ref := pb.NewBagRef(7)
	if reflect.TypeOf(ref).Size() != 8 || ref.Ref() != (actor.Ref{Kind: "example.v1.BagActor", ID: 7}) {
		t.Fatal(ref)
	}
	req := actor.Request{Self: actor.Ref{Kind: "Player", ID: 7}, Origin: session, RequestID: 123, Members: map[actor.Ref]any{ref.Ref(): new(staticBag)}}
	err := actor.Run(context.Background(), req, func(c actor.Context) error {
		in := &pb.ConsumeRequest{Count: 1}
		if n := testing.AllocsPerRun(1000, func() {
			if _, err := ref.ConsumeItem(c, in); err != nil {
				t.Fatal(err)
			}
		}); n != 0 {
			t.Fatalf("生成引用分配 %v 次", n)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

type gameService struct {
	name  string        // 与 YAML 路由中的逻辑服务名对应。
	scope *di.Container // 仅供测试获取当前节点组件。
}

func (s *gameService) Name() string { return s.name }
func (s *gameService) Register(scope *di.Container) error {
	s.scope = scope
	return scope.Add(di.ScopeProvide(actor.LimitSection("game_limits")))
}

func (s *gameService) Declare() (app.Declaration, error) {
	if s.name == "gateway" {
		return actor.Declare(router.Balanced, actor.Definition{Role: actor.Gateway, Members: []actor.Member{
			actor.Factory("Session", func(context.Context, int64, *struct{}) (*struct{}, error) { return &struct{}{}, nil }),
		}})
	}
	return actor.Declare(router.Balanced,
		actor.Definition{Role: actor.Player, Members: []actor.Member{
			pb.BagFactory(func(context.Context, int64, *struct{}) (*bag, error) {
				return &bag{remaining: 10}, nil
			}),
		}})
}

func TestGeneratedRoute(t *testing.T) {
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	m := miniredis.RunT(t)
	m.HSet("{mote}:registry:nodes", "2", `{"machine_id":2,"generation":1,"instance_id":"other","endpoint":"bufnet","services":["player"]}`)
	_, err := m.ZAdd("{mote}:registry:expires", float64(time.Now().Add(time.Hour).UnixMilli()), "2")
	check(err)
	ln := bufconn.Listen(1 << 20)
	defer ln.Close()
	gateway, player := &gameService{name: "gateway"}, &gameService{name: "player"}
	path := filepath.Join(t.TempDir(), "node.yaml")
	write := func(policy string) {
		check(os.WriteFile(path, []byte("actor:\n  routes:\n    gateway:\n      player: "+policy+"\n"), 0600))
	}
	write("affinity")
	cfg, err := config.Load(path)
	check(err)
	check(cfg.SetReloadInterval(0))
	var localReady, remoteReady atomic.Bool
	remoteReady.Store(true)
	load := router.LoadFunc(func(route router.Route, method string) (int64, bool) {
		if method != pb.BagActor_ConsumeItem_FullMethodName {
			return 0, false
		}
		if route.Local {
			return 0, localReady.Load()
		}
		return 0, remoteReady.Load()
	})
	var owner registry.Target
	resolve := actor.OwnerResolver(func(_ context.Context, ref actor.Ref) (registry.Target, error) {
		if ref != pb.NewBagRef(7).Ref() {
			return registry.Target{}, actor.ErrNotFound
		}
		return owner, nil
	})
	b := app.NewBuilder().WithMode(app.Cluster).WithServices("gateway", "player").AddService(gateway, player).
		Add(di.Single[*actor.Runtime](), di.Supply(cfg), di.Supply(load), di.Supply(resolve))
	registry.Register(b, registry.Config{Endpoint: "local:9000", Redis: registry.RedisConfig{Addrs: []string{m.Addr()}}})
	rpc.RegisterClientCache(b, rpc.Policy{}, grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return ln.DialContext(ctx) }))
	router.Register(b)
	a, err := b.Build()
	check(err)
	defer func() { check(a.Stop(context.Background())) }()
	check(a.Start(ctx))
	r, err := di.Resolve[*actor.Runtime](gateway.scope)
	check(err)
	reg, err := di.Resolve[*registry.Registry](gateway.scope)
	check(err)
	view, err := reg.Snapshot()
	check(err)
	other, _ := view.Lookup(2)
	owner = other
	var received atomic.Int64
	target := rpc.Target{InstanceID: other.InstanceID, Generation: other.Generation, Endpoint: other.Endpoint}
	server := grpc.NewServer(rpc.ServerOptions(target, func(_ context.Context, method string, call *wire.Call) error {
		received.Add(1)
		if method != pb.BagActor_ConsumeItem_FullMethodName || call.TargetId != 7 || len(call.Stack) != 1 {
			return actor.ErrForbidden
		}
		return nil
	})...)
	// 回环连接只模拟已认证的 Gateway，实际部署从服务端认证信息中解析角色。
	pb.RegisterBagActorServer(server, pb.NewBagActorServer(r, func(context.Context) actor.Role { return actor.Gateway }))
	go server.Serve(ln)
	defer server.Stop()
	// 每次建立新的根调用，验证偏好跨请求保留。两端使用同一个测试运行时。
	invoke := func(source actor.Ref, id, count int64) error {
		return r.Run(ctx, actor.Request{Self: source, Origin: source, RequestID: 123}, func(_ any, c actor.Context) error {
			out, err := pb.NewBagRef(id).ConsumeItem(c, &pb.ConsumeRequest{Count: count})
			if err == nil && out == nil {
				return errors.New("未返回业务响应")
			}
			return err
		})
	}
	call := func(count int64) error { return invoke(session, 7, count) }
	wantRemote := func(n int64) {
		t.Helper()
		if got := received.Load(); got != n {
			t.Fatalf("远端调用次数 %d，期望 %d", got, n)
		}
	}
	check(call(1))
	localReady.Store(true)
	check(call(1)) // 本地重新可用，仍优先上次的远端。
	wantRemote(2)
	check(invoke(actor.Ref{Kind: "Session", ID: 10}, 7, 1)) // 另一会话没有首选节点。
	if err := invoke(session, 8, -1); err != actor.ErrForbidden {
		t.Fatalf("其他玩家错误复用了首选节点 %v", err)
	}
	wantRemote(2)
	if err := call(-1); !errors.Is(err, actor.ErrForbidden) || status.Code(err) != codes.PermissionDenied || rpc.StageOf(err) != rpc.Completed {
		t.Fatal("业务错误未正确传递", err)
	}
	wantRemote(3)
	remoteReady.Store(false)
	check(call(1)) // 改为本机，随后远端恢复也不改变记录。
	remoteReady.Store(true)
	check(call(1))
	wantRemote(3)
	localReady.Store(false)
	check(call(1))
	localReady.Store(true)
	wantRemote(4)
	write("invalid")
	if err := cfg.Reload(); err == nil {
		t.Fatal("接受了未知路由策略")
	}
	check(call(1))
	wantRemote(5)
	check(r.Destroy(ctx, session))
	check(call(1)) // 同 ID 重建会话，旧节点不应延续。
	wantRemote(5)
	localReady.Store(false)
	check(call(1))
	localReady.Store(true)
	wantRemote(6)
	write("balanced")
	check(cfg.Reload())
	check(call(1)) // 从 Affinity 热切换为 Balanced，负载相同优先本机。
	wantRemote(6)
	write("direct")
	check(cfg.Reload())
	check(call(1))
	wantRemote(7)
	remoteReady.Store(false)
	if err := call(1); !errors.Is(err, router.ErrUnavailable) {
		t.Fatalf("固定归属不可用时意外改选 %v", err)
	}
	wantRemote(7)
}

func TestGeneratedServerRequiresRole(t *testing.T) {
	for _, role := range []func(context.Context) actor.Role{nil, func(context.Context) actor.Role { return 0 }} {
		_, err := pb.NewBagActorServer(nil, role).ConsumeItem(context.Background(), &pb.ConsumeRequest{})
		if status.Code(err) != codes.PermissionDenied {
			t.Fatal(err)
		}
	}
}
