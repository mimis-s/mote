package actor

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/mimis-s/mote/framework/app"
	"github.com/mimis-s/mote/framework/di"
	"github.com/mimis-s/mote/framework/registry"
	"github.com/mimis-s/mote/framework/router"
	"github.com/mimis-s/mote/framework/transport/rpc"
	"github.com/mimis-s/mote/framework/transport/rpc/wire"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	health "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/test/bufconn"
)

func TestRuntimePlayerGroup(t *testing.T) {
	ctx := context.Background()
	r, a, l := setupRuntime(t, definition(Gateway, "Session"), definition(Player, "Player", "Bag"), poolDef("Activity", 2))
	gate, player, bag := Ref{"Session", 1}, Ref{"Player", 7}, Ref{"Bag", 7}
	var original *testActor
	var stale Context
	for range 2 {
		check(t, r.Run(ctx, task(gate), func(_ any, g Context) error {
			if r.Call(g, Ref{"Activity", 7}, ignore) != ErrForbidden {
				return errors.New("网关绕过玩家")
			}
			return r.Call(g, player, func(instance any, p Context) error {
				if original != nil && original != instance {
					return errors.New("重复激活")
				}
				original = instance.(*testActor)
				stale = p
				if p.Self() != player || p.Caller() != gate || p.Origin() != gate || p.RequestID() != 123 {
					return errors.New("身份丢失")
				}
				v, err := Call(p, bag, (*testActor).read, 1)
				if err != nil || v != 7 {
					return errors.New("同组成员未装配")
				}
				if r.Call(p, player, ignore) != ErrReentrant || r.Destroy(p, player) != ErrForbidden {
					return errors.New("允许执行中销毁或重入")
				}
				if r.Call(p, Ref{"Player", 8}, ignore) != ErrForbidden {
					return errors.New("允许跨玩家调用")
				}
				return r.Call(p, Ref{"Activity", 5}, ignore)
			})
		}))
	}
	if r.Call(stale, player, ignore) != ErrInactive || r.Run(ctx, task(player), ignore) != ErrForbidden {
		t.Fatal("绕过上下文")
	}
	check(t, r.Destroy(ctx, bag))
	if r.Destroy(ctx, player) != ErrNotFound || l.Stats().Active != 0 {
		t.Fatal(l.Stats())
	}
	check(t, a.StopService(ctx, "game"))
	if r.Run(ctx, task(gate), ignore) != ErrClosed || r.Create(ctx, player) != ErrClosed {
		t.Fatal("停服后仍能访问")
	}
}

func TestRuntimeInvalidRequests(t *testing.T) {
	ctx := context.Background()
	bad := definition(Public, "Bad")
	bad.Members[0] = Factory("Bad", func(context.Context, int64, *testDeps) (*testActor, error) { return nil, nil })
	r, a, _ := setupRuntime(t, definition(Gateway, "Session"), definition(Public, "A", "B"), bad)
	ref := Ref{"Session", 1}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if r.Create(nil, ref) != ErrInvalidRequest || r.Create(canceled, ref) != context.Canceled || r.Create(ctx, Ref{"Unknown", 1}) != ErrNotFound ||
		!errors.Is(r.Create(ctx, Ref{"Bad", 1}), ErrInvalidRequest) {
		t.Fatal("创建参数校验")
	}
	if r.Run(nil, task(ref), ignore) != ErrInvalidRequest || r.Run(ctx, Request{}, ignore) != ErrInvalidRequest || r.Run(ctx, task(Ref{"Unknown", 1}), ignore) != ErrNotFound {
		t.Fatal("根入口校验")
	}
	check(t, r.Run(ctx, task(ref), func(_ any, c Context) error {
		if r.Call(c, Ref{}, ignore) != ErrInvalidRequest || r.Run(c, task(ref), ignore) != ErrForbidden || r.Receive(c, Gateway, "A", ignore) != ErrForbidden {
			return ErrInvalidRequest
		}
		return nil
	}))
	if r.Receive(ctx, 0, "A", ignore) != ErrInvalidRequest {
		t.Fatal("非法来源")
	}
	if r.dispatch(message{ctx: canceled}, Player) != context.Canceled {
		t.Fatal("未检查取消")
	}
	req := task(Ref{"A", 1})
	req.stack = []Ref{{"B", 1}}
	if r.dispatch(message{ctx: ctx, req: req, invoke: ignore}, Public) != ErrReentrant {
		t.Fatal("远端祖先组")
	}
	req.stack = nil
	check(t, r.dispatch(message{ctx: ctx, req: req, invoke: func(_ any, c Context) error {
		if r.Call(c, Ref{"B", 1}, ignore) != ErrReentrant {
			return errors.New("跨组重入")
		}
		return nil
	}}, Public))
	check(t, Run(ctx, task(ref), func(c Context) error {
		if r.Call(c, Ref{"B", 1}, ignore) != ErrForbidden {
			return ErrInvalidRequest
		}
		return nil
	}))
	check(t, a.StopService(ctx, "game"))
	r.maintain(ctx, 0)
}

type runtimeService struct {
	scope *di.Container // 启动后供测试取得节点级运行时。
}

func (*runtimeService) Name() string { return "game" }
func (s *runtimeService) Register(scope *di.Container) error {
	s.scope = scope
	if err := scope.Add(di.ScopeProvide(LimitSection("game_limits"))); err != nil {
		return err
	}
	return Register(scope, definition(Gateway, "Session"), definition(Player, "Player"), poolDef("Activity", 2))
}

type testAdapter struct {
	health.UnimplementedHealthServer          // 借用标准 gRPC 方法验证端到端调用。
	r                                *Runtime // 目标进程运行时。
}

func (s testAdapter) Check(ctx context.Context, _ *health.HealthCheckRequest) (*health.HealthCheckResponse, error) {
	err := s.r.Receive(ctx, Player, "Activity", func(_ any, c Context) error {
		info := rpc.CallFrom(ctx)
		id, err := c.CallID()
		if err != nil || c.Self() != (Ref{"Activity", 1001}) || c.Caller() != (Ref{"Player", 7}) || c.Origin() != (Ref{"Session", 9}) ||
			c.RequestID() != 123 || id != info.CallId || id == 0 || len(info.Stack) != 2 || info.SessionEpoch != 15 || info.ExecutionEpoch != 21 ||
			s.r.Call(c, Ref{"Player", 7}, ignore) != ErrReentrant {
			return errors.New("跨节点身份或活跃栈丢失")
		}
		return nil
	})
	return &health.HealthCheckResponse{Status: health.HealthCheckResponse_SERVING}, err
}

func TestRuntimeRouteRPC(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	m := miniredis.RunT(t)
	m.HSet("{mote}:registry:nodes", "2", `{"machine_id":2,"generation":1,"instance_id":"other","endpoint":"bufnet","services":["game"]}`)
	_, err := m.ZAdd("{mote}:registry:expires", float64(time.Now().Add(time.Hour).UnixMilli()), "2")
	check(t, err)
	svc := new(runtimeService)
	b := app.NewBuilder().WithMode(app.Cluster).WithServices("game").AddService(svc).Add(di.Single[*Runtime]())
	registry.Register(b, registry.Config{Endpoint: "local:9000", Redis: registry.RedisConfig{Addrs: []string{m.Addr()}}})
	router.Register(b)
	a, err := b.Build()
	check(t, err)
	check(t, a.Start(ctx))
	defer func() { check(t, a.Stop(context.Background())) }()
	r, err := di.Resolve[*Runtime](svc.scope)
	check(t, err)
	reg, err := di.Resolve[*registry.Registry](svc.scope)
	check(t, err)
	view, err := reg.Snapshot()
	check(t, err)
	local, _ := view.Lookup(view.LocalID())
	other, _ := view.Lookup(2)
	target := rpc.Target{InstanceID: other.InstanceID, Generation: other.Generation, Endpoint: other.Endpoint}
	ln := bufconn.Listen(1 << 20)
	server := grpc.NewServer(rpc.ServerOptions(target, func(context.Context, string, *wire.Call) error { return nil })...)
	health.RegisterHealthServer(server, testAdapter{r: r})
	go server.Serve(ln)
	defer server.Stop()
	client, err := rpc.Dial(ctx, target, rpc.Policy{}, grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return ln.Dial() }))
	check(t, err)
	defer client.Close()
	ctx = rpc.WithCall(ctx, &wire.Call{SessionEpoch: 15, ExecutionEpoch: 21})
	remote := func(ctx context.Context, node registry.Target) error {
		if node != other {
			return errors.New("路由节点错误")
		}
		_, err := health.NewHealthClient(client.Conn()).Check(ctx, &health.HealthCheckRequest{})
		return err
	}
	check(t, r.Run(ctx, task(Ref{"Session", 9}), func(_ any, c Context) error {
		got, err := r.Route(c, Ref{"Player", 7}, router.Request{Service: "game", Policy: router.Direct, Node: local}, func(_ any, p Context) error {
			route, err := r.Route(p, Ref{"Activity", 1001}, router.Request{Service: "game", Policy: router.Direct, Node: other}, ignore, remote)
			if route.Local {
				return errors.New("远程请求被误判为本地")
			}
			return err
		}, remote)
		if !got.Local {
			return errors.New("本地请求被误判为远程")
		}
		return err
	}))
}

func TestRuntimeReceive(t *testing.T) {
	r, _, _ := setupRuntime(t, definition(Public, "Activity"))
	ctx := context.Background()
	if r.Receive(ctx, Player, "Activity", ignore) != ErrInvalidRequest {
		t.Fatal("接受了空元数据")
	}
	p := &wire.Reference{Kind: "Player", Id: 1}
	call := &wire.Call{TargetId: 7, Origin: p, Caller: p, RequestId: 1, CallId: 2, Stack: []*wire.Reference{p}}
	ctx = rpc.WithCall(ctx, call)
	if r.Receive(ctx, Gateway, "Activity", ignore) != ErrForbidden {
		t.Fatal("绕过角色限制")
	}
	check(t, r.Receive(ctx, Player, "Activity", ignore))
	call.Stack = make([]*wire.Reference, MaxDepth)
	if r.Receive(ctx, Player, "Activity", ignore) != ErrDepth {
		t.Fatal("深度限制失效")
	}
	call.Stack = []*wire.Reference{p, p}
	if r.Receive(ctx, Player, "Activity", ignore) != ErrReentrant {
		t.Fatal("重复祖先")
	}
	call.Stack = []*wire.Reference{nil}
	if r.Receive(ctx, Player, "Activity", ignore) != ErrInvalidRequest {
		t.Fatal("无效引用")
	}
	call.Stack = []*wire.Reference{{Kind: "Other", Id: 1}}
	if r.Receive(ctx, Player, "Activity", ignore) != ErrInvalidRequest {
		t.Fatal("调用方不匹配")
	}
	call.Stack = []*wire.Reference{p}
	call.Origin = nil
	if r.Receive(ctx, Player, "Activity", ignore) != ErrInvalidRequest {
		t.Fatal("无效入口")
	}
}

func TestRuntimeRouteGuards(t *testing.T) {
	ctx := context.Background()
	r, _, _ := setupRuntime(t, definition(Gateway, "Session"))
	self := Ref{"Session", 1}
	next := Ref{"Player", 7}
	remote := func(context.Context, registry.Target) error { return errors.New("不应投递") }
	route := func(c Context, target Ref) error {
		_, err := r.Route(c, target, router.Request{Service: "game"}, ignore, remote)
		return err
	}
	if route(Context{}, next) != ErrInactive {
		t.Fatal("空上下文")
	}
	check(t, r.Run(ctx, task(self), func(_ any, c Context) error {
		if route(c, next) != ErrInvalidRequest {
			return errors.New("未注册 Router")
		}
		return nil
	}))
	r.router = router.New(nil, nil)
	check(t, Run(ctx, task(self), func(c Context) error {
		if route(c, next) != ErrForbidden {
			return errors.New("组外调用")
		}
		return nil
	}))
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	check(t, r.Run(ctx, task(self), func(_ any, c Context) error {
		if route(c, self) != ErrReentrant {
			return errors.New("允许重入")
		}
		if route(c, next) == nil {
			return errors.New("发号服务未启动")
		}
		cancel()
		if route(c, next) != context.Canceled {
			return errors.New("取消未生效")
		}
		return nil
	}))
}
