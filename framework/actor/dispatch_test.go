package actor

import (
	"context"
	"errors"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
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
	health "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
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

type declaredService struct {
	name   string        // 服务名。
	policy router.Policy // 默认选址策略。
	defs   []Definition  // 本次测试声明的执行组。
	scope  *di.Container // 仅启用后才能取得服务作用域。
	calls  int           // 记录每次构建收集声明的次数。
}

func (s *declaredService) Name() string { return s.name }
func (s *declaredService) Declare() (app.Declaration, error) {
	s.calls++
	return Declare(s.policy, s.defs...)
}
func (s *declaredService) Register(scope *di.Container) error {
	s.scope = scope
	return scope.Add(di.ScopeProvide(LimitSection(s.name + "_limits")))
}

func TestDeclaredRoutes(t *testing.T) {
	ctx := context.Background()
	gateway := &declaredService{name: "gateway", defs: []Definition{definition(Gateway, "Session")}}
	player := &declaredService{name: "player", policy: router.Affinity, defs: []Definition{definition(Player, "Player", "Bag")}}
	b := app.NewBuilder().Add(di.Single[*Runtime]()).AddService(gateway, player)
	a, err := b.WithMode(app.Cluster).WithServices("gateway").Build()
	check(t, err)
	defer a.Stop(ctx)
	r, err := di.Resolve[*Runtime](gateway.scope)
	check(t, err)
	check(t, a.Start(ctx))
	if player.scope != nil || r.kinds["Bag"] != nil || len(r.services) != 1 || a.StopService(ctx, "player") == nil {
		t.Fatal("未启用的服务不得装配本地依赖或工厂")
	}
	want := RouteInfo{Service: "player", Policy: router.Affinity}
	for _, kind := range []string{"Player", "Bag"} {
		if got, ok := r.LookupRoute(kind); !ok || got != want {
			t.Fatalf("%s 路由错误 %v", kind, got)
		}
	}
	if _, ok := r.LookupRoute("Unknown"); ok {
		t.Fatal("未知类型不应有路由")
	}
	if n := testing.AllocsPerRun(1000, func() {
		if got, ok := r.LookupRoute("Bag"); !ok || got != want {
			t.Fatal(got)
		}
	}); n != 0 {
		t.Fatalf("查询分配次数 %v", n)
	}
	check(t, a.Stop(ctx))

	// 同一个 Builder 重新构建，使用新声明，已有路由快照保持不变。
	player.policy = router.Balanced
	local, err := b.WithMode(app.Standalone).WithServices("player", "gateway").Build()
	check(t, err)
	defer local.Stop(ctx)
	check(t, local.Start(ctx))
	next, err := di.Resolve[*Runtime](player.scope)
	check(t, err)
	if got, ok := next.LookupRoute("Bag"); !ok || got.Policy != router.Balanced || player.calls != 2 || gateway.calls != 2 {
		t.Fatalf("声明未按构建隔离 %v %d %d", got, player.calls, gateway.calls)
	}
	if got, _ := r.LookupRoute("Bag"); got != want {
		t.Fatal("新节点影响了旧路由")
	}
	check(t, next.Run(ctx, task(Ref{"Session", 1}), func(_ any, c Context) error {
		return next.Call(c, Ref{"Bag", 7}, func(instance any, c Context) error {
			if instance.(*testActor).id != 7 || c.Self().Kind != "Bag" {
				return ErrInvalidRequest
			}
			return nil
		})
	}))
	check(t, local.StopService(ctx, "player"))
	if info, ok := next.LookupRoute("Bag"); !ok || info.Service != "player" {
		t.Fatal("停服应只撤下节点，保留逻辑路由")
	}
}

func TestInvalidRemoteDeclaration(t *testing.T) {
	for _, remote := range []*declaredService{
		{name: "empty"},
		{name: "invalid", defs: []Definition{definition(Player, "/bad")}},
		{name: "policy", policy: 99, defs: []Definition{definition(Player, "Player")}},
		{name: "conflict", defs: []Definition{definition(Player, "Session")}},
		{name: "duplicate", defs: []Definition{definition(Player, "Bag", "Bag")}},
	} {
		t.Run(remote.name, func(t *testing.T) {
			gateway := &declaredService{name: "gateway", defs: []Definition{definition(Gateway, "Session")}}
			a, err := app.NewBuilder().Add(di.Single[*Runtime]()).AddService(gateway, remote).WithServices("gateway").Build()
			if err == nil || !strings.Contains(err.Error(), remote.name) || a != nil || remote.scope != nil {
				t.Fatalf("应拒绝无效声明 %v", err)
			}
		})
	}
}

func TestRouteRemoteOnlyService(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	m := miniredis.RunT(t)
	m.HSet("{mote}:registry:nodes", "2", `{"machine_id":2,"generation":1,"instance_id":"player-1","endpoint":"remote:9100","services":["player"]}`)
	_, err := m.ZAdd("{mote}:registry:expires", float64(time.Now().Add(time.Hour).UnixMilli()), "2")
	check(t, err)
	gateway := &declaredService{name: "gateway", defs: []Definition{definition(Gateway, "Session")}}
	type missingDeps struct {
		Storage *int // 本节点没有注册该依赖，远端声明也不能尝试解析。
	}
	player := &declaredService{name: "player", policy: router.Direct, defs: []Definition{{
		Role: Player, Members: []Member{Factory("Player", func(context.Context, int64, *missingDeps) (*testActor, error) {
			t.Fatal("不应创建远端实例")
			return nil, ErrInvalidRequest
		})},
	}}}
	b := app.NewBuilder().WithMode(app.Cluster).WithServices("gateway").AddService(gateway, player).Add(di.Single[*Runtime]())
	registry.Register(b, registry.Config{Endpoint: "local:9100", Redis: registry.RedisConfig{Addrs: []string{m.Addr()}}})
	router.Register(b)
	a, err := b.Build()
	check(t, err)
	defer a.Stop(context.Background())
	check(t, a.Start(ctx))
	r, err := di.Resolve[*Runtime](gateway.scope)
	check(t, err)
	reg, err := di.Resolve[*registry.Registry](gateway.scope)
	check(t, err)
	view, err := reg.Snapshot()
	check(t, err)
	other, ok := view.Lookup(2)
	if !ok || view.Count("player") != 1 || view.Count("gateway") != 1 || player.scope != nil {
		t.Fatal("未启用的服务不应发布到本机")
	}
	calls := 0
	remote := func(ctx context.Context, node registry.Target) error {
		calls++
		if node != other || rpc.CallFrom(ctx).GetTargetId() != 7 {
			return ErrInvalidRequest
		}
		return nil
	}
	check(t, r.Run(ctx, task(Ref{"Session", 1}), func(_ any, c Context) error {
		target := Ref{"Player", 7}
		if _, picked, err := Invoke(c, target, router.Request{Node: other, Method: "/Player/Read"}, 1, (*testActor).read, nil); err != ErrInvalidRequest || picked.Target != other {
			return errors.New("未装配远端能力时应明确报错")
		}
		for _, test := range []struct {
			req  router.Request // 本次调用补充的选址信息。
			want error          // 不允许绕过固定归属或指定其他服务。
		}{
			{router.Request{}, router.ErrInvalid},
			{router.Request{Policy: router.Affinity}, ErrInvalidRequest},
			{router.Request{Service: "gateway"}, ErrInvalidRequest},
			{router.Request{Node: other}, nil},
		} {
			if _, err := r.Route(c, target, test.req, ignore, remote); err != test.want {
				t.Fatalf("请求 %v，期望 %v，得到 %v", test.req, test.want, err)
			}
		}
		if _, err := r.Route(c, Ref{"Unknown", 7}, router.Request{}, ignore, remote); err != ErrNotFound {
			return ErrInvalidRequest
		}
		return nil
	}))
	if calls != 1 {
		t.Fatalf("实际远程分发次数 %d", calls)
	}
}

func TestInvokeStandalone(t *testing.T) {
	ctx := context.Background()
	gateway := &declaredService{name: "gateway", defs: []Definition{definition(Gateway, "Session")}}
	player := &declaredService{name: "player", policy: router.Affinity, defs: []Definition{definition(Player, "Player", "Bag")}}
	public := &declaredService{name: "public", defs: []Definition{poolDef("Activity", 2)}}
	b := app.NewBuilder().Add(di.Single[*Runtime]()).AddService(public, player, gateway)
	registry.Register(b, registry.Config{})
	router.Register(b)
	a, err := b.Build()
	check(t, err)
	defer func() { check(t, a.Stop(ctx)) }()
	check(t, a.Start(ctx))
	r, err := di.Resolve[*Runtime](gateway.scope)
	check(t, err)
	var stale Context
	check(t, r.Run(ctx, task(Ref{"Session", 9}), func(_ any, c Context) error {
		stale = c
		if _, _, err := Invoke(c, Ref{"Player", 7}, router.Request{Service: "gateway"}, 1, (*testActor).read, nil); err != ErrInvalidRequest {
			return errors.New("允许调用方改写服务归属")
		}
		if _, _, err := Invoke(c, Ref{"Player", 7}, router.Request{}, 1, func(*testDeps, Context, int) (int, error) { return 0, nil }, nil); err != ErrActorType {
			return errors.New("跨组类型检查失效")
		}
		out, route, err := Invoke(c, Ref{"Player", 7}, router.Request{}, 1, func(_ *testActor, p Context, n int) (int64, error) {
			bag := Ref{"Bag", 7}
			if _, _, err := Invoke(p, p.Self(), router.Request{}, n, (*testActor).read, nil); err != ErrReentrant {
				return 0, errors.New("允许重入")
			}
			if partial, _, err := Invoke(p, bag, router.Request{}, n, func(*testActor, Context, int) (int, error) { return 1, ErrNotMember }, nil); err != ErrNotMember || partial != 0 {
				return 0, errors.New("误将业务错误当作成员未命中")
			}
			id, same, err := Invoke(p, bag, router.Request{}, n, (*testActor).read, nil)
			if err != nil || id != 7 || same != (router.Route{Local: true}) {
				return 0, errors.New("同组调用经过了路由")
			}
			result, picked, err := Invoke(p, Ref{"Activity", 1001}, router.Request{}, n, func(_ *testActor, child Context, _ int) (int64, error) {
				if child.Caller() != (Ref{"Player", 7}) || child.RequestID() != 123 || p.Self().Valid() {
					return 0, errors.New("本地跨组身份错误")
				}
				return child.Self().ID, nil
			}, nil)
			if !picked.Local || picked.Target.InstanceID == "" {
				return 0, errors.New("未选出本地节点")
			}
			return result, err
		}, nil)
		if err != nil {
			return err
		}
		if out != 1001 || !route.Local || route.Target.InstanceID == "" {
			return errors.New("本地跨组结果错误")
		}
		return nil
	}))
	if _, _, err := Invoke(stale, Ref{"Player", 7}, router.Request{}, 1, (*testActor).read, nil); err != ErrInactive {
		t.Fatal("允许复用失效上下文")
	}
}

func TestInvokeErrors(t *testing.T) {
	for _, item := range actorErrors {
		for _, entered := range []bool{true, false} {
			err := actorError(rpcError(item.err, entered))
			if !errors.Is(err, item.err) || status.Code(err) != item.code {
				t.Fatalf("错误映射失败 %v %v", item.err, err)
			}
		}
	}
	if _, err := Receive(nil, context.Background(), Player, "Bag", 1, (*testActor).read); !errors.Is(actorError(err), ErrInvalidRequest) {
		t.Fatal("允许空运行时")
	}
	for _, path := range []string{"", "Bag/Read", "/Bag/", "/Bag/Read/Extra", "/Player/Read", "/Bag/Bad Name"} {
		if validMethod("Bag", path) {
			t.Fatal(path)
		}
	}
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
	return Register(scope, definition(Gateway, "Session"), definition(Player, "Player"), poolDef(healthKind, 2))
}

const healthKind = "grpc.health.v1.Health"
const healthMethod = "/" + healthKind + "/Check"

type testAdapter struct {
	health.UnimplementedHealthServer          // 借用标准 gRPC 方法验证端到端调用。
	r                                *Runtime // 目标进程运行时。
}

func (s testAdapter) Check(ctx context.Context, in *health.HealthCheckRequest) (*health.HealthCheckResponse, error) {
	if in.Service == "mismatch" {
		return Receive(s.r, ctx, Player, healthKind, in, func(_ *testDeps, _ Context, _ *health.HealthCheckRequest) (*health.HealthCheckResponse, error) {
			return nil, errors.New("实例类型不匹配时不得进入业务")
		})
	}
	return Receive(s.r, ctx, Player, healthKind, in, func(_ *testActor, c Context, req *health.HealthCheckRequest) (*health.HealthCheckResponse, error) {
		info := rpc.CallFrom(ctx)
		id, err := c.CallID()
		if err != nil || c.Self() != (Ref{healthKind, 1001}) || c.Caller() != (Ref{"Player", 7}) || c.Origin() != (Ref{"Session", 9}) ||
			c.RequestID() != 123 || id != info.CallId || id == 0 || len(info.Stack) != 2 || info.SessionEpoch != 15 || info.ExecutionEpoch != 21 ||
			s.r.Call(c, Ref{"Player", 7}, ignore) != ErrReentrant {
			return nil, errors.New("跨节点身份或活跃栈丢失")
		}
		switch req.Service {
		case "busy":
			return nil, ErrBusy
		case "nested":
			return nil, rpc.Reject(codes.ResourceExhausted, "下游拒绝")
		}
		return &health.HealthCheckResponse{Status: health.HealthCheckResponse_SERVING}, nil
	})
}

func remoteCheck(ctx context.Context, conn grpc.ClientConnInterface, in *health.HealthCheckRequest) (*health.HealthCheckResponse, error) {
	return health.NewHealthClient(conn).Check(ctx, in)
}

func TestLocalGRPCBindings(t *testing.T) {
	// 借用标准服务描述模拟多个生成工厂，验证绑定个数只由本地 Kind 决定。
	member := func(kind string) Member {
		desc := health.Health_ServiceDesc
		desc.ServiceName = kind
		return GRPCFactory(func(_ context.Context, id int64, _ *testDeps) (*testActor, error) {
			return &testActor{id: id}, nil
		}, &desc, func(r *Runtime, _ func(context.Context) Role) health.HealthServer { return testAdapter{r: r} })
	}
	player := &declaredService{name: "player", defs: []Definition{{Role: Player, Members: []Member{member("game.Player"), member("game.Bag"), testMember("game.Local")}}}}
	public := &declaredService{name: "public", defs: []Definition{{Role: Public, Strategy: Spread, PoolSize: 8, Members: []Member{member("game.Activity")}}}}
	remote := &declaredService{name: "map", defs: []Definition{{Role: Public, Members: []Member{member("game.Map")}}}}
	b := app.NewBuilder().WithMode(app.Cluster).WithServices("player", "public").AddService(player, public, remote).Add(di.Single[*Runtime]())
	registry.Register(b, registry.Config{Endpoint: "localhost:9100", Redis: registry.RedisConfig{Addrs: []string{miniredis.RunT(t).Addr()}}})
	listens := 0
	actorReady := false
	RegisterGRPC(b, GRPCOptions{
		Authorize: func(context.Context, string, *wire.Call) error { return nil },
		Role:      func(context.Context) Role { return Gateway },
		Listen: func(*config.Live[rpc.Config]) (net.Listener, error) {
			listens++
			r, err := di.Resolve[*Runtime](player.scope)
			if err != nil {
				return nil, err
			}
			actorReady = len(r.kinds["game.Activity"].slots) == 8 && r.kinds["game.Player"].service.started
			return bufconn.Listen(4096), nil
		},
	})
	a, err := b.Build()
	check(t, err)
	ctx := context.Background()
	defer a.Stop(ctx)
	check(t, a.Start(ctx))
	host, err := di.Resolve[*grpcHost](player.scope)
	check(t, err)
	if host.server == nil || listens != 1 || !actorReady || remote.scope != nil {
		t.Fatal("未按本机启用范围完成预热和监听")
	}
	info := host.server.GetServiceInfo()
	if len(info) != 3 {
		t.Fatal(info)
	}
	for _, kind := range []string{"game.Player", "game.Bag", "game.Activity"} {
		if _, ok := info[kind]; !ok {
			t.Fatalf("未绑定 %s", kind)
		}
	}
	check(t, a.Stop(ctx))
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
	ln := bufconn.Listen(1 << 20)
	defer ln.Close()
	rpc.RegisterClientCache(b, rpc.Policy{}, grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return ln.DialContext(ctx) }))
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
	server := grpc.NewServer(rpc.ServerOptions(target, func(context.Context, string, *wire.Call) error { return nil })...)
	health.RegisterHealthServer(server, testAdapter{r: r})
	go server.Serve(ln)
	defer server.Stop()
	cache, err := di.Resolve[*rpc.ClientCache](svc.scope)
	check(t, err)
	ctx = rpc.WithCall(ctx, &wire.Call{SessionEpoch: 15, ExecutionEpoch: 21})
	check(t, r.Run(ctx, task(Ref{"Session", 9}), func(_ any, c Context) error {
		_, got, err := Invoke(c, Ref{"Player", 7}, router.Request{Policy: router.Direct, Node: local}, 0, func(_ *testActor, p Context, _ int) (int, error) {
			target := Ref{healthKind, 1001}
			req := router.Request{Method: healthMethod, Policy: router.Affinity, Node: other, Retry: true}
			var firstID int64
			fallback := func(_ *testActor, child Context, _ *health.HealthCheckRequest) (*health.HealthCheckResponse, error) {
				if id, err := child.CallID(); err != nil || firstID == 0 || id != firstID {
					return nil, errors.New("意外重放或换节点后调用编号改变")
				}
				return &health.HealthCheckResponse{Status: health.HealthCheckResponse_NOT_SERVING}, nil
			}
			for _, name := range []string{"ok", "busy", "nested"} {
				out, route, err := Invoke(p, target, req, &health.HealthCheckRequest{Service: name}, fallback, remoteCheck)
				if route.Local || route.Target != other {
					return 0, errors.New("远程节点错误或错误重放")
				}
				if name == "ok" {
					if err != nil || out.GetStatus() != health.HealthCheckResponse_SERVING {
						return 0, errors.Join(err, errors.New("远程响应错误"))
					}
				} else if status.Code(err) != codes.ResourceExhausted || rpc.StageOf(err) != rpc.Unknown ||
					errors.Is(err, ErrBusy) != (name == "busy") || rpc.CanReroute(err) {
					return 0, errors.Join(err, errors.New("业务错误或投递阶段丢失"))
				}
			}
			// 模拟接收端方法签名与实例不匹配。服务端拒绝不属于发送前拒绝。
			_, route, err := Invoke(p, target, req, &health.HealthCheckRequest{Service: "mismatch"}, fallback, remoteCheck)
			if route.Local || !errors.Is(err, ErrActorType) || rpc.StageOf(err) != rpc.NotExecuted || status.Code(err) != codes.Internal {
				return 0, errors.New("远端错误被掩盖")
			}
			// 模拟已取到连接，但在发送前目标刚被移除。只有此时可换一次节点。
			out, route, err := Invoke(p, target, req, &health.HealthCheckRequest{}, fallback,
				func(ctx context.Context, conn grpc.ClientConnInterface, in *health.HealthCheckRequest) (*health.HealthCheckResponse, error) {
					firstID = rpc.CallFrom(ctx).GetCallId()
					if err := cache.Remove(other); err != nil {
						return nil, err
					}
					return remoteCheck(ctx, conn, in)
				})
			if !route.Local || route.Target != local || out.GetStatus() != health.HealthCheckResponse_NOT_SERVING {
				return 0, errors.Join(err, errors.New("换节点失败"))
			}
			return 1, err
		}, nil)
		if !got.Local || got.Target != local {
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
		if _, _, err := Invoke(c, next, router.Request{}, 1, (*testActor).read, nil); err != ErrInvalidRequest {
			return errors.New("缺少 Router")
		}
		if route(c, next) != ErrInvalidRequest {
			return errors.New("未注册 Router")
		}
		return nil
	}))
	r.router = router.New(nil, nil)
	check(t, Run(ctx, task(self), func(c Context) error {
		if _, _, err := Invoke(c, next, router.Request{}, 1, (*testActor).read, nil); err != ErrForbidden {
			return errors.New("组外访问 Runtime")
		}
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
