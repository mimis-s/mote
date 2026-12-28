package app_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/mimis-s/mote/framework/app"
	"github.com/mimis-s/mote/framework/di"
)

type testService struct {
	name     string                    // 服务声明使用的名称。
	register func(*di.Container) error // 模拟服务在自身作用域中登记依赖的逻辑。
}

func (s testService) Name() string { return s.name }

func (s testService) Register(scope *di.Container) error {
	if s.register == nil {
		return nil
	}
	return s.register(scope)
}

type serviceProbe struct {
	*probe // 记录服务组件的启停事件。
}

func (p *serviceProbe) Constructor(name string, events *[]string) {
	p.probe = &probe{name: name, events: events}
}

func TestStandaloneServiceScopes(t *testing.T) {
	ctx := context.Background()
	var events []string
	service := func(name string) app.Service {
		return testService{name, func(scope *di.Container) error {
			// 两个服务各自覆盖名称，共享节点的事件记录。
			return scope.Add(di.Supply(name), di.Scoped[*serviceProbe]())
		}}
	}
	a, err := app.NewBuilder().
		Add(di.Supply("node"), di.Supply(&events), di.Single[*serviceProbe]()).
		AddService(service("player")).AddService(service("world")).Build()
	if err != nil {
		t.Fatal(err)
	}
	if err := a.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if err := a.StopService(ctx, "player"); err != nil {
		t.Fatal(err)
	}
	checkEvents(t, events, "node.init", "node.start", "player.init", "player.start",
		"world.init", "world.start", "player.drain", "player.stop")
	if err := a.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	checkEvents(t, events[8:], "world.drain", "node.drain", "world.stop", "node.stop")
}

func TestClusterServiceSelection(t *testing.T) {
	ctx := context.Background()
	var events []string
	service := func(name string) app.Service {
		return testService{name, func(scope *di.Container) error {
			events = append(events, name+".register")
			return scope.Add(di.ScopeProvide(supplyProbe(&probe{name: name, events: &events})))
		}}
	}
	names := []string{"world", "player"}
	b := app.NewBuilder().WithMode(app.Cluster).
		AddService(service("player"), service("gateway"), service("world")).
		WithServices(names...)
	names[0] = "gateway"
	a, err := b.Build()
	if err != nil {
		t.Fatal(err)
	}
	if err := a.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if err := a.StopService(ctx, "gateway"); err == nil {
		t.Fatal("未选中的服务不应创建作用域")
	}
	if err := a.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	checkEvents(t, events, "player.register", "world.register",
		"player.init", "player.start", "world.init", "world.start",
		"world.drain", "player.drain", "world.stop", "player.stop")

	// 重新构建时只启用新清单中的服务。
	events = nil
	a, err = b.WithServices("gateway").Build()
	if err != nil {
		t.Fatal(err)
	}
	if err := a.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	checkEvents(t, events, "gateway.register")
}

func TestServiceValidationBeforeRegistration(t *testing.T) {
	var registered bool
	player := testService{"player", func(*di.Container) error {
		registered = true
		return nil
	}}
	builder := func() *app.Builder { return app.NewBuilder().AddService(player) }
	for name, b := range map[string]*app.Builder{
		"空接口":    builder().AddService(nil),
		"空指针":    builder().AddService((*testService)(nil)),
		"空名称":    builder().AddService(testService{}),
		"多余空格":   builder().AddService(testService{name: " world"}),
		"名称含分隔符": builder().AddService(testService{name: "world,arena"}),
		"重复声明":   builder().AddService(player),
		"集群无服务":  app.NewBuilder().WithMode(app.Cluster),
		"集群未选择":  builder().WithMode(app.Cluster),
		"显式空清单":  builder().WithServices(),
		"未知服务":   builder().WithServices("player", "world"),
		"重复选择":   builder().WithServices("player", "player"),
	} {
		t.Run(name, func(t *testing.T) {
			registered = false
			if a, err := b.Build(); err == nil || a != nil {
				t.Fatalf("应拒绝无效服务声明或清单，得到 %v, %v", a, err)
			}
			if registered {
				t.Fatal("校验失败时不应登记任何服务")
			}
		})
	}
}

func TestServiceRegistrationFailure(t *testing.T) {
	failure := errors.New("依赖登记失败")
	var events []string
	a, err := app.NewBuilder().Add(di.Supply(&events), di.Single[*modeProbe]()).
		AddService(testService{"world", func(*di.Container) error { return failure }}).
		Build()
	if a != nil || !errors.Is(err, failure) || !strings.Contains(err.Error(), "world") || len(events) != 0 {
		t.Fatalf("应在构造前返回服务名和原始错误，得到 %v, %v, %v", a, err, events)
	}
}

type brokenName struct {
	testService // 复用服务注册逻辑，仅覆盖获取名称时的行为。
}

func (brokenName) Name() string { panic("读取名称失败") }

func TestServicePanicReturnsBuildError(t *testing.T) {
	for phase, service := range map[string]app.Service{
		"Name":     brokenName{},
		"Register": testService{"player", func(*di.Container) error { panic("登记失败") }},
	} {
		a, err := app.NewBuilder().AddService(service).Build()
		if a != nil || err == nil || !strings.Contains(err.Error(), phase) {
			t.Fatalf("异常应定位到 %s，得到 %v, %v", phase, a, err)
		}
	}
}

func TestServiceStartRollback(t *testing.T) {
	failure := errors.New("启动失败")
	var events []string
	service := func(name string) app.Service {
		return testService{name, func(scope *di.Container) error {
			p := &probe{name: name, events: &events, hook: func(_ context.Context, phase string) error {
				if name == "world" && phase == "start" {
					return failure
				}
				return nil
			}}
			return scope.Add(di.ScopeProvide(supplyProbe(p)))
		}}
	}
	a, err := app.NewBuilder().Add(di.SingleProvide(supplyProbe(&probe{name: "db", events: &events}))).
		AddService(service("player"), service("world")).Build()
	if err != nil {
		t.Fatal(err)
	}
	if err := a.Start(context.Background()); !errors.Is(err, failure) {
		t.Fatalf("应保留启动错误，得到 %v", err)
	}
	checkEvents(t, events, "db.init", "db.start", "player.init", "player.start",
		"world.init", "world.start", "world.stop", "player.stop", "db.stop")
}

type declaringService struct {
	testService                                 // 复用普通服务的作用域登记。
	declare     func() (app.Declaration, error) // 模拟每次构建时收集元数据。
}

func (s declaringService) Declare() (app.Declaration, error) { return s.declare() }

func TestDeclarationBeforeServiceScopes(t *testing.T) {
	var events []string
	var local *di.Container
	service := func(name string) app.Service {
		return declaringService{testService{name, func(scope *di.Container) error {
			events = append(events, name+".register")
			local = scope
			return scope.Add(di.Supply(name))
		}}, func() (app.Declaration, error) {
			events = append(events, name+".declare")
			return app.Declaration{Metadata: name, Register: func(scope *di.Container) error {
				if scope != local {
					return errors.New("装配必须复用服务作用域")
				}
				events = append(events, name+".bind")
				return nil
			}}, nil
		}}
	}
	a, err := app.NewBuilder().AddService(service("gateway"), testService{name: "plain"}, service("player")).
		WithServices("gateway").Build()
	if err != nil {
		t.Fatal(err)
	}
	defer a.Stop(context.Background())
	checkEvents(t, events, "gateway.declare", "player.declare", "gateway.register", "gateway.bind")
	all, err := di.Resolve[app.Declarations](local)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	err = all.Range(func(name string, meta any) error {
		if name != meta {
			return errors.New("丢失声明元数据")
		}
		names = append(names, name)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	checkEvents(t, names, "gateway", "player")
}

func TestDeclarationFailure(t *testing.T) {
	failure := errors.New("声明失败")
	for _, phase := range []string{"error", "panic", "bind"} {
		t.Run(phase, func(t *testing.T) {
			registered := false
			gateway := testService{"gateway", func(*di.Container) error { registered = true; return nil }}
			player := declaringService{testService{name: "player"}, func() (app.Declaration, error) {
				switch phase {
				case "panic":
					panic(failure)
				case "bind":
					return app.Declaration{Register: func(*di.Container) error { return failure }}, nil
				default:
					return app.Declaration{}, failure
				}
			}}
			b := app.NewBuilder().AddService(gateway, player)
			if phase != "bind" {
				b.WithServices("gateway")
			}
			a, err := b.Build()
			if a != nil || err == nil || !strings.Contains(err.Error(), "player") || !strings.Contains(err.Error(), failure.Error()) || registered != (phase == "bind") {
				t.Fatalf("未正确隔离声明错误 %v %v", err, registered)
			}
		})
	}
}
