package di_test

import (
	"errors"
	"io"
	"strings"
	"testing"

	"github.com/mimis-s/mote/framework/di"
)

func register(t *testing.T, scope *di.Container, providers ...di.Provider) {
	t.Helper()
	if err := scope.Add(providers...); err != nil {
		t.Fatal(err)
	}
}

func resolve[T any](t *testing.T, scope *di.Container) T {
	t.Helper()
	v, err := di.Resolve[T](scope)
	if err != nil {
		t.Fatal(err)
	}
	return v
}

type optionalReader struct {
	reader *strings.Reader // 缺少登记时为 nil。
}

func (o *optionalReader) Constructor(r di.Optional[*strings.Reader]) { o.reader = r.Value }

type optionalCycle struct{}

func (*optionalCycle) Constructor(di.Optional[*optionalCycle]) {}

func TestOptionalDependency(t *testing.T) {
	node := di.NewNode()
	register(t, node, di.Single[*optionalReader]())
	player := node.Service("player")
	local := strings.NewReader("local")
	register(t, player, di.Scoped[*optionalReader](), di.Supply(local))
	if err := node.Build(); err != nil {
		t.Fatal(err)
	}
	defer node.Close()
	if resolve[*optionalReader](t, node).reader != nil || resolve[*optionalReader](t, player).reader != local {
		t.Fatal("可选依赖没有按作用域解析")
	}
	for _, providers := range [][]di.Provider{
		{di.Single[*optionalCycle]()},
		{di.Single[*optionalReader](), di.Transient[*strings.Reader]()},
		{di.Supply(di.Optional[*strings.Reader]{})},
	} {
		bad := di.NewNode()
		register(t, bad, providers...)
		if err := bad.Build(); err == nil {
			t.Fatal("可选依赖绕过了构建校验")
		}
	}
}

type limitedReaderConstructor struct{}

func (limitedReaderConstructor) Constructor(base di.Parent[io.Reader]) (io.Reader, error) {
	return io.LimitReader(base.Value, 10), nil
}

func TestServiceOverrideIsolation(t *testing.T) {
	node := di.NewNode()
	player, world := node.Service("player"), node.Service("world")
	// 先登记服务，后登记节点，避免依赖模块的注册顺序。
	register(t, player, di.Provide(limitedReaderConstructor{}))
	register(t, world, di.Bind[io.Seeker, *strings.Reader]())
	ctor := &textConstructor{}
	register(t, node, di.Provide(consumerConstructor{}), di.Bind[io.Reader, *strings.Reader](), di.Provide(ctor))
	if err := node.Build(); err != nil {
		t.Fatal(err)
	}

	base := resolve[*strings.Reader](t, node)
	view := resolve[io.Reader](t, player).(*io.LimitedReader)
	if view.R != base || resolve[io.Reader](t, world) != base || resolve[io.Reader](t, node) != base {
		t.Fatal("覆盖接口只应改变玩家服务的视图")
	}
	if resolve[io.Seeker](t, world) != base || ctor.calls != 1 {
		t.Fatal("服务绑定应复用节点构造的实例")
	}
	if _, err := di.Resolve[io.Seeker](player); err == nil {
		t.Fatal("玩家服务不能读取世界服务的绑定")
	}
	if _, err := di.Resolve[di.Parent[io.Reader]](player); err == nil {
		t.Fatal("父级参数不应写入实例表")
	}
	if c := resolve[*consumer](t, player); c.reader != base || c != resolve[*consumer](t, node) {
		t.Fatal("节点构造器只能使用节点自身的依赖")
	}
}

func TestServiceShadowsNodeWithSupplyAndBind(t *testing.T) {
	node := di.NewNode()
	player, world := node.Service("player"), node.Service("world")
	base, local := strings.NewReader("node"), strings.NewReader("player")
	register(t, node, di.Supply(base), di.Bind[io.Reader, *strings.Reader]())
	register(t, player, di.Provide(consumerConstructor{}), di.Bind[io.Reader, *strings.Reader](), di.Supply(local))
	if err := node.Build(); err != nil {
		t.Fatal(err)
	}
	if resolve[*strings.Reader](t, player) != local || resolve[io.Reader](t, player) != local ||
		resolve[*consumer](t, player).reader != local {
		t.Fatal("服务内的接口绑定和构造器都应使用本地实例")
	}
	if resolve[io.Reader](t, node) != base || resolve[io.Reader](t, world) != base {
		t.Fatal("本地注册不应改变节点和其他服务的接口绑定")
	}
}

func TestInheritedAliasUsesNodeTarget(t *testing.T) {
	node := di.NewNode()
	player := node.Service("player")
	base := strings.NewReader("node")
	register(t, node, di.Supply(base), di.Bind[io.Reader, *strings.Reader]())
	register(t, player, di.Provide(&textConstructor{}), di.Provide(consumerConstructor{}))
	if err := node.Build(); err != nil {
		t.Fatal(err)
	}
	if resolve[*strings.Reader](t, player) == base || resolve[*consumer](t, player).reader != base {
		t.Fatal("覆盖具体类型不应改变从节点继承的接口绑定")
	}
}

type configOverride struct{}
type serviceSuffix string

func (configOverride) Constructor(base di.Parent[*config], suffix serviceSuffix) (*config, error) {
	return &config{name: base.Value.name + string(suffix)}, nil
}

type configOverrideDeps struct {
	Base di.Parent[*config] // 服务覆盖配置前从节点取得的原始配置。
}

type fieldOverride struct{}

func (fieldOverride) Constructor(d configOverrideDeps) (*config, error) {
	return &config{name: d.Base.Value.name + "-world"}, nil
}

func TestServiceLocalDependencies(t *testing.T) {
	node := di.NewNode()
	player, world := node.Service("player"), node.Service("world")
	register(t, node, di.Supply(&config{name: "node"}))
	register(t, player, di.Provide(nameConstructor{}), di.Provide(configOverride{}), di.Supply(serviceSuffix("-player")))
	register(t, world, di.Provide(nameConstructor{}), di.Provide(fieldOverride{}))
	if err := node.Build(); err != nil {
		t.Fatal(err)
	}
	if resolve[string](t, player) != "node-player" || resolve[string](t, world) != "node-world" {
		t.Fatal("多形参和依赖结构体均应支持包装父级实例")
	}
	if _, err := di.Resolve[string](node); err == nil {
		t.Fatal("节点不能读取服务私有实例")
	}
}

func TestInvalidServicePlanRunsNoConstructors(t *testing.T) {
	for _, tc := range []struct {
		name      string        // 无效服务依赖场景的名称。
		providers []di.Provider // 注册到服务作用域的待校验声明。
		want      string        // 构建错误中应包含的提示。
	}{
		{"同层重复注册", []di.Provider{di.Provide(limitedReaderConstructor{}), di.Supply[io.Reader](strings.NewReader(""))}, "duplicate provider"},
		{"缺少父级实例", []di.Provider{di.Provide(fieldOverride{})}, "no parent provider"},
		{"读取其他父级类型", []di.Provider{di.Provide(neverCalled[di.Parent[string], io.Reader]{})}, "requires a constructor returning string"},
		{"直接注册包装", []di.Provider{di.Supply(di.Parent[string]{})}, "only valid as a constructor parameter"},
		{"覆盖自环", []di.Provider{di.Provide(neverCalled[io.Reader, io.Reader]{})}, "use Parent[io.Reader]"},
		{"依赖兄弟服务", []di.Provider{di.Provide(nameConstructor{})}, "no provider for"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			node := di.NewNode()
			register(t, node.Service("world"), di.Provide(configConstructor{}))
			register(t, node.Service("player"), tc.providers...)
			register(t, node, di.Provide(neverCalled[struct{}, int]{}), di.Supply[io.Reader](strings.NewReader("")))
			err := node.Build()
			if err == nil || !strings.Contains(err.Error(), tc.want) || !strings.Contains(err.Error(), "player") {
				t.Fatalf("Build() = %v，期望包含 player 和 %q", err, tc.want)
			}
		})
	}
}

func TestNodeCannotDependOnService(t *testing.T) {
	node := di.NewNode()
	register(t, node, di.Provide(nameConstructor{}))
	register(t, node.Service("player"), di.Provide(configConstructor{}))
	if err := node.Build(); err == nil || !strings.Contains(err.Error(), "no provider for") {
		t.Fatalf("节点不应依赖子服务的配置，得到 %v", err)
	}
}

func TestServiceFailureDoesNotPublishAnyScope(t *testing.T) {
	node := di.NewNode()
	world, player := node.Service("world"), node.Service("player")
	failure := errors.New("存储构造失败")
	ctor := &storeConstructor{err: failure}
	register(t, node, di.Supply(&config{name: "local"}))
	register(t, world, di.Provide(nameConstructor{}))
	register(t, player, di.Provide(ctor))
	if err := node.Build(); !errors.Is(err, failure) || !strings.Contains(err.Error(), "player") {
		t.Fatalf("预期玩家服务构造失败，得到 %v", err)
	}
	for _, scope := range []*di.Container{node, world, player} {
		if _, err := di.Resolve[*config](scope); err == nil {
			t.Fatal("部分成功时任何作用域均不可读")
		}
	}
	ctor.err = nil
	if err := node.Build(); err != nil || resolve[string](t, world) != "local" {
		t.Fatalf("节点重试失败，得到 %v", err)
	}
}

type registrationProbe struct {
	node *di.Container // 用于尝试在构建期间重复构建和追加声明的根容器。
}

func (p registrationProbe) Constructor() (bool, error) {
	return p.node.Build() != nil && p.node.Service("player").Add(di.Supply(1)) != nil, nil
}

func TestServiceRegistrationWindow(t *testing.T) {
	node := di.NewNode()
	player := node.Service("player")
	if node.Service("") != nil || player.Service("nested") != nil || player.Build() == nil {
		t.Fatal("只允许创建有名字的两级作用域，由节点统一构建")
	}
	register(t, node, di.Provide(registrationProbe{node}))
	if err := node.Build(); err != nil {
		t.Fatal(err)
	}
	if !resolve[bool](t, player) {
		t.Fatal("构建过程中不能再次构建或修改声明")
	}
	if node.Service("player") != player || player.Add(di.Supply(1)) == nil {
		t.Fatal("已有服务应复用且冻结")
	}
	if late := node.Service("late"); late != nil || late.Add(di.Supply(1)) == nil {
		t.Fatal("构建后不能新增服务")
	}
}

func TestManagedValidationBeforeConstruction(t *testing.T) {
	for _, tc := range []struct {
		name     string      // 生命周期与作用域不匹配的场景名称。
		service  bool        // 为真时注册到服务，否则注册到节点。
		provider di.Provider // 待验证生命周期约束的依赖声明。
		want     string      // 构建错误中应包含的注册方法名。
	}{
		{"节点注册服务组件", false, di.ScopeProvide(supplyProbe(nil)), "ScopeProvide"},
		{"服务注册节点组件", true, di.SingleProvide(supplyProbe(nil)), "SingleProvide"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			node := di.NewNode()
			register(t, node, di.Provide(neverCalled[struct{}, int]{}))
			scope := node
			if tc.service {
				scope = node.Service("player")
			}
			register(t, scope, tc.provider)
			if err := node.Build(); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("构建错误为 %v，期望包含 %s", err, tc.want)
			}
		})
	}
}

func TestTransientCannotEscapeThroughInjection(t *testing.T) {
	for _, tc := range []struct {
		name     string      // 一次性依赖被引用的方式。
		provider di.Provider // 尝试直接或间接引用一次性对象的声明。
	}{
		{"直接依赖", di.Provide(neverCalled[*probe, int]{})},
		{"接口绑定", di.Bind[named, *probe]()},
		{"父级包装", di.ScopeProvide(neverCalled[di.Parent[*probe], *probe]{})},
	} {
		t.Run(tc.name, func(t *testing.T) {
			node := di.NewNode()
			register(t, node, di.TransientProvide(supplyProbe(nil)))
			register(t, node.Service("player"), tc.provider)
			if err := node.Build(); err == nil || !strings.Contains(err.Error(), "transient") {
				t.Fatalf("未拒绝一次性依赖：%v", err)
			}
		})
	}
}
