# 泛型 Actor 工厂与依赖注入

[启服方案](startup.md) · [设计问答](summary.md)

**已实现。** 当前接口使用 `actor.Register`、`actor.Definition` 和 `actor.Factory`，见 [ActorRuntime 注册与激活](../../framework/actor/README.md#注册与激活)。下文保留早期设计与独立验证示例，接口以运行时 README 为准。

## Service、DI Scope 与 ActorFactory

[![服务注册、依赖装配、Actor 激活与服务关闭的整体关系图](service-assembly.svg)](service-assembly.svg)

[查看 SVG 原图](service-assembly.svg) · [DI 容器](../../framework/di/README.md) · [应用启停](../../framework/app/README.md)

1. **按服务登记。** 轻量级 ApplicationBuilder 选中 `PlayerService` 后，通过 `Name` 取得 `player`，为它分配服务作用域。调用 `Register` 时，依赖声明写入该作用域，Actor 类型、所属服务和工厂装配函数写入注册表。重复服务名或重复的 Actor 类型在构建时拒绝。Service 自身没有邮箱和启停钩子。
2. **在所属作用域装配。** 节点构建共享依赖后，装配函数从 `player` 解析 `PlayerStore` 和 `PlayerCache`。存储实现可继承节点的 MongoDB 客户端。装配好的 `PlayerFactory` 只捕获只读的 `PlayerDeps`，不保存容器。每个服务可以登记多种 Actor，例如比赛服务同时登记比赛和回放工厂。
3. **统一安装。** 所有工厂装配成功后，应用把工厂表和服务归属交给节点级 ActorRuntime，再开放业务。节点级运行时无需在自己的构造器中反向查找服务依赖。任一工厂装配失败，整批工厂都不发布。
4. **按实例激活。** Gateway 从玩家邮箱取出消息后调用 Player Pod。玩家 10001 的首条消息触发工厂创建实例。玩家 10002 复用同一个工厂，拥有独立的状态和执行组。同一玩家的多个 Actor 在组内直接调用，详见[玩家归属与执行](deployment.md#登录与离线处理)。
5. **按服务退出。** 停止 `player` 时，先拒绝新业务和新激活，等待在途任务完成，回收该服务的实例，再移除工厂，最后关闭服务作用域。DI 只能追踪 `Inject` 和 `Use` 的执行，运行时必须先释放工厂和 Actor 对共享依赖的引用。

## 从注册到激活

| 阶段 | 输入与输出 | 执行次数 |
| --- | --- | --- |
| 声明 | `Register[PlayerActor, PlayerDeps]()` 返回一份注册描述 | 每个选中的 Actor 类型登记一次 |
| 装配 | `reg(resolver)` 解析共享依赖并返回一个 `Factory` | 每份注册在节点启动时装配一次 |
| 激活 | `factory(id)` 创建新实例并调用 `Init` | 每次实际激活或重建一次 |
| 运行 | 执行组串行分发消息 | 每条消息直接使用现有实例 |

服务的 `Register` 方法负责登记声明，泛型函数 `actor.Register` 负责生成某一类 Actor 的装配函数。服务名 `player` 用于部署和关闭分组，Protobuf 服务全名 `mote.cluster.v1.PlayerActor` 用于寻址。调用节点需要知道目标类型的服务归属和执行组规则，只有承载该服务的节点才安装对应工厂。

ActorRuntime 按 `Kind` 查所属执行组和工厂。Keyed 按组类型与业务编号复用实例，同一组并发激活只执行一次，失败后释放占位并通知等待者。Spread 按槽位预建独立公共实例，逻辑业务编号来自当前请求。

下文的 `id string`、`Receive(msg any)` 和 `Resolver.Fill` 仅用于独立验证工厂。正式设计采用 [int64 实例 ID](architecture.md#actorref-与-actorcontext) 和[强类型方法](../protocol.md#actor-调用接口生成)。当前 DI 的 `Inject` 调用目标的 `Constructor`。

## 工厂的两层函数

```go
type Actor interface {
	Receive(msg any)
}

type ActorPtr[A, D any] interface {
	*A
	Actor
	Init(id string, deps *D) error
}

type Resolver interface {
	Fill(dst any) error
}

type Factory func(id string) (Actor, error)
type Registration func(Resolver) (Factory, error)

func Register[A, D any, P ActorPtr[A, D]]() Registration {
	return func(r Resolver) (Factory, error) {
		deps := new(D)
		if err := r.Fill(deps); err != nil {
			return nil, err
		}
		return func(id string) (Actor, error) {
			a := P(new(A))
			if err := a.Init(id, deps); err != nil {
				return nil, err
			}
			return a, nil
		}, nil
	}
}
```

- `A` 和 `D` 分别传结构体类型，例如 `PlayerActor` 和 `PlayerDeps`。第三个参数 `P` 只能是 `*A`，还必须实现 `Receive` 与使用正确依赖类型的 `Init`。Go 可以推导出 `P`，业务侧只写两个类型参数。参见 [Go 官方的泛型指针约束示例](https://go.dev/blog/generic-interfaces)。
- 外层函数负责 `new(D)` 和 `Fill`。内层函数只捕获 `deps`，没有保存容器。`P(new(A))` 把新建的指针转换为受约束的指针类型。编译器可以检查方法签名，调用无需 `reflect.Value.Call`。
- 多种 Actor 通过相同的 `Factory` 函数类型存入一个表。使用接口或函数值仍有普通调用成本，无反射不等于零分配。
- 业务侧使用指针接收者初始化。Go 允许值接收者的方法也出现在指针的方法集中，所以仍要测试初始化后的实际字段值。

## 自动注入的范围

```go
type PlayerStore interface{ Load(id string) error }
type PlayerDeps struct{ Store PlayerStore }
type PlayerActor struct {
	id   string
	deps *PlayerDeps
}

func (p *PlayerActor) Init(id string, deps *PlayerDeps) error {
	if id == "" {
		return errors.New("empty player id")
	}
	p.id, p.deps = id, deps
	return nil
}
func (p *PlayerActor) Receive(msg any) {}
```

建议将 `PlayerDeps` 的导出字段视为必需依赖。启动期按字段的声明类型查找唯一绑定，例如将 `PlayerStore` 接口显式绑定到 MongoDB 存储实现。先检查缺失、重复和依赖环，再构造共享实例并写入字段。字段名用于错误定位，例如 `player → PlayerDeps.Store → PlayerStore 未绑定`。不按字段名猜实现。

同一工厂的 Actor 共享只读的依赖集合，里面的服务须支持并发使用。角色 ID、背包、定时器和激活上下文属于单个实例。示例用 `id string` 简化上下文。若按区服切换存储，可注入强类型的存储选择器，按区服取对应实例，避免每次创建玩家时重新解析整张依赖图。

**无反射的保证范围**是框架的工厂创建路径。反射仅在启动期的 `Fill` 中使用。业务实现、日志或第三方库内部仍可能使用反射。建议将反射代码放在 `framework/di`，Actor 包只依赖启动期的窄接口，运行时不持有容器。若开放动态注册，需要另行设计重新装配流程。

## 验证结果

使用 Go 1.26.1、Windows amd64、Intel i7-11700 测试。三次运行的耗时取中位数。各组均创建同样的简化 PlayerActor，接收同样的 ID，共享已构造的依赖。反射对照组提前缓存了函数的 `reflect.Value`。

| 创建方式 | ns/op | B/op | allocs/op |
| --- | ---: | ---: | ---: |
| 手写工厂 | 29.07 | 24 | 1 |
| 泛型工厂 | 31.23 | 24 | 1 |
| 逐次反射调用 | 372.4 | 120 | 5 |

这组结果仅覆盖构造、简单初始化及返回接口。未计入路由、邮箱、数据库、调度、业务逻辑和启动装配成本，不能据此推算整服吞吐。工厂只负责创建新对象，重复使用同一 ID 的测试不代表实际运行时会反复激活同一个玩家。

- 清空容器绑定后再调用工厂一万次，`Fill` 计数仍为 1。两个玩家的实例不同，依赖指针相同。缺失绑定和初始化失败也按预期返回错误。
- 单独把注册改成 `Register[PlayerActor, WrongDeps]()`，并定义 `type WrongDeps struct{}`，编译器因 `Init` 参数不匹配拒绝编译。
- 测试用 `testDI` 只模拟已绑定依赖的字段填充，不包含完整依赖图、资源管理或集群逻辑。

<details>
<summary>展开可复现的独立测试代码</summary>

保存为临时文件 `factory_test.go`。运行 `go test -v -bench=Spawn -benchmem -benchtime=300ms -count=3 factory_test.go`。

```go
package factory

import (
	"errors"
	"reflect"
	"testing"
)

type Actor interface {
	Receive(msg any)
}

type ActorPtr[A, D any] interface {
	*A
	Actor
	Init(id string, deps *D) error
}

type Resolver interface {
	Fill(dst any) error
}

type Factory func(id string) (Actor, error)
type Registration func(Resolver) (Factory, error)

func Register[A, D any, P ActorPtr[A, D]]() Registration {
	return func(r Resolver) (Factory, error) {
		deps := new(D)
		if err := r.Fill(deps); err != nil {
			return nil, err
		}
		return func(id string) (Actor, error) {
			a := P(new(A))
			if err := a.Init(id, deps); err != nil {
				return nil, err
			}
			return a, nil
		}, nil
	}
}

type PlayerStore interface{ Load(id string) error }
type PlayerDeps struct{ Store PlayerStore }
type PlayerActor struct {
	id   string
	deps *PlayerDeps
}

func (p *PlayerActor) Init(id string, deps *PlayerDeps) error {
	if id == "" {
		return errors.New("empty player id")
	}
	p.id, p.deps = id, deps
	return nil
}
func (p *PlayerActor) Receive(msg any) {}

type mockStore struct{}

func (*mockStore) Load(string) error { return nil }

type testDI struct {
	fills  int
	values map[reflect.Type]reflect.Value
}

func (c *testDI) Fill(dst any) error {
	c.fills++
	v := reflect.ValueOf(dst).Elem()
	for i := 0; i < v.NumField(); i++ {
		f := v.Field(i)
		x, ok := c.values[f.Type()]
		if !ok || !f.CanSet() || !x.Type().AssignableTo(f.Type()) {
			return errors.New("missing or invalid " + v.Type().Field(i).Name)
		}
		f.Set(x)
	}
	return nil
}
func newDI() *testDI {
	return &testDI{values: map[reflect.Type]reflect.Value{
		reflect.TypeFor[PlayerStore](): reflect.ValueOf(&mockStore{}),
	}}
}

func TestFactory(t *testing.T) {
	reg := Register[PlayerActor, PlayerDeps]()
	if f, err := reg(&testDI{}); err == nil || f != nil {
		t.Fatal("missing dependency accepted")
	}
	c := newDI()
	f, err := reg(c)
	if err != nil {
		t.Fatal(err)
	}
	c.values = nil
	a, e := f("1")
	b, g := f("2")
	if e != nil || g != nil {
		t.Fatal(e, g)
	}
	x, y := a.(*PlayerActor), b.(*PlayerActor)
	if x == y || x.id != "1" || y.id != "2" || x.deps != y.deps || x.deps.Store == nil {
		t.Fatal("state or dependencies incorrect")
	}
	if a, err := f(""); a != nil || err == nil {
		t.Fatal("init error lost")
	}
	for i := 0; i < 10000; i++ {
		if _, err := f("3"); err != nil {
			t.Fatal(err)
		}
	}
	if c.fills != 1 {
		t.Fatal(c.fills)
	}
	t.Log("two type arguments, one Fill, independent actors, shared deps, missing binding and init failure checked")
}

var sink Actor

func BenchmarkSpawn(b *testing.B) {
	generic, err := Register[PlayerActor, PlayerDeps]()(newDI())
	if err != nil {
		b.Fatal(err)
	}
	deps := &PlayerDeps{Store: &mockStore{}}
	manual := Factory(func(id string) (Actor, error) {
		a := new(PlayerActor)
		if err := a.Init(id, deps); err != nil {
			return nil, err
		}
		return a, nil
	})
	call := reflect.ValueOf(manual)
	reflected := Factory(func(id string) (Actor, error) {
		out := call.Call([]reflect.Value{reflect.ValueOf(id)})
		if !out[1].IsNil() {
			return nil, out[1].Interface().(error)
		}
		return out[0].Interface().(Actor), nil
	})
	for _, tc := range []struct {
		name string
		f    Factory
	}{{"Manual", manual}, {"Generic", generic}, {"ReflectCall", reflected}} {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				x, e := tc.f("p1")
				if e != nil {
					b.Fatal(e)
				}
				sink = x
			}
		})
	}
}
```

</details>
