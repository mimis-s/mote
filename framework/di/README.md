# DI 容器

[节点运行全图](../../README.md) · [应用启停](../app/README.md) · [设计问答](../../docs/server/summary.md)

## DI 框架图

`Add` 记录依赖声明，`Build` 排出构造顺序，全部构造成功后才发布快照。图中蓝线表示两个服务共享同一个 `Clock`，绿线展示玩家服务的三种使用方式。

[![DI 框架图，展示依赖登记与构建、节点和服务的实例归属、三种运行时入口及关闭顺序](di-graph.svg)](di-graph.svg)

[查看 SVG 原图](di-graph.svg) · [源码导航](#源码导航)

## 设计优势

| 优势 | 实际收益 |
| --- | --- |
| 启服前发现依赖错误 | `Build` 在调用任何构造器前检查所有服务的缺失依赖、重复注册和循环依赖。即使只有世界服务漏配，也能在玩家服务打开连接前发现。 |
| 共享资源，隔离服务配置 | 多个服务可以共用节点连接池。玩家服务单独覆盖日志实现，不会改变世界服务或节点连接池使用的日志。 |
| 并发读取无锁 | `Resolve` 直接查只读快照。多个协程获取共享实例时无需争用容器锁，也无需重新解析依赖图。 |
| 重复创建时复用构造参数 | `Use` 每次创建独立任务，但共享依赖已在构建时绑定。`Inject` 也会按作用域缓存同类型对象的注入计划。 |
| 失败时自动清理 | 构建中途失败会逆序释放已创建的资源。一次性任务即使报错或触发 panic，`Use` 也会执行清理。 |

## 一份节点依赖，每个服务一份缓存

下面的程序可独立运行。两个服务共享同一个时钟，玩家缓存和世界缓存各自独立。

```go
package main

import (
    "fmt"
    "log"

    "github.com/mimis-s/mote/framework/di"
)

type Clock struct{ Tick int64 }
type Cache struct{ clock *Clock }

func (c *Cache) Constructor(clock *Clock) { c.clock = clock }

func main() {
    node := di.NewNode()
    player, world := node.Service("player"), node.Service("world")
    must(node.Add(di.Single[*Clock]()))
    must(player.Add(di.Scoped[*Cache]()))
    must(world.Add(di.Scoped[*Cache]()))
    must(node.Build())

    a, err := di.Resolve[*Cache](player)
    must(err)
    b, err := di.Resolve[*Cache](world)
    must(err)
    fmt.Println(a == b, a.clock == b.clock) // false true
    must(node.Close())
}

func must(err error) {
    if err != nil { log.Fatal(err) }
}
```

## 注册时怎么选

| 需求 | 登记方式 | 归属 |
| --- | --- | --- |
| 共享全节点的对象 | `Single[*T]()` 或 `SingleProvide(ctor)` | 只能在节点登记 |
| 每个服务各有一份 | `Scoped[*T]()` 或 `ScopeProvide(ctor)` | 只能在服务登记 |
| 每次使用都创建 | `Transient[*T]()` 或 `TransientProvide(ctor)` | 节点或服务登记，每次回调独享 |
| 用普通工厂组装对象 | `Provide(ctor)` | 当前作用域缓存，跳过组件钩子 |
| 借用外部对象 | `Supply(value)` | 按声明类型登记，调用方释放 |
| 给已有绑定增加接口名 | `Bind[I, *T]()` | 必须另行登记 `*T`，两者共享一个实例 |

直接登记的类型必须是结构体指针。`Constructor` 可省略，声明时使用指针接收者，返回空或 `error`。工厂对象的 `Constructor` 返回 `(T, error)`。两种方式共用参数规则。

- 多个固定形参按完整类型查找。只有一个结构体形参时，按导出字段逐个注入。可变参数不受支持。
- 同层同类型重复登记会报错。服务先查本地，再查节点。依赖按**提供者的登记位置**解析。玩家服务覆盖日志后，节点连接池仍用节点日志。
- 服务想包装被覆盖的同类型对象时，用 `di.Parent[T]` 的 `Value` 读取节点原值。直接依赖自身会形成环。[覆盖示例与校验](build_test.go)
- 构造器参数 `di.Optional[T]` 在未登记依赖时提供零值，已登记时通过 `Value` 获取实例。构造失败、循环依赖和注入一次性对象仍会报错。RPC 用它支持无配置文件启动。

## 构建后怎么用

| 调用 | 行为 |
| --- | --- |
| `di.Resolve[*Cache](player)` | 无锁读取共享实例。关闭时替换快照，已交给调用方的引用须在关闭前用完 |
| `di.Inject(player, &job)` | 对外部结构体指针调用一次 `Constructor`。按作用域缓存注入计划，目标不进入容器 |
| `di.Use(ctx, player, func(t *Task) error { … })` | 每次新建。回调报错或 panic 也会清理。禁止把实例带出回调 |

`Inject` 的目标必须有合法的 `Constructor`。一次性对象只允许通过 `Use` 获取，不能直接注入。`Build` 预先绑定一次性构造器的共享依赖，`Inject` 和 `Use` 执行构造方法时仍使用反射。

**只用 DI** 时，串行注册并调用 `node.Build()`，成功后允许并发读取。所有作用域先校验、后构造，失败时逆序释放已构造资源，不发布部分结果。`Close()` 等待注入和回调结束，再逆序关闭容器拥有的 `io.Closer`。不要在回调中同步关闭自己的作用域。

**接入 App** 时，注册后调用 `app.New(node).Run(ctx)`。应用接管组件，统一处理启停和关闭。等应用就绪后再使用 `Inject` 和 `Use`。[组件与普通对象如何分工](../app/README.md)

## 源码导航

| 文件 | 负责什么 | 测试 |
| --- | --- | --- |
| [container.go](container.go) | 登记、类型绑定、只读快照和 Resolve | [注册与读取](container_test.go) |
| [build.go](build.go) | 作用域校验、依赖排序、构造和发布 | [继承与依赖图](build_test.go) |
| [constructor.go](constructor.go) | 解析 Constructor、绑定参数、执行 Inject | [构造与注入](constructor_test.go) |
| [scope.go](scope.go) | Use、对象归属、关闭等待和资源回收 | [关闭与并发](scope_test.go) |

[性能基准](benchmark_test.go)可在仓库根目录用 `go test ./framework/di -run '^$' -bench BenchmarkDI -benchmem -cpu=8` 复跑。
