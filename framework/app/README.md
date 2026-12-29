# App 节点构建与组件启停

[节点运行全图](../../README.md) · [DI 使用指南](../di/README.md) · [Config 启动配置](../config/README.md) · [游戏节点启停草案](../../docs/server/startup.md)

`app.Builder` 负责构建节点，`Application` 负责启停。应用让依赖先启动、后停止。例如玩家服务依赖数据库，玩家服务会在数据库可用后启动，在数据库关闭前停止。

## App 架构图

[![从 main.go 配置 Builder、构建 DI 容器，到 Application 启动、就绪、停服或回滚的流程](app-lifecycle.svg)](app-lifecycle.svg)

[查看 SVG 原图](app-lifecycle.svg) · [构建示例](#用-builder-构建节点) · [服务选择](#注册和选择服务) · [配置继承](../config/README.md#配置放在哪一层) · [失败处理](#失败时谁负责清理)

## 用 Builder 构建节点

```go
func run(ctx context.Context) error {
    a, err := app.NewBuilder().
        WithMode(app.Standalone).
        Add(di.Single[*Server]()).
        Build()
    if err != nil {
        return err
    }
    return a.Run(ctx)
}
```

示例中的 `Server` 是业务自定义的组件。构造方法可直接接收 `app.Mode`。默认模式为 `app.Standalone`，也可指定 `app.Cluster` 并选择服务。

节点可接入一个 [Registry](../registry/README.md)。若根容器中有多个实现 `app.Directory` 的受管组件，应用会在第一个 `Init` 前拒绝启动。全部组件启动成功后才发布已启用的服务，发布失败会回滚。停服先关闭目标作用域的入口，再更新目录、等待在途任务并释放资源。

- `Add` 可分批追加节点依赖，沿用 [DI 注册规则](../di/README.md#注册时怎么选)。模式由 Builder 自动提供，重复登记会报错。
- `Build` 校验依赖、构造共享对象，成功后返回尚未启动的应用。决定放弃启动时调用 `a.Stop(ctx)` 释放资源，此时不会执行组件钩子。
- 同一 Builder 可多次构建，每次使用新容器。`NewBuilderFromArgs` 加载的配置也按节点隔离。通过 `di.Supply` 传入的外部实例仍由调用方共享和管理。

## 注册和选择服务

`Service` 把一组依赖归到同一个名字下，方便按节点部署、按服务停服。它只参与构建，实际启停由作用域内的组件负责。

```go
type PlayerService struct{}

func (PlayerService) Name() string { return "player" }

func (PlayerService) Register(scope *di.Container) error {
    return scope.Add(di.Scoped[*PlayerStore]())
}

func buildPlayerNode() (*app.Application, error) {
    return app.NewBuilder().
        WithMode(app.Cluster).
        Add(di.Single[*MongoPool]()).
        AddService(PlayerService{}, WorldService{}).
        WithServices("player").
        Build()
}
```

示例中的 `MongoPool`、`PlayerStore` 和 `WorldService` 由业务实现。`PlayerStore.Constructor` 可以直接接收节点共享的 `*MongoPool`。`world` 未选中，应用不会调用它的 `Register`，也不会为它创建作用域。

- `AddService` 可分批登记可用服务。名称必须唯一、非空，不能包含逗号或首尾空白。
- 服务可选实现 `Declare() (app.Declaration, error)`。清单校验后，Builder 在创建任何服务作用域之前收集全量声明，每次构建只调用一次。这里仅描述服务，不做 I/O 或构造依赖。节点组件可通过 `app.Declarations.Range` 读取静态信息。
- 仅启用的服务会依次执行 `Service.Register` 和声明携带的装配函数，两者共享同一个 Scope。[Actor 服务示例](../actor/README.md#注册与激活) 展示了如何在 Gateway 查到 Player 的路由，同时只在 Player 节点装配工厂。
- `WithServices` 每次替换启用清单。单点省略时启用全部，集群必须指定。显式空清单、重复选择或未知名称都会在调用任何 `Register` 前报错。
- `Build` 按 `AddService` 顺序为选中的服务创建独立作用域并调用 `Register`，清单顺序不影响启动顺序。服务可覆盖节点的同类型依赖，其他服务仍使用节点默认值。
- `Register` 只声明依赖。登记失败时，`Build` 返回服务名和原始错误，此时尚未执行构造方法。`Name` 或 `Register` 发生 panic 也会返回构建错误，分别用登记序号或服务名定位。

### 从部署参数启动

入口先调用 `NewBuilderFromArgs`，再登记公共配置和可选服务。下面的入口接收 `--config local.yaml --mode cluster --services player` 时只启用玩家服务。

```go
func runNode(ctx context.Context, args []string) error {
    b, err := app.NewBuilderFromArgs(args)
    if err != nil {
        return err
    }
    a, err := b.Add(di.SingleProvide(config.Section[NodeConfig]("node"))).
        AddService(PlayerService{}, WorldService{}).Build()
    if err != nil {
        return err
    }
    return a.Run(ctx)
}
```

这里的 `NodeConfig` 只登记一次。服务内组件可直接接收 `*config.Live[NodeConfig]`，通过 `Get()` 获取当前值。只有玩家服务需要的配置放在 `PlayerService.Register` 内。参见[配置作用域与热更新示例](../config/README.md#配置放在哪一层)。

## 启动方式

- **进程入口**　在 `Build()` 成功后调用 `return a.RunWithSignals(ctx)`。它在启动前订阅 `os.Interrupt` 和 `SIGTERM`，运行期间收到信号或父上下文取消时，按已有流程撤下目录、排空、停止并释放资源。启动过程中被取消则执行启动回滚。函数返回时解除信号订阅。
- **自行托管信号**　使用 `a.Run(ctx)`，由调用方取消上下文或从外部停止应用。两个入口共用同一次运行机会，每个应用只调用其中一个。
- **已有容器**　仍可通过 `app.New(node)` 接入。此时由 `Start` 或 `Run` 触发 DI 构建，启动前容器归调用方管理。
- **手动控制**　`a.Start(ctx)` 成功后可以工作。`a.StopService(ctx, "player")` 只停玩家服务，`a.Stop(ctx)` 停止剩余服务和节点。应用接管后统一通过应用关闭。

`a.Ready()` 返回的通道在全部组件启动且目录发布成功后关闭。Builder 将同一通道以 `app.ReadySignal` 注入容器。组件应在后台等待该信号，同时监听自身关闭信号。不要在 `Start` 或 `BeforePublish` 内同步等待就绪。启动失败时通道保持打开，异步启动的调用方也要监听 `Run` 的返回错误。已停止的应用不能重启。

`a.IsReady()` 查询节点当前是否接收流量。节点启动、发布成功后返回 true，整节点开始停服或收到节点身份丢失、入口异常通知后返回 false。单独停止一个 Service 不影响该状态。Builder 将 `app.Readiness` 注入节点容器，[Management 插件](../../plugins/management/README.md) 通过该接口提供 `/readyz`。

节点级组件可实现 `BeforePublisher`。应用在所有组件的 `Start` 完成后、目录发布前调用 `BeforePublish(ctx, fail)`。[Actor gRPC 入口](../actor/README.md#grpc-服务自动注册)在这里绑定监听端口。同步返回错误会回滚已启动的组件，运行期间遇到不可恢复的入口故障时调用 `fail(err)`，应用会撤下服务并停服。

## 哪些对象会执行钩子

通过 `Single`、`Scoped`、`Transient` 或对应工厂登记的对象，如果实现了 [Component](component.go)，由应用接管。普通对象无需实现空方法。

```go
type Component interface {
    Init(context.Context) error
    Start(context.Context) error
    Stop(context.Context) error
}

// 可选。需要先处理完在途任务的组件再实现它。
type Drainer interface {
    Drain(context.Context) error
}
```

| 阶段 | 实际顺序 | 组件的责任 |
| --- | --- | --- |
| 启动 | 节点先于服务，服务按创建顺序。每个作用域按依赖顺序逐个执行 `Init → Start` | 在 `Init` 获取资源，在 `Start` 启动工作并确认可用 |
| 正常停服 | 逆序 `Seal`，关闭 DI 准入，撤下目录，等 `Inject` 和 `Use` 返回，再分阶段逆序执行 `Quiesce → Drain → Stop` | 排空在途任务，退出工作循环并释放自有资源 |
| 一次性组件 | `Init → Start → 回调 → Drain → Stop` | 回调报错或 panic 时仍清理，panic 清理后继续传播 |
| 资源关闭 | 最后由 DI 逆序释放普通 `io.Closer` | 已初始化的组件只走 `Stop`，避免重复关闭 |

## 失败时谁负责清理

- 构建失败由 DI 回收之前构造的对象。构造器自行清理自己的半成品。
- 尚未调用 `Init` 的组件若实现了 `io.Closer`，应用会调用 `Close` 释放构造时取得的资源。`Init` 失败由当前组件清理半成品。只要 `Init` 成功，应用就负责调用 `Stop`，包括当前组件的 `Start` 失败或启动被取消的情况。
- 需要立即拒绝新请求的共享组件可实现 `app.Sealer`。应用在任何等待之前调用 `Seal()`，它应并发安全、幂等且不阻塞。耗时的等待放在 `Quiesce(ctx)`。
- 实现 `app.Quiescer` 的共享组件在关闭依赖前等待在途任务。其 `Quiesce(ctx)` 超时或失败会保留作用域，重试 `Stop` 或 `StopService` 时再次调用，组件应保证幂等。[ActorRuntime](../actor/README.md#请求分发) 使用此机制保护仍在执行的 Actor。
- 启动回滚也执行 `Seal` 和 `Quiesce`，跳过业务 `Drain`。等待超时后可以用新上下文重试 `Stop`。进入 `Drain` 和 `Stop` 阶段后，遇到错误或钩子 panic 会继续处理其他组件，最终合并错误。
- `Stop` 在启动期间会请求取消启动。若等待在途注入或回调超时，组件和依赖仍保留，使用新的上下文再次停止即可。
- 节点永久失去租约时，应用自动停服。若等待在途回调超时，`Run` 返回的错误同时包含失权原因和 `context.DeadlineExceeded`，回调结束后可再次调用 `Stop`。

`StartTimeout`、`StopTimeout` 默认各 30 秒，在启动前设置。`Run` 停服、启动回滚和一次性清理使用独立的超时上下文。手动 `Stop` 与 `StopService` 使用传入的上下文。组件应主动响应取消，`Close()` 需自行限制阻塞时间。

## 源码导航

| 文件 | 负责什么 | 测试 |
| --- | --- | --- |
| [builder.go](builder.go) | 运行模式、节点依赖登记与构建 | [构建与资源回收](builder_test.go) |
| [config.go](config.go) | 启动参数、环境变量与配置快照登记 | [按服务注入配置](config_test.go) |
| [service.go](service.go) | 服务登记、按名称选择与作用域创建 | [服务隔离与回滚](service_test.go) |
| [application.go](application.go) | 运行、就绪、启停互斥和服务隔离 | [应用流程](application_test.go) |
| [component.go](component.go) | 接管组件、执行钩子、排空和回滚 | [组件顺序与一次性回调](component_test.go) |
