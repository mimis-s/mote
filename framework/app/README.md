# App 组件启停

[节点运行全图](../../README.md) · [DI 使用指南](../di/README.md) · [游戏节点启停草案](../../docs/server/startup.md)

`Application` 管理一个节点。它让依赖先启动、后停止。例如玩家服务依赖数据库，玩家服务会在数据库可用后启动，在数据库关闭前停止。

## 启动方式

- **进程托管**　`a := app.New(node)` 后调用 `a.Run(ctx)`。它会构建节点、启动组件并阻塞等待。取消运行上下文或从外部停止应用后返回。`Run` 只能调用一次。
- **手动控制**　`a.Start(ctx)` 成功后可以工作。`a.StopService(ctx, "player")` 只停玩家服务，`a.Stop(ctx)` 停止剩余服务和节点。应用接管后统一通过应用关闭。

`a.Ready()` 返回的通道在全部启动成功后关闭。启动失败时通道保持打开，异步启动的调用方也要监听 `Run` 的返回错误。已停止的应用不能重启。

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
| 正常停服 | 拒绝新请求，等 `Inject` 和 `Use` 返回，先逆序执行所有 `Drain`，再逆序执行所有 `Stop` | 排空在途任务，退出工作循环并释放自有资源 |
| 一次性组件 | `Init → Start → 回调 → Drain → Stop` | 回调报错或 panic 时仍清理，panic 清理后继续传播 |
| 资源关闭 | 最后由 DI 逆序释放普通 `io.Closer` | 应用已接管的组件只走 `Stop`，避免重复关闭 |

## 失败时谁负责清理

- 构建失败由 DI 回收之前构造的对象。构造器自行清理自己的半成品。
- `Init` 失败由当前组件清理半成品。只要 `Init` 成功，应用就负责调用 `Stop`，包括当前组件的 `Start` 失败或启动被取消的情况。
- 启动回滚跳过 `Drain`。清理过程中遇到错误或钩子 panic 会继续处理其他组件，最终合并错误。
- `Stop` 在启动期间会请求取消启动。若等待在途注入或回调超时，组件和依赖仍保留，使用新的上下文再次停止即可。

`StartTimeout`、`StopTimeout` 默认各 30 秒，在启动前设置。`Run` 停服、启动回滚和一次性清理使用独立的超时上下文。手动 `Stop` 与 `StopService` 使用传入的上下文。组件应主动响应取消，`Close()` 需自行限制阻塞时间。

## 源码导航

| 文件 | 负责什么 | 测试 |
| --- | --- | --- |
| [application.go](application.go) | 运行、就绪、启停互斥和服务隔离 | [应用流程](application_test.go) |
| [component.go](component.go) | 接管组件、执行钩子、排空和回滚 | [组件顺序与一次性回调](component_test.go) |
