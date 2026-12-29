# Tracing · 框架接口

框架负责 Actor、RPC 和 MQ 埋点、追踪粒度、强制采样标记及日志关联。这里仅依赖 OpenTelemetry API。采样器、导出器、后台队列和关闭逻辑由 [OpenTelemetry 插件](../../plugins/oteltracing/README.md) 管理。

## 启用方式

```go
// 在 builder.Build() 前选择所需插件，两个调用互相独立。
oteltracing.Register(builder, oteltracing.Config{})
prommetrics.Register(builder, prommetrics.Config{})
```

YAML 的 `tracing` 和 `metrics` 段只配置已注册的插件。节点根容器各登记一次，所有 Service 继承同一套实例。未登记时，框架组件通过 `di.Optional` 获得空值，跳过相应操作。配置无效、重复注册、依赖成环仍会使构建失败。

| 消费方 | 注入接口 | 默认提供方 |
| --- | --- | --- |
| ActorRuntime、RPC ClientCache、MQ | `tracing.Provider` | `oteltracing.Provider` |
| ActorRuntime | `actor.DispatchObserver` | [Prometheus 插件](../../plugins/prommetrics/README.md)的共享指标对象 |
| RPC ClientCache | `rpc.ResultObserver` | 同一指标对象 |

Logger 从传给 `InfoContext` 等方法的上下文读取有效 Span 身份，无需依赖导出器。指标插件从 Logger、Registry、RPC、MQ 和 ActorRuntime 读取本地快照。单独停止某个 Service 不会关闭其他服务正在使用的插件。

## 自定义追踪实现

- 实现 `tracing.Provider`，嵌入标准 `trace.Tracer`，提供 `Level()` 和 `Propagator()`。粒度在节点构建时确定，传播器必须支持并发，只写入本插件的追踪字段。
- 用 `di.SingleProvide` 登记工厂，再用 `di.Bind[tracing.Provider, *MyProvider]()` 指向同一实例。若生命周期由外部管理，可直接用 `di.Supply[tracing.Provider](provider)`。不要同时注册两个实现。
- 业务手动创建 Span 时可以注入 `tracing.Provider` 调用 `Start`，再用 `tracing.Finish` 结束。插件可选的业务组件使用 `di.Optional[tracing.Provider]`，先判断 `Value` 是否为空。
- 业务调用 `tracing.ForceSample(ctx)` 标记当前分支。替换采样器时通过 `tracing.IsForced(ctx)` 读取标记，后续链路通过传播器继承采样决定。
- 通过 DI 创建的插件可实现 `Close() error`，在依赖它的组件释放后完成刷盘。不要持有某个 Service 的作用域或 Actor 调用帧。

[从原注册方式迁移](../../plugins/oteltracing/README.md#启动) · [四种组合验证](../../plugins/prommetrics/metrics_test.go)
