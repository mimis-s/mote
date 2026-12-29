# Metrics · Prometheus

[节点启停](../../framework/app/README.md) · [日志看板与 PromQL](../../framework/logger/README.md) · [Tracing](../oteltracing/README.md)

在节点 Builder 上调用一次即可。单点和集群共用同一套接入方式，未注册时不创建监听器、采集器或耗时直方图。

```go
// github.com/mimis-s/mote/plugins/prommetrics
prommetrics.Register(builder, prommetrics.Config{})
```

原 `framework/metrics` 的注册入口、Config 和 Server 已迁移到 `plugins/prommetrics`。单独配置 YAML 不会自动启用插件。

同时注册 [Management 插件](../management/README.md) 时，`/metrics` 和探针共用 `management.listen`，忽略 `metrics.listen` 和 `prommetrics.Config.Listen`。注册顺序不限，两个插件的 `Addr()` 返回同一地址。

DI 把一个节点级指标对象绑定给 `actor.DispatchObserver` 和 `rpc.ResultObserver`。组件只依赖观察接口。采集服务单独依赖指标对象和可用的快照来源，避免循环依赖。HTTP 端点在 Application 的 `BeforePublish` 阶段开放，在 `Stop` 阶段关闭。

单独使用 Prometheus 时默认监听 `127.0.0.1:9091`，使用 `GET /metrics` 抓取。启动后在本机执行 `curl http://127.0.0.1:9091/metrics`。应用已加载配置文件时，`metrics.listen` 优先于代码参数，修改后重启生效。

```yaml
metrics:
  listen: "0.0.0.0:9091"
```

上例适合需要跨 Pod 抓取的部署。端点不含鉴权，配置网络策略只允许监控服务访问。端口冲突会在节点发布前触发启动回滚。测试可配置 `127.0.0.1:0`，应用就绪后通过注入的 `*prommetrics.Server` 调用 `Addr()` 获取实际地址。

## 采集范围

每个节点使用独立的 Prometheus Registry。默认采集 Go 运行时、进程和已接入组件的数据。抓取只读取本地快照，不查询 Redis、注册中心后端或 NATS。每次最多并发处理 4 个抓取请求。

| 来源 | 主要指标 | 统计范围 |
| --- | --- | --- |
| Logger | `mote_logger_queue_size`、`mote_logger_dropped_total{level}`、`mote_logger_written_total` | 节点共享日志实例，完整列表见日志看板 |
| Actor | `mote_actor_active`、`mote_actor_pending`、`mote_actor_rejected_total`、`mote_actor_concurrency_limit`、`mote_actor_pending_limit` | 按 service 读取 Limiter。单独停服后移除该服务的实时快照 |
| Actor 调用 | `mote_actor_dispatch_duration_seconds{service,kind,result}` | 进入执行组到返回，含准入、排队和执行。组内直接调用计入父请求。结果为 ok、busy、panic、error |
| RPC | `mote_rpc_client_calls_total{method,stage,result}`、`mote_rpc_client_duration_seconds{method}` | DI 注册的 ClientCache。每次远端尝试或长流结束时记录，保留原有 Policy.Observe 回调 |
| RPC 状态 | `mote_rpc_cached_targets`、`mote_rpc_in_flight`、`mote_rpc_breakers_open`、`mote_rpc_breakers_half_open` | 当前连接缓存中目标、在途一元请求和熔断器数量 |
| MQ | `mote_mq_published_total`、`mote_mq_handled_total`、`mote_mq_failed_total`、`mote_mq_retried_total`、`mote_mq_dead_total`、`mote_mq_in_flight` | 节点实际处理次数，失败后重投成功会分别计数 |
| Registry | `mote_registry_lease_valid`、`mote_registry_lease_remaining_seconds`、`mote_registry_renew_errors_total`、`mote_registry_cached_nodes`、`mote_registry_sync_errors_total` | 节点租约及服务发现。单点不需要续租，剩余时间为 0 |

RPC 的 stage 分为 `completed`、`not_executed`、`unknown`，代表投递结果。业务是否成功由 result 判断。ClientCache 切换目标后 RPC 耗时和调用次数仍按方法累计。手动调用 `rpc.Dial` 时可将注入的 `rpc.ResultObserver` 的 `ObserveRPC` 赋给 `Policy.Observe`。

## 常用 PromQL

按服务和 Actor 类型观察最近五分钟的 P99 毫秒耗时。

```promql
1000 * histogram_quantile(0.99,
  sum by (le, service, kind) (rate(mote_actor_dispatch_duration_seconds_bucket[5m]))
)
```

每秒被服务额度拒绝的请求和等待消息数量。

```promql
sum by (service) (rate(mote_actor_rejected_total[1m]))
```

```promql
sum by (service) (mote_actor_pending)
```

按方法观察结果未知的 RPC，检查最近五分钟内转入失败流的事件。

```promql
sum by (method) (rate(mote_rpc_client_calls_total{stage="unknown"}[5m]))
```

```promql
sum(increase(mote_mq_dead_total[5m]))
```

## 业务扩展

通过 DI 注入 `*prommetrics.Server`，在组件初始化时调用 `server.Registry().Register(collector)` 登记业务指标并检查错误。不要按玩家或请求创建采集器。建议只使用固定枚举和服务名做标签，排查单次调用使用链路 ID。
