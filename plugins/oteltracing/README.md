# Tracing · OpenTelemetry

节点使用独立的 TracerProvider。与 [Metrics](../prommetrics/README.md) 可分别启用，未注册时不创建导出器或后台队列。应用不会修改进程的全局追踪器。

## 启动

```go
// github.com/mimis-s/mote/plugins/oteltracing
oteltracing.Register(builder, oteltracing.Config{})
```

旧的 `tracing.Register` 和 `tracing.Config` 已迁移到 `plugins/oteltracing`。业务组件改为注入 [框架接口](../../framework/tracing/README.md) `tracing.Provider`。粒度常量、`ForceSample` 和 `Finish` 仍由 `framework/tracing` 提供，YAML 无需迁移。

插件使用 `SingleProvide` 创建节点实例，`Bind` 将同一个实例暴露为接口。已有外部 OTel 追踪器时，可改用 `builder.Add(di.Supply[tracing.Provider](oteltracing.Wrap(tr, tracing.Group)))`。此时外部调用方负责采样策略、导出和关闭，若需要强制采样，外部采样器也要读取 `tracing.IsForced`。

通过应用配置文件覆盖启动参数。以下示例将数据发送给本机明文 OTLP gRPC 接收端。请先准备接收端，或按下文配置本地文件。

```yaml
tracing:
  service_name: mote-gateway
  endpoint: "127.0.0.1:4317"
  insecure: true
  level: group
  sample_ratio: 0.1
  shutdown_timeout: 5s
```

- 默认服务名为 `mote`，地址为 `127.0.0.1:4317`。默认启用 TLS，使用明文接收端时需显式设置 `insecure: true`。地址格式为主机和端口。
- 根请求默认采样 10%，设为 1 表示全采，0 表示默认不采新根。子请求继承上游采样决定。只在内部可信链路传播追踪信息，项目接入层负责校验外部请求头。
- 每个节点最多排队 2048 个已结束的 Span，批量上限 512，批处理间隔 1 秒。队列满时丢弃追踪数据。收集器暂时不可达时，业务仍可运行，无法保证追踪数据完整。
- DI 在相关服务和组件释放后关闭追踪器，默认留 5 秒导出剩余批次。配置变化需要重启节点。

## 本地 JSONL 文件

本地调试可直接启用文件导出，无需启动收集器。仍需调用 `oteltracing.Register`。

```yaml
tracing:
  service_name: mote-standalone
  trace_file: logs/traces.jsonl
  sample_ratio: 1
  level: full
```

- `trace_file` 非空时只写文件，忽略 OTLP 地址和 TLS 选项。省略或留空时使用 OTLP gRPC。相对路径以进程工作目录为准。自动创建目录，文件无法打开时启动失败。
- 后台批量追加，每行一个 Span。用 `trace_id` 筛选链路，用 `span_id` 和 `parent_span_id` 还原调用树。文件按导出顺序排列，子操作可能先于父操作写入。
- 该文件独立于 Logger，重启会追加，没有自动轮转和清理。不同进程应使用不同文件。自定义属性和事件也会写入，请避免放入令牌或业务原文。

从业务日志复制 TraceID 后，可用 PowerShell 查询本地记录。

```powershell
$traceID = '替换为日志中的 trace_id'
Get-Content ./logs/traces.jsonl -Encoding utf8 | ForEach-Object { ConvertFrom-Json $_ } |
    Where-Object trace_id -eq $traceID | Sort-Object ts |
    Format-Table ts, name, duration_ms, status_code, span_id, parent_span_id
```

## 追踪粒度与采样

`level` 控制记录哪些操作，`sample_ratio` 控制采集多少条根链路。两个选项独立，业务手动调用 `Tracer.Start` 不受粒度限制。

| level | gRPC 和 MQ | 执行组入口 | 同组调用 | 本地事件订阅者 |
| --- | :---: | :---: | :---: | :---: |
| `transport` | ✓ | — | — | — |
| `group`（默认） | ✓ | ✓ | — | — |
| `actor` | ✓ | ✓ | ✓ | — |
| `full` | ✓ | ✓ | ✓ | ✓ |

- 默认的 `group` 适合排查跨组排队和下游耗时。要保留优化前的追踪范围，设置 `level: full` 或在启动时传入 `oteltracing.Config{Level: tracing.Full}`。
- 没有有效父级时，首个追踪入口由 SDK 分配 ID 并采样。未采样链路的后续自动追踪复用父级上下文，跳过创建子 Span，出站仍携带原 TraceID、SpanID 和采样标志。已采样的上游请求即使进入根采样率为 0 的节点，也会继续记录该节点粒度允许的操作。
- `transport` 下纯本地 Actor 请求不会自动创建根 Span。如果一次请求发出多次 RPC 或 MQ，且没有上游上下文，可在业务入口手动开启根 Span，将返回的上下文传给 Runtime，使这些调用共享同一条链路。

## 按请求或事件强制采样

业务决定何时调用 `tracing.ForceSample(ctx)`，框架不读取协议或事件名单。它返回一个新上下文，调用者必须把返回值传给目标操作。以下示例使用通过 `oteltracing.Register` 创建的追踪器。

在 Gateway 进入 Runtime 之前标记，追踪这次请求和下游调用。

```go
if shouldTrace(request) { // 由业务判断
    ctx = tracing.ForceSample(ctx)
}
return runtime.Run(ctx, req, handle)
```

只追踪一次 MQ 发布及其下游时，在发布处传入派生上下文。后续使用原始 `actor.Context` 的其他调用仍沿用原采样决定。

```go
return mq.PublishTargeted(tracing.ForceSample(c), playerID, reward)
```

- 根采样率为 0 也可强制采样。已存在的父链路如果没有采样，则从当前分支开始记录，保留 TraceID 和父 SpanID，无法补录此前操作。起点带有 `mote.trace.forced=true`，已采样链路继续沿用已有决定。
- 下游 gRPC 和 NATS 通过 W3C 采样位继承决定，无需额外标头。标记不会提高 `level`，也不保证队列满时一定导出。
- 返回类型是 `context.Context`，适用于 Runtime 入口、MQ 发布和手动 Span。组内 Actor 调用仍需使用原始 `actor.Context`。要包含这类调用，请在入口标记并选用 `actor` 或 `full`。

## 自动追踪

下面展示一次采样命中且粒度为 `full` 的调用。

```text
actor.dispatch Session
└── /game.Bag/UseItem                  gRPC Client
    └── /game.Bag/UseItem              gRPC Server
        └── actor.dispatch game.Bag
            ├── actor.call Hero         同组调用
            ├── actor.event Task        本地订阅者
            └── mq.publish Reward
                └── mq.consume Reward
                    └── actor.dispatch Session
```

- ActorRuntime 的执行组入口包含排队耗时。同组调用按接收成员建立子 Span。手动调用底层 `actor.Run` 不经过 Runtime。
- 通过 `rpc.RegisterClientCache` 和 `actor.RegisterGRPC` 装配的 gRPC 调用自动接入。手动拨号需要设置 `rpc.Policy.Tracer`，手动建立服务端时在 `rpc.ServerOptions` 后追加 `rpc.TraceServerOptions(tracer)`。受管推送流按整条流统计。
- gRPC 元数据和 NATS 消息头只传播 W3C `traceparent` 与 `tracestate`，不透传 Baggage。Core NATS 和 JetStream 共用传播逻辑，不改变 JSON 信封、去重编号或确认机制。每次重投都从原生产 Span 建立独立消费 Span。
- 自动生成的 Span 不记录业务载荷和错误原文。使用 `log.InfoContext(ctx, ...)` 等带上下文的方法时，Logger 会附加 `trace_id` 和 `span_id`。未采样链路仍可带有效 ID，后端可能没有对应记录。

## RPC 错误定位

客户端一元调用和受管推送流、服务端处理器的 Span 附带以下属性。服务端准入校验先于追踪拦截器，准入拒绝以客户端记录为准。

| 属性 | 说明 |
| --- | --- |
| `mote.rpc.stage` | 投递结果。未执行 `not_executed`、结果明确 `completed`、无法确认 `unknown` |
| `mote.rpc.phase` | 本端到达的步骤。准入 `admission`、准备元数据 `prepare`、一元调用 `invoke`、建流 `stream_open`、流运行 `stream`、推送确认 `ack`、服务端处理 `handler` |
| `mote.rpc.result` | 成功 `ok`，或 `busy`、`closed`、`circuit_open`、`rejected`、`metadata_error`、`timeout`、`canceled`、`ack_timeout`、`invalid_ack`、`application_error`、`rpc_error` |
| `rpc.grpc.status_code` | gRPC 数字状态码。无对应状态的本地错误为 Unknown，取消与超时映射为相应状态码 |

例如，`admission / busy / not_executed` 表示本地准入已拒绝，`invoke / timeout / unknown` 表示等待调用超时，仍可能已经执行。追踪只记录结果，不改变熔断或重试规则。业务处理以 [RPC 投递语义](../../framework/transport/rpc/README.md) 为准。

## 自定义业务 Span

通过 DI 注入 `tracing.Provider`，按标准 OpenTelemetry 方式创建子 Span。

```go
func (s *Store) Save(ctx context.Context) (err error) {
    ctx, span := s.Tracer.Start(ctx, "player.save")
    defer func() { tracing.Finish(span, err) }()
    return s.repo.Save(ctx)
}
```

业务 Span 名使用稳定操作名。标准子上下文可传给数据库等普通调用，Actor 间调用仍传原来的 `actor.Context` 以保留执行权。

## MMO Actor 压测

下表保留插件拆分前的采样优化对比。末尾的复测命令运行当前版本。

[基准代码](../../framework/actor/tracing_test.go) 模拟每个并发用户独享 Session 和 Player，Player 先同组调用 Bag，再跨组调用共享的 Activity 实例池（32 个实例）。每轮完成整个请求，包含三次执行组入口和一次同组调用。没有本地事件，所以这里的 `actor` 和 `full` 记录相同的操作。

在 1% 采样率、相同追踪范围下，16 路并发吞吐从 38.36 万升至 80.45 万请求/秒，每请求分配从 1921 B 降至 216 B。主要收益来自未采样请求复用上下文。已采样请求也会复用注册时准备好的名称和属性。默认 `group` 进一步省去 Bag 的子 Span。

| 版本 | 粒度 | 采样率 | 单路 ns/请求 | B/请求 | 分配次数 | 16 路万请求/秒 | B/请求 | 分配次数 |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 优化前 | 关闭 | — | 4712 | 48 | 2 | 102.17 | 48 | 1 |
| 优化前 | 完整 | 0% | 7868 | 1896 | 30 | 38.62 | 1902 | 30 |
| 优化前 | 完整 | 1% | 8463 | 1915 | 30 | 38.36 | 1921 | 30 |
| 优化前 | 完整 | 100% | 10385 | 3816 | 38 | 32.49 | 3825 | 38 |
| 优化后 | 关闭 | — | 4754 | 48 | 2 | 99.90 | 48 | 1 |
| 优化后 | full | 0% | 5742 | 192 | 4 | 89.21 | 192 | 4 |
| 优化后 | full | 1% | 5798 | 216 | 4 | 80.45 | 216 | 4 |
| 优化后 | full | 100% | 9248 | 2544 | 18 | 36.98 | 2550 | 18 |
| 优化后 | group | 0% | 5177 | 192 | 4 | 85.11 | 192 | 4 |
| 优化后 | group | 1% | 5385 | 209 | 4 | 84.53 | 209 | 4 |
| 优化后 | group | 100% | 8616 | 1920 | 14 | 45.45 | 1924 | 14 |
| 优化后 | transport | 100% | 4511 | 48 | 2 | 98.33 | 48 | 1 |
| 优化后 | actor | 100% | 9184 | 2544 | 18 | 36.94 | 2550 | 18 |

Windows amd64，i7-11700，Go 1.27.3，OpenTelemetry SDK 1.20.0。优化前后交替运行各 5 轮，每项 400 ms，取各指标中位数。16 路吞吐由并行基准的 ns/op 换算。字节数是累计堆分配量，分配次数由 Go 基准按整数报告。仅测进程内执行和 SDK 采样，关闭 Metrics，未挂载导出器，不含网络、数据库、OTLP 导出和业务逻辑开销。

即使根采样率为 0，创建有效根上下文仍有成本。已有未采样上下文时，组内调用和本地事件的零分配由 [回归测试](../../framework/actor/tracing_test.go) 单独验证。

### 插件拆分后复测

同一台机器、Go 1.27.3、16 路并发，每项 400 ms，取 3 轮中位数。基准通过 `oteltracing.Wrap` 接入 SDK 原生采样器，保留实际 DI 和 Runtime 路径，未启用导出器或 Metrics。下表的分配量与上方拆分前同粒度、同采样率的记录一致。吞吐量仅表示本次进程内基准结果。

| 追踪设置 | 万请求/秒 | B/请求 | 分配次数/请求 |
| --- | ---: | ---: | ---: |
| 关闭 | 98.23 | 48 | 1 |
| full，0% | 78.99 | 192 | 4 |
| full，1% | 82.51 | 216 | 4 |
| group，1% | 78.06 | 209 | 4 |

在仓库根目录复测当前版本。

```sh
go test ./framework/actor -run '^$' -bench '^BenchmarkTracingMMO$' -benchmem -cpu 1,16 -benchtime 400ms -count 5
```
