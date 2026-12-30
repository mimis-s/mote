# Mote

## 游戏项目

| 目录 | 内容 |
| --- | --- |
| [server/](server/README.md) | Go 游戏服务端。Gateway 管理 WebSocket 和游客会话，Player 提供角色属性，Battle 计算闯关结果 |
| [client/](client/README.md) | Godot 4.8 原生客户端，支持游客登录、关卡挑战和本局回看 |
| [proto/mote/public/](proto/mote/public/v1/game.proto) | 服务端与 Godot 客户端共享的 Protobuf 消息 |

在仓库根目录运行 `go run ./server`，默认单点启动三个服务，网关地址为 `ws://127.0.0.1:8080/ws/v1`。用 Godot 导入 [client/project.godot](client/project.godot) 后按 F5 运行游戏。[消息示例与集群启动](server/README.md) · [端到端测试](server/game_test.go)

## 通用框架

Go MMO 服务端框架。已实现 DI、应用与服务启停、配置热更新、结构化日志、游戏时钟、UID 发号、服务发现、节点选路、gRPC 传输、Actor 实例管理、执行组与邮箱调度。单点使用内存目录，集群可选 Redis、Kubernetes API 或独立 etcd。本地事件、Core NATS 和 JetStream 已接入。正式账号、角色存档和历史回放仍在规划中。

## 服务端分层架构

[![Mote 服务端架构规划，展示游戏业务、Gateway、Actor 核心、通信、存储、集群、应用基础以及运维与工具八个层次](docs/server/framework-layers.svg)](docs/server/framework-layers.svg)

[查看 SVG 原图](docs/server/framework-layers.svg) · [服务端架构设计](docs/server/architecture.md) · [单点与集群部署](docs/server/deployment.md)

## 一个节点如何运行

使用 [app.Builder](framework/app/README.md#用-builder-构建节点) 时，`Build()` 先完成 DI 构建，进程入口用 `RunWithSignals(ctx)` 接管系统信号并启动组件。自行管理信号时仍可用 `Run(ctx)`。下图展示已有容器通过 `app.New(node).Run(ctx)` 启动的流程。

```mermaid
sequenceDiagram
    participant DI as di.Container
    participant App as app.Application
    participant C as 受管组件
    Note over DI,C: ① 启动 · 业务入口登记依赖后调用 Run
    App->>DI: Build 校验并构造对象
    App->>DI: Attach 接管组件
    DI-->>App: 按依赖顺序交接
    App->>C: 逐个 Init、Start
    opt 节点有外部入口
        App->>C: BeforePublish 开放监听
    end
    opt 已登记 Registry
        App->>C: 发布当前节点实际启用的服务
    end
    Note over DI,C: ② 就绪 · Ready 通道关闭，业务可以开始工作
    Note over DI,C: ③ 停服 · 取消运行上下文
    App->>C: 逆序 Seal，拒绝新请求并取消后台维护
    App->>DI: Seal，关闭作用域准入
    opt 已登记 Registry
        App->>C: 撤下服务地址，保留租约直至排空
    end
    App->>DI: Quiesce 等待注入和回调
    App->>C: 逆序 Quiesce，等待在途任务
    App->>C: 逆序 Drain，等待排空
    App->>C: 逆序 Stop，停止组件
    App->>DI: Close 释放剩余资源
```

## 已实现的组件

| 想了解什么 | 从哪里开始 |
| --- | --- |
| 如何注册、注入和获取对象 | [DI 关系图、示例与接口选择](framework/di/README.md) |
| 如何启动、回滚或单独关闭服务 | [App 组件契约与执行顺序](framework/app/README.md) · [注册和选择服务](framework/app/README.md#注册和选择服务) |
| 公共配置在哪里注册，如何验证热更新 | [配置继承与覆盖](framework/config/README.md#配置放在哪一层) · [可运行示例](framework/config/README.md#运行示例) |
| 如何记录启动错误和在线调整日志级别 | [Logger 运行示例](framework/logger/README.md#运行示例) |
| 如何查看日志积压和分级丢弃 | [Grafana 示意图和 PromQL](framework/logger/README.md#grafana-监控与-promql) |
| 如何快进、暂停游戏时间，测试跨天刷新 | [GameClock 单点调时](framework/clock/README.md) · [Redis 集群同步](framework/clock/README.md#集群同步) |
| 如何配置节点探针、管理端口和性能诊断 | [Management 与 Kubernetes 探针](plugins/management/README.md) |
| 如何采集节点指标和跟踪跨节点调用 | [插件装配](framework/tracing/README.md) · [Prometheus 指标](plugins/prommetrics/README.md) · [OpenTelemetry 追踪](plugins/oteltracing/README.md) |
| 如何生成业务 ID、划分机器编号范围 | [UID 单点接入与集群授权](framework/uid/README.md) |
| 如何注入 Redis 单机、哨兵和集群连接池 | [Redis 单实例和多实例接入](framework/storage/redisx/README.md) |
| 如何发布节点、查询服务和管理 MachineID 租约 | [Registry 接入与架构图](framework/registry/README.md) · [三种后端压测](framework/registry/README.md#三种后端压测) |
| 如何复用 Player 节点、均衡活动请求和指定地图节点 | [Router 三种策略与接入](framework/router/README.md) · [选址压测](framework/router/README.md#选址压测) |
| 如何注册本地、全局和玩家定向事件 | [同组事件](framework/actor/README.md#同组本地事件) · [NATS 投递与可靠消费](framework/transport/mq/README.md) |
| 如何接入 gRPC、判断调用结果和批量推送 | [RPC 接入与熔断](framework/transport/rpc/README.md) · [网关推送](framework/transport/rpc/README.md#网关推送) |
| 如何注册 Actor、复用玩家执行组和分流公共服务请求 | [ActorRuntime 架构图](framework/actor/docs/actor-runtime.svg) · [注册与激活](framework/actor/README.md#注册与激活) · [Runtime 压测](framework/actor/docs/benchmarks.md#runtime-压测) |
| 如何从 Protobuf 生成 Actor 引用和服务端适配器 | [生成命令](docs/protocol.md#生成和验证) · [背包协议](cmd/protoc-gen-mote/testdata/bag.proto) · [调用示例](framework/actor/README.md#请求分发) · [gRPC 自动注册](framework/actor/README.md#grpc-服务自动注册) |
| 如何调度 Actor、隔离服务额度并处理背压 | [执行组与邮箱架构图](framework/actor/docs/execution-group.svg) · [MMO 压测](framework/actor/docs/benchmarks.md#mmo-调度与背压压测) |
| 为什么这样设计 | [服务端设计问答](docs/server/summary.md) |

使用 Go 1.22 或更高版本，在仓库根目录运行 `go test ./...`。并发检查用 `go test -race ./...`。

## 框架集成测试

### MMO Actor 单点与集群 TPS

**普通请求**优化后，单点达到 **504,696 TPS，P99 为 2.832 ms**，同机双进程集群达到 **55,386 TPS，P99 为 2.976 ms**。集群七档每笔堆分配减少 5%～9%。

下表按优化前 → 优化后排列。**TPS 越高越好，P99 越低越好**。每轮 P99 表示约 99% 的请求在该时间内完成。两项指标分别取三轮中位数，可能来自不同轮次。

#### 单点模式

| 场景 | 请求 / 响应 | TPS 前 → 后 | TPS 变化 | P99 前 → 后（ms） | P99 变化 |
| --- | --- | ---: | ---: | ---: | ---: |
| 轻请求 | 32 B / 128 B | 368,962 → 510,969 | +38.5% | 4.048 → 3.088 | -23.7% |
| 普通请求 | 128 B / 512 B | 320,952 → 504,696 | +57.2% | 4.672 → 2.832 | -39.4% |
| 背包 | 256 B / 2 KiB | 229,622 → 311,223 | +35.5% | 6.528 → 3.712 | -43.1% |
| 英雄 | 512 B / 4 KiB | 153,405 → 150,918 | -1.6% | 10.176 → 7.680 | -24.5% |
| 战斗 | 1 KiB / 16 KiB | 48,478 → 45,381 | -6.4% | 17.664 → 17.920 | +1.4% |
| 登录 | 1 KiB / 64 KiB | 14,097 → 14,290 | +1.4% | 43.776 → 39.936 | -8.8% |
| 完整快照 | 4 KiB / 256 KiB | 3,824 → 4,530 | +18.5% | 117.248 → 96.768 | -17.5% |

#### 集群模式

| 场景 | 请求 / 响应 | TPS 前 → 后 | TPS 变化 | P99 前 → 后（ms） | P99 变化 |
| --- | --- | ---: | ---: | ---: | ---: |
| 轻请求 | 32 B / 128 B | 65,545 → 62,931 | -4.0% | 2.576 → 2.624 | +1.9% |
| 普通请求 | 128 B / 512 B | 53,290 → 55,386 | +3.9% | 3.376 → 2.976 | -11.8% |
| 背包 | 256 B / 2 KiB | 42,092 → 40,425 | -4.0% | 4.576 → 4.064 | -11.2% |
| 英雄 | 512 B / 4 KiB | 25,436 → 26,377 | +3.7% | 6.976 → 5.504 | -21.1% |
| 战斗 | 1 KiB / 16 KiB | 12,148 → 12,828 | +5.6% | 13.312 → 11.776 | -11.5% |
| 登录 | 1 KiB / 64 KiB | 3,703 → 3,751 | +1.3% | 40.448 → 44.032 | +8.9% |
| 完整快照 | 4 KiB / 256 KiB | 1,156 → 1,212 | +4.9% | 90.624 → 94.720 | +4.5% |

集群普通请求的吞吐与尾延迟都改善了。背包的吞吐下降 4.0%，P99 缩短 11.2%。登录的吞吐上升 1.3%，P99 却增加 8.9%。

#### 指定 P99 时能持续完成多少请求

另一次压测从 1 到 256 并发逐档筛选。以普通请求为例，P99 ≤ 5 ms 时，单点在 16 并发下达到 **503,499 TPS**，集群在 64 并发下达到 **57,085 TPS**。这里采用三轮均达标时的最低 TPS。上表固定 64 并发，使用三轮中位数，两组数据口径不同。

[七档载荷在 1～100 ms 延迟要求下的持续 TPS、对应并发和最差 P99](framework/actor/docs/benchmarks.md#p99-延迟约束下的持续-tps)

#### TPS 和 P99 的关系

本测试每个协程收到响应后立即发下一笔。稳定运行且发送间隔可忽略时，`平均响应时间（ms）≈ 并发数 × 1000 ÷ TPS`。例如集群普通请求优化后，`64 × 1000 ÷ 55,386 ≈ 1.16 ms`。P99 为 2.976 ms，来自逐笔延迟直方图。相同的平均值可以对应不同的长尾，所以不能把 P99 代入公式计算 TPS。

**测试环境**　Windows amd64，i7-11700，Go 1.27.3。预热 4,096 名玩家，64 并发，每档 3 轮。单点设 `GOMAXPROCS=16`，集群 Gateway 和 Player 各设 8，通过本机 gRPC 回环通信。两版均关闭 Prometheus 和链路追踪。场景名表示 Protobuf 载荷，不含数据库和真实战斗计算。

**TPS 怎么算**　一次请求从 Gateway 进入，经 Profile、Hero、Activity 处理并返回，校验成功计 1 笔。每轮发压 3 秒，等待在途请求全部返回后停止计时。预热不计入，内部 Actor 调用不重复计数。

- 单轮 TPS = 全部并发协程成功完成的总笔数 ÷ 本轮实际耗时（秒）。
- 表中 TPS 取三轮中位数后四舍五入。变化率 =（优化后中位数 ÷ 优化前中位数 − 1）× 100%。
- 例如，集群普通请求优化后三轮分别为 57,987.7、54,201.7、55,386.4 TPS，中位数为 55,386.4，表中显示 **55,386**。相对优化前的 53,290.2 TPS 提升 **3.9%**。

[P99、内存、GC、带宽与复现命令](framework/actor/docs/benchmarks.md#protobuf-七档载荷) · [84 组逐轮数据](framework/actor/docs/protobuf-tps.csv) · [计时与校验代码](tests/integration/payload_test.go)

### 集成测试与背压

[MMO 框架双模式压测](framework/actor/docs/benchmarks.md#mmo-框架双模式压测)涵盖单点与双进程集群的吞吐、尾延迟、内存分配、可靠结算和公会背压恢复。

将支持 JetStream 的 `nats-server` 放进 PATH，执行 `go test -count=1 -v ./tests/integration`。测试自动启动本机随机端口的 NATS 和内存 Redis 模拟服务 miniredis。缺少 `nats-server` 时相关用例会跳过。

- [双模式调用](tests/integration/node_test.go)使用相同的背包协议和服务声明。单点验证本地调用，集群启动独立 Player 进程，验证服务发现、gRPC、连续请求的实例状态、可靠事件、信号停服和节点撤下。
- [时钟广播](tests/integration/clock_test.go)验证多节点广播、命名空间隔离、漏收轮询恢复和版本校验。

### 集群故障恢复

[故障恢复用例](tests/integration/recovery_test.go)使用本机多进程、回环 gRPC、单机 JetStream 和 miniredis。子进程在指定处理阶段直接退出，跳过正常停服流程。

| 故障场景 | 验收条件 |
| --- | --- |
| Player 已发布事件，RPC 回包前宕机 | Gateway 收到结果未知，禁止换节点重试。租约过期后旧节点被剔除，新进程上线后原 Session 能再次调用 |
| 可靠全局事件的消费者在 ACK 前宕机 | JetStream 保留未确认消息，新消费者收到相同的 EventID 和载荷，处理成功后服务端确认进度推进 |
| Redis 短暂断连 | 节点在租约有效期内恢复续租和目录同步，身份与发号机器编号保持不变 |
| Redis 持续断连 | 租约失效后应用退出就绪状态并停止发号，Redis 恢复后重新启动应用取得新身份 |

```shell
go test ./tests/integration -run '^TestClusterRecovery' -count=1 -v
```

测试将节点租期缩至 3 秒、续租间隔缩至 500 毫秒、JetStream 确认窗口缩至 2 秒。这些参数仅用于复现故障。用例不覆盖真实 Kubernetes 集群、存储副本切换或业务数据恢复，可靠事件重投仍需业务按 EventID 做幂等处理。

## 游戏设计与规划

首版目标是两名玩家从 Godot 客户端登录、选区、建角，在同一地图相遇，完成比赛并观看回放。单点同步调用直接在进程内执行，集群跨节点使用 RPC。两种模式的全局和定向事件都通过 NATS 投递。

- **服务端** · [Actor 架构](docs/server/architecture.md) · [Actor 调用](docs/server/deployment.md#actor-同步调用) · [文件规划与验收](docs/server/layout.md) · [节点启停](docs/server/startup.md) · [泛型 Actor 工厂](docs/server/actor-factory.md)
- **部署与业务** · [单点与集群](docs/server/deployment.md) · [比赛与回放](docs/server/replay.md) · [Protobuf 协议](docs/protocol.md)
- **Godot 客户端** · [客户端架构](docs/client/architecture.md) · [文件规划](docs/client/layout.md)
