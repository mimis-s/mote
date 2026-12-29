# Mote

Go MMO 服务端框架。已实现 DI、应用与服务启停、配置热更新、结构化日志、游戏时钟、UID 发号、服务发现、节点选路、gRPC 传输、Actor 实例管理、执行组与邮箱调度。单点使用内存目录，集群可选 Redis、Kubernetes API 或独立 etcd。本地事件、Core NATS 和 JetStream 已接入。MongoDB、完整网关和 Phaser 客户端仍在设计中。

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
    opt 已登记 Registry
        App->>C: 撤下服务地址，保留租约直至排空
    end
    App->>DI: Quiesce 等待注入和回调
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

将支持 JetStream 的 `nats-server` 放进 PATH，执行 `go test -count=1 -v ./tests/integration`。测试自动启动本机随机端口的 NATS 和内存 Redis 模拟服务 miniredis。缺少 `nats-server` 时相关用例会跳过。

- [双模式调用](tests/integration/node_test.go)使用相同的背包协议和服务声明。单点验证本地调用，集群启动独立 Player 进程，验证服务发现、gRPC、连续请求的实例状态、可靠事件、信号停服和节点撤下。
- [时钟广播](tests/integration/clock_test.go)验证多节点广播、命名空间隔离、漏收轮询恢复和版本校验。

## 游戏设计与规划

首版目标是两名玩家从浏览器登录、选区、建角，在同一地图相遇，完成比赛并观看回放。单点同步调用直接在进程内执行，集群跨节点使用 RPC。两种模式的全局和定向事件都通过 NATS 投递。

- **服务端** · [Actor 架构](docs/server/architecture.md) · [Actor 调用](docs/server/deployment.md#actor-同步调用) · [文件规划与验收](docs/server/layout.md) · [节点启停](docs/server/startup.md) · [泛型 Actor 工厂](docs/server/actor-factory.md)
- **部署与业务** · [单点与集群](docs/server/deployment.md) · [比赛与回放](docs/server/replay.md) · [Protobuf 协议](docs/protocol.md)
- **网页客户端** · [Phaser 架构](docs/client/architecture.md) · [文件规划](docs/client/layout.md)
