# Mote

Go MMO 服务端框架。当前可运行和测试的是 **[DI 容器](framework/di/README.md)** 与 **[应用启停](framework/app/README.md)**。Actor、MongoDB、网络、集群和 Phaser 客户端仍在设计中。

## 一个节点如何运行

应用负责组件启停，容器负责对象的创建、复用和释放。下图以 `app.New(node).Run(ctx)` 正常运行为例。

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
    Note over DI,C: ② 就绪 · Ready 通道关闭，业务可以开始工作
    Note over DI,C: ③ 停服 · 取消运行上下文
    App->>DI: Quiesce 等待注入和回调
    App->>C: 逆序 Drain，等待排空
    App->>C: 逆序 Stop，停止组件
    App->>DI: Close 释放剩余资源
```

| 想了解什么 | 从哪里开始 |
| --- | --- |
| 如何注册、注入和获取对象 | [DI 关系图、示例与接口选择](framework/di/README.md) |
| 如何启动、回滚或单独关闭服务 | [App 组件契约与执行顺序](framework/app/README.md) |
| 为什么这样设计 | [服务端设计问答](docs/server/summary.md) |

使用 Go 1.22 或更高版本，在仓库根目录运行 `go test ./...`。并发检查用 `go test -race ./...`。

## 游戏设计与规划

首版目标是两名玩家从浏览器登录、选区、建角，在同一地图相遇，完成比赛并观看回放。单点模式走本地调用，Kubernetes 集群通过 RPC 和 MQ 通信。

- **服务端** · [Actor 架构](docs/server/architecture.md) · [文件规划与验收](docs/server/layout.md) · [节点启停](docs/server/startup.md) · [泛型 Actor 工厂](docs/server/actor-factory.md)
- **部署与业务** · [单点与集群](docs/server/deployment.md) · [比赛与回放](docs/server/replay.md) · [Protobuf 协议](docs/protocol.md)
- **网页客户端** · [Phaser 架构](docs/client/architecture.md) · [文件规划](docs/client/layout.md)
