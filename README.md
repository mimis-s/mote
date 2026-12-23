# Mote

面向网页玩家的 MMO 框架。Go 服务端采用 Actor 模型，支持单点本地调用和 Kubernetes 集群 RPC/MQ 通信。Phaser 网页客户端使用 Protobuf 登录、游玩和观看比赛回放。业务数据和回放存入 MongoDB。

**当前进度**　[最小版 DI 容器](framework/di/README.md)已可独立测试。游戏服务端和客户端仍在设计阶段。

## 服务端

快速回顾请看[服务端设计问答](docs/server/summary.md)，里面记录了已确认的选择、关键设计理由和待讨论问题。

| 文档 | 内容 |
| --- | --- |
| [服务端框架设计](docs/server/architecture.md) | Actor 职责、地图模拟、账号、区服与 MongoDB |
| [01 启服与组件生命周期](docs/server/startup.md) | 已确认的框架选择、服务 Actor 树和启服草案 |
| [DI 容器的依赖注册与解析](framework/di/README.md) | 隐式覆盖、作用域查找、依赖图、实例复用 |
| [组件生命周期与启停编排](framework/di/lifecycle.md) | 初始化、就绪、启动回滚、Actor 排空和优雅停服 |
| [泛型 Actor 工厂](docs/server/actor-factory.md) | 启动期注入、运行期创建、独立微基准 |
| [单点与集群部署](docs/server/deployment.md) | 本地调用、RPC/MQ、分片归属、故障接管 |
| [比赛与回放录制](docs/server/replay.md) | 比赛生命周期、关键帧、增量、分块存储与发布 |
| [服务端文件规划](docs/server/layout.md) | Go 工程、部署文件和测试顺序 |

## 客户端

| 文档 | 内容 |
| --- | --- |
| [网页客户端框架设计](docs/client/architecture.md) | 登录大厅、Phaser 实时场景、重连、回放播放器 |
| [客户端文件规划](docs/client/layout.md) | TypeScript 工程、场景和浏览器验收 |

## 共享协议与首版目标

[Protobuf 协议规划](docs/protocol.md) 统一维护接口路径、消息类型和双端代码生成约定。

首版按 2D 俯视角、连续移动设计。两名玩家应能从浏览器登录、选区、建角、在同一地图相遇，完成一场比赛并在赛后跳转观看回放。单点与 Kubernetes 集群都需通过这一流程，另验证不同区服的玩家互不可见。
