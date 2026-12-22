# 单点与 Kubernetes 集群

**两种运行模式是首版框架的验收条件。** 同一个 Go 二进制、同一套 Actor 和消息契约。启动时由 `internal/bootstrap` 选择运行时适配器，交给 `framework/app` 管理生命周期。业务包不读取部署模式，不直接调用 gRPC 或 MQ 客户端。

| 项目 | `standalone` 单点 | `cluster` 集群 |
| --- | --- | --- |
| 部署 | 一个进程，启用所有角色 | Kubernetes 多 Pod，按角色启动同一镜像 |
| Actor 定位 | 内存注册表 | 分片归属目录 + 节点内注册表 |
| 定向命令与查询 | 本地函数调用，直接投递目标邮箱 | gRPC 指定目标节点，接收端投递邮箱 |
| 异步业务事件 | 进程内事件总线，直接投递订阅者 | MQ 发布订阅，建议 NATS JetStream |
| 持久化 | MongoDB，无 RPC 服务和 MQ 依赖 | MongoDB 副本集，跨文档事务保护关键提交 |
| 外部访问 | HTTPS、WSS | Ingress → Service → 网关 Pod，沿用相同路径与 Protobuf |

每个节点可用 `--services` 选择一个或多个服务 Actor。下文按五种角色分组展示部署示例，具体启动参数与分组见[启服方案](startup.md)。配套阅读[服务端架构](architecture.md)和[服务端文件规划](layout.md)。

## 1. 对业务提供的接口

| 接口草案 | 行为 |
| --- | --- |
| `Tell(ctx, target, command)` | 成功仅代表目标邮箱已接收。邮箱满、路由失效和超时均返回明确错误 |
| `Ask(ctx, target, request)` | 带请求 ID 和截止时间，返回业务响应。HTTP 入口可等待，Actor 内通过后续消息接收结果 |
| `Publish(ctx, event)` | 以事件 ID 发布给订阅者。需要可靠交付的事件先写入业务文档的待发记录 |
| `Schedule(target, delay, message)` | 定时器只负责投递，状态始终在 Actor 邮箱中修改 |

单点的本地调用保留消息顺序和隔离性。调用方拿到的是 `ActorRef`，不能绕过邮箱直接修改目标对象。无需编码、网络回环或本地 MQ 服务。异步投递使用不可变消息或深拷贝，避免共享切片被改写。

集群中跨 Pod 的定向消息走 gRPC，异步业务事件走 MQ。同 Pod 内可以使用本地邮箱快速投递，仍检查所有权代次。路由失效时刷新目录，禁止自行在本机创建第二份 Actor。

## 2. 集群部署单元

```mermaid
flowchart LR
    Web[浏览器] <-->|HTTPS / WSS| Edge[网关 Pod]
    Edge <-->|gRPC| Player[账号与玩家 Pod]
    Player <-->|gRPC| World[区服与地图 Pod]
    Player <-->|gRPC| Arena[比赛 Pod]
    World -->|gRPC 批量推送| Edge
    Arena -->|gRPC 批量推送| Edge
    Arena -->|赛果与待发事件| DB[(MongoDB)]
    DB -->|读取待发记录| Relay[事件转发器]
    Relay -->|发布| MQ[MQ]
    MQ -->|消费| Worker[战绩与通知 Pod]
```

| 进程角色 | Actor 与工作内容 | 路由依据 |
| --- | --- | --- |
| `gateway` | HTTP、WSS、SessionActor、回放读取入口 | 连接 ID + 网关节点 ID |
| `player` | AccountActor、PlayerActor、角色存档 | 账号 ID，同一账号与其角色放在同一分片 |
| `world` | RealmActor、普通 MapActor | 区服 ID 或区服与实例 ID 的组合 |
| `arena` | MatchActor、比赛 MapActor、ReplayActor | 比赛 ID，三者同分片部署，逐步录制走本地邮箱 |
| `worker` | 待发记录转发、战绩投影、通知 | 事件类型和业务键 |

`gateway` 由普通 Service 负载均衡。已建立的连接留在接入 Pod，断开后可由任意网关重新接入。内部节点通过注册目录公布可直连的 Pod 地址和启动代次。按目标地址建 gRPC 连接池，不向随机副本发送有状态命令。内部通信只允许受信服务相互访问，校验来源角色和可发送的消息类型。

**一次移动**　网关收到 `MoveInput`，按已授权的角色绑定投递至 PlayerActor，后者转发给当前 MapActor。地图按目标网关批量推送玩家各自的视野增量，网关按连接代次分发。跨 Pod 的高频流量按目标节点复用 gRPC 流，设置有界队列。地图 Tick 不等待远端确认，不将移动、逐步回放帧或心跳投递到 MQ。

## 3. 定位、接管和故障

1. **分片定位**　启动时确定每类 Actor 的固定逻辑分片数。用稳定业务键计算分片，Pod 扩缩容只变更分片分配。`actor_leases` 集合以 `(role, shard)` 为唯一键，存放 `owner_node, endpoint, epoch, lease_until`。目录只记录分片，具体 Actor 按需在归属节点激活。
2. **获取与续租**　用 MongoDB 服务端时间做条件更新，使用多数派确认。首次取得或过期接管时递增 `epoch`，续租要求节点和代次匹配且租约有效。节点失去续租能力时在安全期限前停止处理和外发。租约记录保留代次，不能过期删除后从零开始。
3. **拒绝旧节点**　RPC 信封携带目标分片代次，接收方检查本地租约。网关与玩家绑定同时记录地图代次和连接代次，拒绝过期推送。集群关键提交在同一 MongoDB 事务内条件更新对应租约保护字段并写入业务数据，旧节点匹配失败则整体中止。批量保存同分片快照以控制争用。
4. **接管恢复**　新节点从 MongoDB 恢复角色和地图必要状态，客户端重新绑定并取全量快照。旧地址、旧代次或连接超时时只对可重试命令沿用原请求 ID 重试。缺少完整检查点的进行中比赛标记中断，保留已提交赛果，按[回放恢复规则](replay.md)检查录制。首版不承诺比赛无缝迁移。
5. **滚动更新**　Pod 先取消就绪并标记停止接收新分片，再停止开赛、通知连接重连、排空邮箱和存档、释放租约。比赛节点优先等在途比赛结束。Kubernetes 终止宽限期应覆盖预定排空窗口，超时按故障接管处理。

## 4. 事件可靠性

以 `MatchFinished` 为例，赛果和待发事件一次写入同一个 `matches` 文档。事件 ID 由比赛 ID 和事件类型确定。转发器在收到 MQ 发布确认后标记已发送。若确认丢失则用相同事件 ID 重发。消费者在完成幂等持久化后确认，失败时重试并将持续失败的消息转入失败队列。

单点模式使用同一份待发记录。进程内分发器直接调用订阅者的本地投递接口，记录各可靠订阅者处理结果，重启后补投未完成项。两种模式都允许重复交付。战绩按比赛 ID 幂等写入，不能因重复投递多次累加。赛果与回放可用性独立，播放入口以 `ReplayReady` 或查询到的 `ready` 状态为准。

## 5. 验收

- 单点不启动 gRPC 监听，不配置 MQ，完成登录、跨图、比赛和回放。使用测试替身确保消息没有走网络适配器。
- 集群至少启动两个游戏节点，强制玩家和地图跨 Pod，验证 RPC 收发、MQ 消费与同一比赛只结算一次。
- 对两种模式运行同一套固定输入用例，按逻辑步比较地图状态、终局结果和回放内容。分别测试邮箱满、超时、消息乱序和重复投递。
- 模拟网关重启、地图节点失联、旧节点恢复、MQ 短暂不可用和滚动更新。验证旧写入被拒、玩家可重连、事件可补发，录制缺失时不会发布完整回放。

部署设计参考 [Kubernetes Service](https://kubernetes.io/docs/concepts/services-networking/service/) 和 [MongoDB 原子性与事务](https://www.mongodb.com/docs/manual/core/write-operations-atomicity/)。
