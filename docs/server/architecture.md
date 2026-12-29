# Mote 服务端框架设计

Go 服务端以 Actor 为业务单元。账号、会话、玩家、区服、地图、比赛和回放各自拥有状态，彼此通过消息协作。**每个运行中的地图实例都是独立的 MapActor**。同一套业务代码同时支持单点本地调用和 Kubernetes 集群 RPC/MQ 通信。

[启服与组件生命周期](startup.md) · [文件规划](layout.md) · [双模式部署](deployment.md) · [比赛与回放](replay.md) · [共享协议](../protocol.md) · [客户端设计](../client/architecture.md)

## 1. Actor 边界

每个进程用同一个 `mote` 程序启动。Service 是静态注册和部署模块。节点级 ActorRuntime 统一管理实例。下图展示业务消息流，服务如何装配见[整体关系图](actor-factory.md)。

```mermaid
flowchart LR
    GW[HTTP / WebSocket 网关] --> S[SessionActor]
    S --> A[AccountActor]
    S -->|玩家业务邮箱| P[PlayerActor]
    S <-->|在线归属与玩家锁| Redis[(Redis · 集群)]
    M -->|玩家事件| E[NATS / JetStream]
    E --> GW
    P --> R[RealmActor]
    R --> W[普通 MapActor]
    P -->|输入| W
    P --> M[MatchActor]
    M --> B[比赛 MapActor]
    P -->|参赛输入| B
    B --> Rec[ReplayActor]
    W -->|视野增量| S
    B -->|视野增量| S
    A --> DB[(MongoDB)]
    P --> DB
    M --> DB
    Rec --> DB
```

| Actor | 实例 ID（int64） | 唯一负责的可变状态 |
| --- | --- | --- |
| SessionActor | 全局唯一连接 ID | 连接阶段、身份绑定、收发序号、心跳和限流 |
| AccountActor | 账号 ID | 账号会话、当前角色和登录代次，仲裁跨网关顶号 |
| PlayerActor | 全局唯一角色 ID | 角色长期数据、当前地图引用、切图阶段和存档版本 |
| BagActor、HeroActor、TaskActor | 各自复用所属角色 ID | 各自维护背包、英雄和任务状态，与 PlayerActor 共用玩家执行组 |
| RealmActor | 区服 ID | 开放状态、地图实例分配、入场策略 |
| MapActor | 全局唯一地图实例 ID | 地图时钟、实体空间状态、碰撞、视野、场内规则与判定 |
| MatchActor | 比赛 ID | 参赛名单、准备与结束阶段、赛果提交和退场 |
| ReplayActor | 比赛 ID | 录制次序、关键帧目录、待写块和发布状态 |

`map_id` 表示静态模板，`instance_id` 标识实际运行的地图。两个区服可复用同一套资源，各自维护独立的实体、空间索引和广播范围。比赛实例 ID 由比赛 ID 派生，运行时据此路由到比赛分片。

玩家进入地图后，实时位置只由 MapActor 修改。PlayerActor 持有最近一次可存档的位置快照。跨图时先确认离开原实例，再进入目标实例，提升绑定代次，丢弃旧实例迟到的更新。失败时用同一切图请求 ID 查询结果并恢复到已确认的地图。后续公会、队伍、副本等有独立状态及生命周期的对象也可注册为 Actor。

## 2. 运行时约定

### ActorRef 与 ActorContext

已实现[引用、值类型上下文、本地执行组、邮箱和服务级并发控制](../../framework/actor/README.md)以及 [Router 节点选择](../../framework/router/README.md)。[ActorRuntime 节点架构图](../../framework/actor/docs/actor-runtime.svg)展示了启动装配与 Keyed、Spread 两种实例选择策略。接入见[注册与激活](../../framework/actor/README.md#注册与激活)。

| 对象 | 保存什么 | 使用期限 |
| --- | --- | --- |
| `actor.Ref` | `Kind string` 取 Protobuf 服务全名，`ID int64` 指定实例。强类型引用嵌入 `actor.TypedRef[K]`，只保存 ID，类型参数提供 Kind | 可按值传递、比较和长期保存。创建引用不激活实例，不绑定 Pod、连接、运行时或执行组 |
| Actor 固定依赖 | [工厂](actor-factory.md)从服务作用域取得的日志、配置、游戏时钟、存储等依赖 | 激活时装配，实例卸载时释放引用 |
| `actor.Context` | 业务方法按值接收，实现 `actor.ActorContext` 与 `context.Context`。同组共享 RequestID，各帧按需取得 CallID，独立令牌控制执行资格 | 每次进入方法获得当前调用的上下文，返回即结束。禁止保存到 Actor 字段或带到其他协程继续操作 Actor |

例如角色 10001 的背包引用为 `(mote.cluster.v1.BagActor, 10001)`。HeroActor 使用相同的 ID 和不同的 Kind。注册策略把二者映射到同一玩家执行组。账号归属、区服、连接所在网关仍要校验。若旧数据中的编号只在单一区服或单个网关内唯一，须先映射到唯一实例 ID。

Gateway 经玩家邮箱调用 HeroActor，HeroActor 再调用 BagActor 时，背包看到的 `Self` 为 Bag，`Caller` 为 Hero，`Origin` 仍为本次入口。三者沿用同一请求 ID 和总截止时间。Gateway 或定时器等入口由框架标识。调用路径见[本地执行与标准 gRPC](deployment.md#actor-同步调用)。

### 调用与执行规则

- **调用权限**　玩家请求由 Gateway 进入玩家执行组，组内可互调，再向公共服务发起调用。禁止跨玩家直接同步调用。公共服务可互调，对玩家状态的修改请求统一通过[玩家事件投递](deployment.md#玩家事件投递)返回 Gateway。地图视野推送只送客户端。
- **重入**　同组与跨组共享 16 层深度预算。首个 Bag 尚未返回时拒绝 `Bag → Hero → Bag`，已出栈则可再次调用。跨组禁止回到活跃祖先组。公共组互调仅在目标空闲且有额度时执行，避免独立请求相互等待。
- **生命周期**　节点启动时安装所选服务的工厂，玩家等业务 Actor 按需激活。对同一业务键只允许一个有效写入者。加载成功后按邮箱顺序逐条执行。空闲卸载前取消定时器、刷盘并注销引用。异常时隔离当前实例，恢复完成前拒收业务命令。
- **并发**　串行执行的单位是 `ExecutionGroup`。独立 Actor 独占一组，同一玩家的 Player、Bag、Hero 等 Actor 共享一组。Gateway 持有玩家唯一业务邮箱，空闲时复用调用协程，有积压时交给消费协程，队列清空后退出。Player Pod 内组员同步直接调用，禁止重入仍在栈中的 Actor，返回后可再次调用。不同组可并行，跨组调用传递截止时间，禁止循环等待。
- **背压**　每个邮箱有容量上限。移动输入可按角色合并，控制消息预留容量，满时返回明确错误。赛果和录制数据使用独立可靠性策略，见[回放设计](replay.md)。监控邮箱深度、排队时延、处理耗时和丢弃次数。

### 玩家事件边界

1. **Player 执行组禁止直接订阅外部 MQ。** Player 可以注册事件处理方法。注册只建立事件类型与处理方法的映射，不创建 MQ 订阅。装配时拒绝向组内 Actor 注入 MQ 消费接口或可订阅的原始客户端。
2. **所有外部玩家业务事件统一经过 Gateway。** 在线时由 Gateway 投递到玩家邮箱，离线时按[离线处理规则](deployment.md#登录与离线处理)临时认领。单点本地投递和集群 RPC 都要校验调用方身份，拒绝公共服务绕过 Gateway 直接调用玩家事件入口。
3. **[本地事件](../../framework/actor/README.md#同组本地事件)只通知同组成员。** 工厂通过 `actor.On` 注册方法，所有同类型执行组共享只读订阅表。BagActor 调用 `actor.Publish` 时按成员声明顺序同步通知当前玩家的订阅者。分发复用组内调用帧和重入检查，订阅者及其子调用不能跨组。实例卸载无须退订。

## 3. 账号、选区与重连

未登录请求由 HTTP 入口处理。注册按唯一登录名创建账号，登录查验通过后交由 AccountActor 签发会话。建角校验当前账号、区服状态与区内重名约束。WebSocket 握手成功后创建 SessionActor，收到 `EnterWorld` 后重新核对角色归属与区服，再由 PlayerActor 请求 RealmActor 分配地图。客户端不能指定出生点或目标 Actor。

**浏览器会话。** 服务端生成随机会话标识，数据库保存其摘要及过期时间。生产 Cookie 使用 `HttpOnly`、`Secure`、`SameSite=Lax` 和 `Path=/`。写接口做 CSRF 防护，WebSocket 升级前精确匹配允许的 Origin 并验证 Cookie。长连接检查会话有效期，过期后关闭。凭据不放入 URL、浏览器本地存储或日志。登录按来源和账号限速，密码使用成熟库做带盐哈希。

浏览器握手设计参考 [MDN WebSocket 构造器](https://developer.mozilla.org/en-US/docs/Web/API/WebSocket/WebSocket) 与 [OWASP WebSocket 安全指南](https://cheatsheetseries.owasp.org/cheatsheets/WebSocket_Security_Cheat_Sheet.html)。

**重复登录与重连。** 暂定一个账号全服同时控制一个角色。客户端可连接任意 Gateway。新连接通过角色校验后按[会话交接规则](deployment.md#登录与离线处理)接管，更新连接代次并关闭旧连接。旧连接迟到的输入和断开事件按代次丢弃。改选其他角色时，先让原角色离图并完成存档，再放行新角色。

意外掉线后立即停止移动，实体保留 30 秒。浏览器按 1、2、4 秒递增重试，间隔上限 10 秒，加少量随机偏移。重连重新鉴权并发送 `EnterWorld`，收到完整快照后清除旧缓冲。普通地图超时后离图存档，赛场按比赛规则处理。主动退出或会话失效立即解除控制，比赛中按赛制处理退场。服务端明确通知被顶号时，旧页面回到角色页，停止自动重连。

## 4. MapActor 的一次逻辑步

定时器只发送 `Tick` 消息。MapActor 按固定步长推进，不把网络到达时间当作移动距离。模拟函数 `Step` 可以由测试直接驱动。

1. **收输入**。网关校验消息大小、类型、频率和方向值。地图按连接代次和序号去重，每人每步只取最新方向，控制命令单独排队。
2. **算移动**。初始每秒 20 步，每步 50 ms。按服务端速度、归一化方向和碰撞网格计算位置。客户端按键变化时发输入，移动中每 100 ms 重发，松键发零向量，超过 300 ms 无输入则停步。
3. **算视野**。按网格索引查找视距覆盖的格子，再按距离过滤，得到玩家可见集合（AOI）。与上一集合比较，生成新增、变化和离开事件。跨格时同时更新移动者及周围观察者的视野。
4. **录制比赛**。比赛地图先生成全场公开状态和有序事件，投递到 ReplayActor。普通地图跳过此步。
5. **发结果**。初始每秒同步 10 次。每个连接只收自己和视野内的状态。慢连接可合并同一实体的连续位置更新，保留进入和离开顺序。队列仍满则断开，重连取全量快照。

## 5. MongoDB 与状态恢复

| 集合 | 主要字段和索引 |
| --- | --- |
| `accounts` | 登录名唯一，密码哈希、登录代次、创建时间 |
| `sessions` | 会话摘要唯一，账号 ID、撤销时间、过期时间。过期字段建 TTL 索引 |
| `realms` | 区服 ID、开放状态、出生地图模板 |
| `characters` | `(realm_id, name)` 唯一，`(account_id, realm_id)` 查询索引，持久地图、位置、版本、比赛返回点 |
| `matches / replays / replay_chunks` | [赛果、回放元数据和分块](replay.md) |
| `actor_leases` | [集群分片归属与代次](deployment.md)，单点无需租约 |

会话校验主动检查过期和撤销时间，TTL 仅负责清理，参见 [MongoDB TTL 索引说明](https://www.mongodb.com/docs/manual/core/index-ttl/)。

普通地图位置发生变化后每 10 秒推送一次不可变快照，离图时立即推送。PlayerActor 按角色 ID 和版本条件更新，离图写入失败时保留最新快照重试，避免从旧档重新激活。进程崩溃时恢复至最近成功存档。数据库故障会扩大位置回退窗口，比赛结果另行幂等提交。

## 6. 性能验收

机器人分别模拟分散移动和出生点聚集，单点与集群使用同一份场景。记录在线人数、可见实体数、地图步耗时 P95/P99、邮箱积压、跨节点流量、MQ 延迟和录制写入量。20 Hz 下每步预算为 50 ms。单张热点地图超时优先检查 AOI、碰撞和广播成本，多地图合计负载过高时再分配到更多节点。频率、容量和断线宽限期均为初始建议，以压测为准。
