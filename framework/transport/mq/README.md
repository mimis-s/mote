# NATS 事件

业务把事件结构体放在自己的 `internal/events` 包里。用 [event](../../event/event.go) 标记投递范围，三类事件都通过 [actor.On](../../actor/event.go) 绑定方法表达式。MQ 载荷为 JSON，无需事件 Proto 或新的生成工具。

| 嵌入的标记 | 发布入口 | 消费行为 |
|---|---|---|
| `event.LocalEvent` 或 `actor.LocalEvent` | `actor.Publish` | 组内立即同步调用，不序列化，不走 NATS |
| `event.GlobalEvent` | `mq.PublishGlobal` | Core NATS 广播，每个启用相应公共服务的在线节点分别处理 |
| `event.GlobalEvent` + `event.Reliable` | `mq.PublishGlobal` | 每个逻辑公共服务独立消费，同服务多个 Pod 共享进度 |
| `event.TargetedEvent` | `mq.PublishTargeted` | Core NATS 网关队列组接收，允许丢失 |
| `event.TargetedEvent` + `event.Reliable` | `mq.PublishTargeted` | 所有 Gateway 共享持久消费者，完成后确认 |

## 接入

单点和集群都要连接启用 JetStream 的 NATS。开发环境可启动 `nats-server -js -a 127.0.0.1 -sd ./data/nats`。多 Subject 过滤需要 NATS Server 2.10 或更新版本。业务使用 `github.com/mimis-s/mote/framework/event` 和 `github.com/mimis-s/mote/framework/transport/mq`。

在已登记各服务、Actor Runtime 和 UID 的 Builder 上调用一次 `mq.Register(b, mq.Config{})`。采用已有的 [服务声明和启动分离](../../actor/README.md#逻辑路由与本地工厂)，Gateway 和 Player 即使分开部署也应在 Builder 中声明所有服务。只有本机启用的服务会实例化。

```go
// 同一个 Go 事件包内定义两个可靠事件。
type MatchFinished struct {
    event.GlobalEvent
    event.Reliable
    MatchID int64 `json:"match_id"` // 比赛编号。
}

type RechargeCompleted struct {
    event.TargetedEvent
    event.Reliable
    OrderID int64 `json:"order_id"` // 平台订单编号。
    Amount  int64 `json:"amount"`   // 到账数额。
}
```

将订阅声明放在现有工厂上。普通工厂与已支持可变订阅参数的 Protobuf 工厂使用相同写法。

```go
// 在公共服务的 Public 组登记。
actor.Factory("game.Rank", newRank, actor.On((*RankActor).OnMatchFinished))

// 在 Player 组登记，只有 Gateway 订阅玩家消息。
pb.BagFactory(newBag, actor.On((*BagActor).OnRechargeCompleted))
```

```go
// 业务层负责将幂等记录和奖励在同一事务中提交。
func (a *BagActor) OnRechargeCompleted(c actor.Context, e events.RechargeCompleted) error {
    return a.Store.GrantOnce(c, c.Self().ID, event.ID(c), e.OrderID, e.Amount)
}
```

发布时传入当前 Actor 的上下文。已有待发记录的最后一个参数使用原始事件编号，省略时由 UID 生成。Actor 外的组件可注入 `event.Publisher`，通过 `mq.WithPublisher(ctx, publisher)` 绑定到上下文。

```go
err := mq.PublishTargeted(ctx, playerID, events.RechargeCompleted{
    OrderID: orderID, Amount: amount,
}, eventID)
```

- 事件使用结构体值，按具体 Go 类型解码，保留 int64 精度。默认名称为结构体名。改名时在作用域标记上设 `event:"原英文名称"` 保持原 Subject。字段改名也应保留原 JSON 标签。
- 每个公共服务对一种全局事件指定一个接收成员。默认逻辑编号为 1，需要分片时可在事件值上实现 `EventActorID() int64` 返回正编号。当前仅投递到消费节点本机执行组，依然经过 Limiter、Mailbox 和实例策略。固定归属的跨节点转发需要业务另行处理。
- 一种玩家事件全局只指定一个 Player 组接收成员。单点默认使用唯一 Gateway 组，以玩家编号进入网关邮箱，再调用本机 Player 组。需要多个业务响应时，接收者可以继续发布本地事件。
- 集群启用玩家事件的 Gateway 节点必须注入 `mq.GatewayDispatch`。缺少时拒绝启动。该回调收到上下文、目标路由和原始信封，负责查找归属、校验会话并等待处理结果。可在已验证的玩家 RPC 入口调用 `Runtime.HandleTargeted`。框架尚未包含 Redis 会话归属、离线认领和 MongoDB 待发记录，详见[玩家投递设计](../../../docs/server/deployment.md#玩家事件投递)。

## 配置与运维

配置文件的 `mq` 段覆盖注册参数。连接和持久化配置在启服时读取，变更后重启。以下为单点默认值，集群默认 3 副本。

```yaml
mq:
  url: nats://127.0.0.1:4222
  namespace: mote.default
  replicas: 1
  workers: 4
  max_pending: 256
  timeout: 10s
  retry_delay: 1s
  attempts: 5
  global_age: 168h
```

- 同时登记[集群游戏时钟](../../clock/README.md#变更广播)时，`<namespace>.clock.revision` 用于 Core NATS 广播。该主题只传版本号，不进入 JetStream 或 Actor 邮箱，不计入业务消息统计。
- 命名空间按环境和集群隔离。Subject 为 `<namespace>.<global|target>.<normal|reliable>.<事件名>`，玩家编号在信封中。只有可靠消息写入业务流。
- `mote-default_GLOBAL` 使用 Limits，默认保留 7 天。每个服务共享一个 `service_<服务名>` 消费者。落后超过保留期会丢失历史消息。已有 Consumer 过滤条件冲突时启动失败，先协调消费进度和配置迁移，避免滚动更新覆盖其他节点的订阅。
- `mote-default_TARGET` 使用 WorkQueue 和 `gateway` 消费者。单个节点为每个持久消费者启动 `workers` 个拉取任务，`max_pending` 在同一消费者的所有节点间共享。
- 发布服务目录前只建立普通订阅并校验持久消费者。收到 `app.ReadySignal` 后才执行普通事件回调、拉取可靠事件。启动回滚时普通事件可能丢失，可靠事件保留在流中等待其他节点接管。
- 业务超时默认 10 秒，JetStream 的 `AckWait` 为两倍业务超时。若回调超时仍未返回，框架每隔一个业务超时时间发送一次 `InProgress`，最多三次。按默认值，约在第 10、20、30 秒续期，约第 50 秒起仍未确认的消息可被重投。续期不会延长业务上下文的截止时间。
- 发布确认只表示 JetStream 接收消息。处理方法返回 nil 后才确认消费。失败按 `retry_delay` 重投，超过预算将原文、来源和错误转存到 `mote-default_FAILED`，写入获确认才确认原消息。失败流和玩家流不自动过期，需监控磁盘。消息可能重复，消息系统的去重窗口无法替代业务幂等。
- 可注入 `mq.Snapshot` 获取累计发布、处理、失败、重投、转存次数及当前在途数量。停服解绑本机订阅并等待在途回调，保留共享的持久化进度。

## 验证

```powershell
go test ./framework/event ./framework/transport/mq ./framework/actor
go test -race ./framework/transport/mq
```

[集成测试](mq_test.go) 在本机随机端口启动独立的 NATS Server，使用临时存储。PATH 中没有 `nats-server` 时只跳过依赖真实服务器的用例。
