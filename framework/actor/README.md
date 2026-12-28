# Actor 执行组与邮箱

`ExecutionGroup` 保证同一组只有一个业务请求在执行。需要排队的组由 `Mailbox` 按需启动消费者。每个服务共享一个 `Limiter`，限制活跃组数和等待消息总数。

[服务额度与热更新](#服务额度与热更新) · [组内调用](#组内调用) · [MMO 压测](#mmo-调度与背压压测) · [同组调用压测](#同组调用压测)

## ExecutionGroup 与 Mailbox 调度设计

[![玩家命令和业务事件在 Gateway 共用一个邮箱，Player 组内直接调用，公会、地图和比赛各自排队](execution-group.svg)](execution-group.svg)

[查看 SVG 原图](execution-group.svg) · [组内调用规则](../../docs/server/architecture.md#调用与执行规则) · [玩家事件投递](../../docs/server/deployment.md#玩家事件投递)

已实现图中的**本地执行与准入规则**。蓝色箭头表示请求路径，橙色虚线表示玩家事件回到网关的设计。实际网络网关、MQ、按需激活和跨节点 Actor 选路仍在[设计中](../../docs/server/deployment.md#actor-同步调用)。

| 路径 | 如何执行 | 繁忙时 |
| --- | --- | --- |
| 网关根请求 | 每位玩家一个 Gateway 组，首条请求取得额度再启动消费协程 | 已运行则排队，队满或无额度时拒绝 |
| Gateway → Player | 复用调用协程，Player 没有邮箱 | 立即返回 `ErrBusy` |
| Player → Hero → Bag | 同组通过 `actor.Call` 直接调用 | 活跃路径重复进入返回 `ErrReentrant` |
| Player → 公共组 | 玩家保持执行权，等待目标邮箱的结果 | 允许有界排队 |
| 公共组 → 其他公共组 | 仅当目标空闲且能立即取得额度时直接执行 | 立即返回 `ErrBusy`，避免双方循环等待 |

组间通过目标组的 `Call` 进入，沿用 Origin、RequestID 和真实截止时间。组内与跨组共用 16 层深度预算，禁止返回仍在执行的祖先组。禁止公共组同步调用玩家、玩家直调其他玩家。不要持有执行权循环重试。

### 接入示例

每个服务只创建一次限制器，每个业务键只创建一个执行组。下例省略了实际业务，完整的玩家、公会、英雄和背包示例见 [mmo_test.go](mmo_test.go)。

```go
func runExample(ctx context.Context, edgeLimits, playerLimits *actor.Limiter) error {
    session := actor.Ref{Kind: "game.Session", ID: 80001}
    player := actor.Ref{Kind: "game.Player", ID: 10001}
    edge, err := actor.NewExecutionGroup(edgeLimits, actor.GroupConfig{
        Key: session, Role: actor.Gateway, Capacity: 64, Reserve: 4,
    })
    if err != nil { return err }
    group, err := actor.NewExecutionGroup(playerLimits, actor.GroupConfig{
        Key: player, Role: actor.Player,
    })
    if err != nil { return err }
    req := actor.Request{Self: session, Origin: session, RequestID: 12345}
    return edge.Run(ctx, req, func(c actor.Context) error {
        return group.Call(c, player, func(p actor.Context) error {
            // 在玩家组内处理请求。此时 p.Caller() 是 session。
            return nil
        })
    })
}
```

- `GroupConfig.Key` 使用主 Actor 的引用。共享组在 `GroupConfig.Members` 提供已激活实例，构造时复制索引。框架忽略根请求自带的成员表。调用方负责同一业务键的唯一组装和入口鉴权。
- `Run` 和 `Control` 是受信根入口。不得在业务方法中换用后台上下文绕过跨组检查。`Control` 只用于交接、下线等操作，依然遵守 FIFO。
- 排队期间取消会使消息失效，槽位在出队时回收。已经开始的业务必须实际返回才会释放执行权。处理方法应响应 `ctx.Done()`。
- 从组外调用 `Drain(ctx)` 封闭入口、排空已接收任务。等待超时不会强制解锁。业务 panic 返回带栈的 `ErrPanic`，当前组隔离，剩余请求收到 `ErrClosed`。恢复实例和事务回滚由上层负责。

## 服务额度与热更新

在服务的 `Register` 内调用 `scope.Add(di.ScopeProvide(actor.LimitSection("guild_limits")))`，由 DI 注入 `*actor.Limiter`。其他服务分别登记自己的配置段。无配置时使用以下默认值。

```yaml
guild_limits:
  concurrency: 256  # 普通执行名额，直接调用和消费协程都计入
  control: 8        # 额外的控制执行名额，也为服务总等待数增加 8 个控制位置
  pending: 4096     # 服务所有邮箱合计的普通等待上限
```

配置通过校验后下一次准入读取新值。缩容不抢占在途任务。手动创建使用 `actor.NewLimiter(actor.DefaultLimits())` 和 `SetLimits`。服务关闭前先排空各组，再释放限制器。

单邮箱默认容量 64，包含 4 个控制预留位。自定义容量且省略预留时，预留数为 `min(4, Capacity/4)`。普通额度耗尽后，控制任务可使用独立额度，使用该额度的消费者只接收控制任务。邮箱满返回 `ErrMailboxFull`，可用 `errors.Is(err, actor.ErrBusy)` 统一处理拒绝。服务总等待和并发额度耗尽返回 `ErrBusy`。

`group.Stats()` 提供执行状态、积压峰值、接收、完成、跳过、拒绝和 panic 次数。`limiter.Stats()` 提供普通与控制额度占用、总积压和服务级拒绝数。队列清空后消费者退出，无全局 Scheduler 或 ReadyQueue。持续积压的组可能长期持有名额，首版不保证严格公平。

## 源码导航

| 文件 | 职责 |
| --- | --- |
| [ref.go](ref.go) | `Ref` 和 `TypedRef` 表示目标身份 |
| [context.go](context.go) | 读取当前调用身份、截止时间和按需生成的 CallID |
| [call.go](call.go) | `Run` 接收根请求，`Call` 调用组员，定义请求参数和错误 |
| [execution.go](execution.go) | 在内部管理对象池、执行令牌、活跃调用栈和重入检查 |
| [group.go](group.go) | 组员、跨组权限、异常隔离和排空 |
| [mailbox.go](mailbox.go) | 按需消费、环形队列、取消与结果交接 |
| [limiter.go](limiter.go) | 服务额度、热更新与运行统计 |

## 组内调用

下面用手写的背包引用演示后续生成代码的调用方式。可运行用例覆盖[同组调用与重入](call_test.go)、[身份与编号](context_test.go)、[环境复用与隔离](execution_test.go)和[分配与性能](benchmark_test.go)。

```go
type bagKind struct{}

func (bagKind) ActorKind() string { return "mote.cluster.v1.BagActor" }

type BagRef struct {
    actor.TypedRef[bagKind] // 仅保存角色编号，服务名由类型决定。
}

type Bag struct {
    Count int64 // 可用道具数量。
}

func (b *Bag) Consume(ctx actor.Context, n int64) (int64, error) {
    if n <= 0 || b.Count < n {
        return 0, errors.New("扣除数量无效或道具不足")
    }
    b.Count -= n
    return b.Count, nil
}

func (r BagRef) Consume(ctx actor.Context, n int64) (int64, error) {
    return actor.Call(ctx, r.Ref(), (*Bag).Consume, n)
}
```

下例直接使用底层 `actor.Run`，调用方必须已取得独占执行权。正式接入用上面的 `group.Run` 负责串行和额度检查。

```go
bag := BagRef{10001}
req := actor.Request{
    Self:      actor.Ref{Kind: "mote.cluster.v1.PlayerActor", ID: 10001},
    Origin:    actor.Ref{Kind: "mote.cluster.v1.SessionActor", ID: 80001},
    RequestID: 12345,
    Members:   map[actor.Ref]any{bag.Ref(): &Bag{Count: 10}},
}
err := actor.Run(context.Background(), req, func(ctx actor.Context) error {
    _, err := bag.Consume(ctx, 2)
    return err
})
```

- `Ref` 按 Protobuf 服务全名和正数 `int64` 编号比较。`TypedRef[K]` 只占 8 字节，K 的零值必须能提供服务全名。
- `Members` 只允许放入当前组已激活的有效实例，执行中不得修改成员表。没有匹配的目标时返回 `ErrNotMember`，实例类型错误返回 `ErrActorType`。不能用两个并发的 `Run` 操作同一份玩家状态。
- 业务方法按值接收 `actor.Context`，可传给接收 `actor.ActorContext` 或 `context.Context` 的工具。标准上下文的截止时间、取消和取值方法转发给入口上下文。Actor 执行资格仅在当前帧有效。
- `Self()` 为当前 Actor，`Caller()` 为直接调用者。根帧省略 Caller 时默认使用 Origin。整棵树共享 `Origin()` 和 `RequestID()`。
- 入口省略 RequestID 时自动发号。`CallID()` 首次读取时调用 [UID](../uid/README.md) 并缓存成功结果。同一帧的上下文副本共享编号，出栈后清空。重试可传入原 CallID。未启动 UID 时自动发号会返回 `uid.ErrNotReady`。

## 执行权与重入

```text
Player                  帧 0   令牌 101
  └─ Hero               帧 1   令牌 102
      ├─ Bag            帧 2   令牌 103，返回后失效
      └─ Bag            帧 2   令牌 104，复用槽位
```

1. 每次进入根请求从 `sync.Pool` 借用执行环境。每个环境保留 16 个固定槽位，深度包含根帧。
2. 调用前用 CAS 校验当前令牌并取得栈操作权。只扫描活跃路径，拒绝 `Hero → Bag → Hero`，已出栈的 Bag 可再次进入。
3. 返回、报错或 panic 均恢复父帧，panic 继续向上传播。环境归还前清空引用，令牌序列跨请求递增，耗尽后淘汰环境。旧凭证无法读取后来复用同一槽位的身份。
4. 失效或挂起的上下文调用 `Call` 和 `CallID` 返回 `ErrInactive`，身份方法返回零值。若父帧在子调用仍执行时退出，框架隔离该环境，不再归还对象池。

严禁保存或跨协程使用 Actor 执行资格。CAS 只保护框架入口，无法阻止业务协程直接修改 Actor 字段，也不提供事务回滚。

## MMO 调度与背压压测

[压测用例](mmo_test.go)使用本地真实执行组、邮箱和限制器，角色、公会操作用计数器模拟。Windows amd64，i7-11700，Go 1.26.1，GOMAXPROCS=16。请求已有编号，不含网络、数据库、登录和跨 Pod 传输。

### 正常负载

直接调用从 Player 组入口进入 Hero → Bag。并行场景经过 Gateway 邮箱 → Player → 公会邮箱，公会返回后执行 Hero → Bag。每个并发客户端每次只发一条请求。下表是 3 轮中位数，所有请求均成功，逐一核对背包与公会执行次数。并行场景的吞吐按总墙钟时间计算，不能当作单条请求延迟。

| 场景 | 成功请求/秒 | B/op | allocs/op |
| --- | ---: | ---: | ---: |
| 单协程 Player 直接调用，含组准入和退出 | 319.1 万 | 0 | 0 |
| 16 个玩家各访问独立公会 | 96.2 万 | 96 | 5 |
| 16 个玩家访问同一个热点公会 | 76.3 万 | 73 | 4 |

### 混合过载

128 个模拟玩家连续发送命令，半数集中在同一公会，其余分布在另外 7 个公会。**刻意将公共服务限制为 4 个普通执行名额，每个公会只有 8 个普通排队位置**。拒绝后不重试。每轮 524,288 条，5 轮合计如下。

| 处理结果 | 请求数 | 占比 |
| --- | ---: | ---: |
| 成功执行 | 535,654 | 20.43% |
| 单公会队满 | 1,148,582 | 43.81% |
| 服务并发额度不足 | 937,204 | 35.75% |

单公会最大积压始终为 8。五轮成功吞吐中位数为 **49.2 万次/秒**，各轮成功请求 P99 的中位数为 **3.00 ms**。这组小额度用于验证过载拒绝，不能据此推算线上拒绝率或可承载的在线人数。

### 强制饱和与恢复

固定阻塞两个公会，占满全部两个公共服务名额，再填满两条队列共 16 个普通等待位置。64 个玩家额外发送 65,536 条请求。3 轮中每轮均有 16,384 条因队满被拒绝、49,152 条因额度不足被拒绝，均未修改业务计数器。解锁后，16 条已接收请求全部执行一次，64 个玩家各再发一次均成功，最终各服务执行名额和积压计数归零。

```powershell
go test ./framework/actor -run '^$' -bench '^BenchmarkMMO$' -benchmem -benchtime=1s -count=3
go test ./framework/actor -run '^TestMMOMixed$' -count=5 -v
go test ./framework/actor -run '^TestMMOBackpressure$' -count=3 -v
```

## 同组调用压测

Windows amd64，Intel i7-11700，Go 1.26.1，GOMAXPROCS=16。每项跑 3 轮，每轮基准目标时长 1 秒，取中位数。使用已激活实例和整数参数，背包方法更新计数器。下表每次操作包含该行完整调用链，耗时为整条链的平均值。

| 场景 | 每次操作耗时 | B/op | allocs/op |
| --- | ---: | ---: | ---: |
| 直接调用 Go 背包方法，禁止内联 | 1.231 ns | 0 | 0 |
| Player → Bag | 71.12 ns | 0 | 0 |
| Player → Bag，读取 Self、Caller、Origin、RequestID | 121.6 ns | 0 | 0 |
| Player → Hero → Bag | 139.8 ns | 0 | 0 |
| 同一请求顺序调用 Bag 10 次 | 724.9 ns | 0 | 0 |
| 嵌套至 16 层，含根帧 | 1,298 ns | 0 | 0 |
| 拒绝进入仍在栈中的 Actor | 35.93 ns | 0 | 0 |
| 根请求进出及一次 Bag 调用，已有 RequestID | 150.6 ns | 0 | 0 |
| 同上，生成 RequestID | 976.5 ns | 0 | 0 |
| 同上，另由 Bag 读取并生成 CallID | 1,950 ns | 0 | 0 |

16 个并发工作协程各自持有独立状态，每个根请求携带已有编号并调用背包 10 次。中位数为每个请求 141.4 ns 的摊销墙钟时间，约 707 万个请求/秒。该数字表示多核总吞吐，不能作为单请求延迟。

**累计分配验证**　在独立测试进程中设 GOMAXPROCS=1，预热后对比 `runtime.MemStats.Mallocs` 和 `TotalAlloc`。一个根请求内调用 100 万次，以及 10 万个根请求各调用 10 次，两种场景都复用实例和已有请求编号。各测 3 轮，每轮各自累计分配 **0 次、0 字节**。

**适用范围**　同组基准包括引用展开、成员表查询、类型断言、重入检查、令牌切换和方法执行。根请求另含池的借还。连续发号受 UID 每 4 ms 最多 4096 个编号的限制。首次建组、池未命中、业务对象分配、日志、接口逃逸及跨进程传输可能产生分配。没有测量邮箱等待或完整游戏服务器吞吐。

```powershell
go test ./framework/actor -run '^$' -bench . -benchmem -benchtime=1s -count=3
go test ./framework/actor -run '^TestAllocationTotals$' -cpu=1 -count=3 -v
go test -short -race -shuffle=on -count=5 ./framework/actor
```
