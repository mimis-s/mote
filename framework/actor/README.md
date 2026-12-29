# ActorRuntime、执行组与邮箱

`Runtime` 管理服务内的 Actor 实例。`ExecutionGroup` 保证组内串行执行，`Mailbox` 负责排队，`Limiter` 限制整个服务的并发与积压。

[注册与激活](#注册与激活) · [请求分发](#请求分发) · [组内调用](#组内调用) · [本地事件](#同组本地事件) · [执行组与邮箱](#executiongroup-与-mailbox-调度设计) · [服务额度](#服务额度与热更新) · [源码导航](#源码导航) · [压测结果](docs/benchmarks.md)

## ActorRuntime 节点架构

[![启动时按服务装配工厂，跨组请求经 Router 选址后由目标进程的 ActorRuntime 选择 Keyed 执行组或 Spread 实例](docs/actor-runtime.svg)](docs/actor-runtime.svg)

[查看 SVG 原图](docs/actor-runtime.svg) · [服务与工厂装配](../../docs/server/actor-factory.md) · [Router 节点选择](../router/README.md)

每个进程共享一个 [Runtime](runtime.go)。启动时，[泛型工厂](factory.go) 在所属服务的 DI Scope 中完成依赖装配。运行时按 Kind 找到工厂和执行组策略。Router 只负责选节点，实例选择由目标节点完成。

| 策略 | 如何选实例 | 生命周期 |
| --- | --- | --- |
| Keyed | 按执行组类型和业务 ID 查询分片表，Player、Bag、Hero 复用同一玩家组 | 玩家按需激活，分片轮询回收空闲组。地图由业务显式创建和销毁 |
| Spread | 从固定实例池随机抽取两个实例，比较各自的原子负载计数，优先选择负载较低的一方 | 服务启动时预建。异常时隔离故障实例，按类型决定是否重建 |

### 注册与激活

节点根容器登记 `b.Add(di.Single[*actor.Runtime]())`。使用统一入口跨组调用时注册 [Registry](../registry/README.md) 和 [Router](../router/README.md)，单点模式使用本地目录。跨节点调用还需注册 [ClientCache](../transport/rpc/README.md)。所有进程用 `AddService` 登记完整的逻辑服务清单，用 `WithServices` 选择当前进程要启动的服务。

服务在 `Declare` 中一次性声明默认选址策略、执行组和工厂，使用 `Register` 登记本地依赖。下面两个工厂通过参数类型推导得到相同的依赖集合。

```go
type PlayerDeps struct {
    Log *slog.Logger
}

type PlayerActor struct {
    ID int64
    Deps *PlayerDeps
}

type BagActor struct{ ID int64 }
type PlayerService struct{}

func (PlayerService) Name() string { return "player" }
func (PlayerService) Register(scope *di.Container) error {
    return scope.Add(di.Supply(slog.Default()),
        di.ScopeProvide(actor.LimitSection("player_limits")))
}

func (PlayerService) Declare() (app.Declaration, error) {
    return actor.Declare(router.Balanced, actor.Definition{
        Role: actor.Player, Strategy: actor.Keyed, IdleTimeout: 10 * time.Minute,
        Members: []actor.Member{
            actor.Factory("game.Player", func(_ context.Context, id int64, deps *PlayerDeps) (*PlayerActor, error) {
                return &PlayerActor{ID: id, Deps: deps}, nil
            }),
            actor.Factory("game.Bag", func(_ context.Context, id int64, _ *PlayerDeps) (*BagActor, error) {
                return &BagActor{ID: id}, nil
            }),
        },
    })
}
```

### 逻辑路由与本地工厂

以 `AddService(PlayerService{}, GatewayService{}).WithServices("gateway")` 为例，Gateway 节点在构建时调用两个服务的 `Declare`，只执行 Gateway 的 `Register`。Player 的依赖不会解析，工厂不会执行，Registry 也只发布本机启用的服务。

- `r.LookupRoute("game.Bag")` 和 `r.LookupRoute("game.Player")` 都返回 `RouteInfo{Service: "player", Policy: router.Balanced}` 和 `true`。每个 Runtime 在构建时建立只读索引，查询无锁，未知类型返回 `false`。重复 Kind 会使构建失败。
- `LookupRoute` 返回服务声明的默认策略。调用时 Runtime 按来源服务和目标服务读取当前配置。
- 路由表不缓存 Pod 地址。停服只撤下实际节点，逻辑归属保留。单点和集群使用同一份声明，Actor 路由无需自定义 Protobuf Option。
- 手动构建 DI 容器或仅登记本地工厂时仍可用 `actor.Register`，该方式只提供本机可见的默认 Balanced 路由。同一服务使用 `Declare` 后请移除旧的 `actor.Register` 调用，避免重复登记。

### 实例激活

- 组内首个 Kind 标识执行组。访问任一成员都按相同业务 ID 激活整组。工厂按声明顺序执行，失败时逆序关闭已创建的成员。实现 `io.Closer` 的实例由 Runtime 释放。构造失败的工厂须自行清理未交付的资源。
- **Keyed** 使用 64 个分片。同一编号只有一个创建者，工厂在锁外运行，激活占用服务并发额度。网关根入口和玩家访问公共组可以在服务等待预算内等待激活。Gateway 调 Player 和公共组互调遇到激活冲突返回 `ErrBusy`。
- `IdleTimeout` 默认关闭。每秒检查一个分片，约 64 秒扫完。组进入空闲时记录运行秒数。回收和准入共用组锁，释放完成后才移除索引。异常组隔离后按原激活策略处理。
- 地图、比赛使用 `Explicit: true`，在执行组外用 `r.Create(ctx, ref)` 和 `r.Destroy(ctx, ref)` 控制生命周期。迟到的请求返回 `ErrNotFound`。销毁排空超时后旧组保持关闭，需再次调用 Destroy 完成释放。
- **Spread** 设置 `Role: actor.Public, Strategy: actor.Spread, PoolSize: 32`，只登记一个成员。工厂收到从 1 开始的槽号，处理请求时从 `c.Self().ID` 取得逻辑业务编号。业务数据不能依赖请求始终命中同一槽。
- 正常随机比较两个槽，跳过祖先组、故障槽和不允许等待的忙组，最多检查 8 个槽。首次准入遇到队满、已关闭或立即调用冲突时最多尝试一个备用槽。业务方法一旦执行就不再补选。异常槽释放后由节点维护协程在后续轮询中补建。

### 请求分发

**每个 RPC 只生成一个业务方法。** 生成引用通过 `actor.Invoke` 从当前执行组取得 Runtime，框架自动选节点。服务名、默认策略、Keyed 和 Spread 由 Go 声明。

| 目标 | 执行路径 | 框架内部选址 |
| --- | --- | --- |
| 当前组成员 | 按完整 Ref 查成员，压入子帧直接调用，无排队、序列化或拨号 | `Local=true`，Target 为空 |
| 本机其他组 | Router 选中本机，Runtime 选择实例，按目标组规则准入 | `Local=true`，Target 为本机 |
| 远端节点 | Router 选址，ClientCache 复用连接，标准 gRPC 方法进入对端 `actor.Receive` | `Local=false`，Target 为最终节点 |

**生成强类型引用。** [背包示例](../../cmd/protoc-gen-mote/testdata/bag.proto)只有一个 `BagActor.ConsumeItem` 方法。按[生成命令](../../docs/protocol.md#生成和验证)得到 [Go 适配器](../../cmd/protoc-gen-mote/testdata/bagpb/bag_mote.pb.go)。以下 `pb` 指生成包。

```go
// 业务代码只需要玩家 ID 和当前调用帧。
bag := pb.NewBagRef(playerID)
out, err := bag.ConsumeItem(c, &pb.ConsumeRequest{Count: 1})
```

**启动时配置节点选择。** 在节点根容器登记已加载的 `*config.Config`，例如 `b.Add(di.Supply(cfg))`。以下配置只影响 Gateway 调 Player 的方向，`gateway` 和 `player` 对应各自的 `Service.Name()`。

```yaml
actor:
  routes:
    gateway:
      player: affinity
```

- `affinity` 首次按负载选节点。调用成功后，来源执行组保存最近一次亲和调用的目标服务、业务 ID 和节点身份。同会话内按玩家 ID 复用，Player、Bag 等同服务成员共享记录。节点撤下、换代或不可选时重新选址，成功后更新。会话组销毁时释放记录。
- `balanced` 每次按负载选节点。同组调用无论策略如何始终直调。
- `direct` 适用于地图等固定归属。启动时用 `b.Add(di.Supply(actor.OwnerResolver(resolveOwner)))` 提供归属查询。缺少有效归属或目标不可用时返回错误，不自动换节点。Go 中声明为 Direct 的服务禁止降级。

省略配置时沿用目标服务的 Go 声明。启动和热更新时校验服务名及策略，配置错误会阻止启动或保留上次生效的配置。选址在发送之前完成，业务报错或 RPC 结果未知时不会自动重放。

`BagRef` 仅占 8 字节。方法自动填充 gRPC 路径。请求对象按只读使用，响应应与目标 Actor 的可变状态隔离。

- 只有成员表未命中才进入 Router。重入、类型错误、业务返回的 `ErrNotMember` 都直接返回。单独使用底层 `actor.Run` 时没有绑定 Runtime，只支持同组调用。
- 远端框架错误可用 `errors.Is` 判断，保留 gRPC 状态码及 `rpc.StageOf` 投递阶段。普通业务错误不会仅因状态码相同而被识别成 Actor 错误。

**框架底层入口**

| 入口 | 适用范围 |
| --- | --- |
| `r.Run(ctx, req, handler)` | 受信的 Gateway 根请求。其他角色不能通过此入口建立调用树 |
| `actor.Call(c, ref, method, in)` | 同组强类型直调，复用当前执行环境 |
| `r.Call(c, ref, handler)` | 已知在本进程的跨组调用，目标组独立准入 |
| `r.Route(c, ref, req, local, remote)` | 通过 Router 选节点。远端回调用收到的上下文调用 gRPC，并原样返回错误 |
| `r.Receive(ctx, from, kind, handler)` | 经 RPC 鉴权的服务端适配器，调用角色来自受信鉴权结果，Kind 来自方法定义 |

`Handler` 在获得执行权后收到当前实例和 Context，二者仅限本次同步调用使用。逻辑身份、活跃栈和 16 层预算跨进程延续，槽号和执行权留在本机。跨节点上游必须通过 RPC 的 `Authorize` 验证角色、会话及归属，业务适配器负责调用具体的 Protobuf 方法。可运行示例见 [本地分发与 gRPC 回环测试](dispatch_test.go)。

停服时先拒绝新的外部请求、取消后台补池，再撤下目录并等待在途请求、激活和回收结束。Spread 后台补建单个实例最多给工厂 30 秒，工厂应响应上下文取消。等待超时保留服务依赖，可重试 `StopService` 或 `Stop`。节点按服务注册的逆序逐个排空，最后由 Runtime 取消路由配置订阅。建议按公共服务、Player、Gateway 顺序注册，让入口先停止。

## gRPC 服务自动注册

在 `Service.Declare` 中使用生成的工厂。将原先的 `actor.Factory(pb.BagKind, newBag)` 改成 `pb.BagFactory(newBag)`，移除手写的 `pb.RegisterBagActorServer`。生成工厂会在编译时检查 `*BagActor` 是否实现 `pb.BagHandler`。只供本地调用的成员仍用 `actor.Factory`。

```go
func (PlayerService) Declare() (app.Declaration, error) {
    return actor.Declare(router.Balanced, actor.Definition{
        Role: actor.Player, Strategy: actor.Keyed,
        Members: []actor.Member{
            actor.Factory("game.Player", newPlayer),
            pb.BagFactory(newBag),
        },
    })
}
```

在节点启动层一次性配置入口。下例假设已登记 Runtime、Registry 和服务。客户端仍使用 Router 和 ClientCache，见 [RPC 接入](../transport/rpc/README.md)。

```go
rpc.RegisterFromConfig(b) // 已登记时复用，不重复添加。
actor.RegisterGRPC(b, actor.GRPCOptions{
    Authorize: authorize,
    Role:      roleFromPeer,
    Options:   []grpc.ServerOption{grpc.Creds(serverCreds)},
})
```

- `Authorize` 使用 `rpc.Authorize` 校验受信对端、方法、调用栈及业务代次。`Role` 通过 `func(context.Context) actor.Role` 从服务端已认证身份解析角色。不要从请求字段推断角色。本机需要监听时，缺少任一回调都会导致启动失败。
- 集群中，每个节点仅为本机启用的生成工厂登记适配器。一个 Kind 注册一次，与 Keyed 实例数或 Spread 槽数无关。单点或只有本地工厂的节点不建 Server、不占端口。
- 所有服务预热后才启动 `rpc.Listen`，监听成功后发布服务目录。端口占用会回滚启动。运行中监听异常退出会撤下节点并停服。
- 单独停止 Service 时，已有连接上的新请求会收到未执行标记，其他服务继续运行。整个节点停服时排空请求并关闭共享 Server。

[自动注册实现](grpc.go) · [真实 TCP 回环、回滚与停服测试](../../cmd/protoc-gen-mote/grpc_test.go) · [生成命令](../../docs/protocol.md#生成和验证)

## 组内调用

下面用只在组内使用的整数参数演示底层 `actor.Call`。使用 Protobuf 的业务可以直接用上面的生成引用。可运行用例覆盖[同组调用、身份与编号](actor_test.go)、[环境复用与隔离](runtime_test.go)和[分配与性能](benchmark_test.go)。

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

## 同组本地事件

`actor.On` 也支持 [全局和玩家定向事件](../transport/mq/README.md)。这两类事件由 NATS 传递，单点和集群共用相同的 JSON 信封。

一个调用方需要通知多个同组 Actor 时，使用 `actor.On` 和 `actor.Publish`。调用方需要返回值时，继续使用 `actor.Call` 或生成引用。

```go
// 事件按值传递，切片、映射和指针引用的数据应视为只读。
type ItemAdded struct {
    actor.LocalEvent       // 本地事件标记。
    ItemID           int64 // 道具编号。
    Count            int64 // 增加数量。
}

func (a *TaskActor) OnItemAdded(ctx actor.Context, e ItemAdded) error {
    a.Progress += e.Count
    return nil
}

// 在同一个 actor.Definition 的 Members 中按顺序注册。
members := []actor.Member{
    pb.BagFactory(newBag),
    actor.Factory("game.Task", newTask, actor.On((*TaskActor).OnItemAdded)),
}

// 在 BagActor 的业务方法中同步发布，调用方应处理返回的错误。
return actor.Publish(ctx, ItemAdded{ItemID: 10001, Count: 10})
```

- **注册**　方法表达式推导订阅者和事件类型。生成的工厂也可直接传入 `actor.On(...)`，已有项目使用新版 `protoc-gen-mote` 重新生成即可，协议无需改动。重复订阅同一事件、空方法和指针事件会在声明时被拒绝。
- **分发**　同一组类型的所有实例共享一张只读订阅表。发布者按 `Members` 顺序同步调用本组实例，不进邮箱。嵌套事件先执行完再继续外层分发。无人订阅返回 `nil`，首个错误终止后续分发，已执行的业务变更不会自动回滚。
- **调用边界**　订阅者的 `Caller()` 是发布者，沿用请求身份和 16 层深度预算。订阅者及其子调用只能访问本组。回调仍在栈中的发布者会返回 `ErrReentrant`。若任务需要背包总量，可在事件中携带变更后的数值，或由上层在背包方法返回后发布。

[同步分发实现](event.go) · [生成工厂示例](../../cmd/protoc-gen-mote/invoke_test.go) · [与直接调用的性能对比](docs/benchmarks.md#本地事件与直接调用)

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

## ExecutionGroup 与 Mailbox 调度设计

[![玩家命令和业务事件在 Gateway 共用一个邮箱，Player 组内直接调用，公会、地图和比赛各自排队](docs/execution-group.svg)](docs/execution-group.svg)

[查看 SVG 原图](docs/execution-group.svg) · [组内调用规则](../../docs/server/architecture.md#调用与执行规则) · [玩家事件投递](../../docs/server/deployment.md#玩家事件投递)

已实现图中的**本地执行与准入规则**。蓝色箭头表示请求路径，橙色虚线表示玩家事件回到网关的设计。[MQ 投递](../transport/mq/README.md)已接入，网络网关和集群会话归属见[投递设计](../../docs/server/deployment.md#玩家事件投递)。

| 路径 | 如何执行 | 繁忙时 |
| --- | --- | --- |
| 网关根请求 | 每位玩家一个 Gateway 组，空闲时直接在调用协程执行 | 已运行则排队，队满或无额度时拒绝 |
| Gateway → Player | 复用调用协程，Player 没有邮箱 | 立即返回 `ErrBusy` |
| Player → Hero → Bag | 同组通过 `actor.Call` 直接调用 | 活跃路径重复进入返回 `ErrReentrant` |
| Player → 公共组 | 玩家保持执行权，目标空闲时直接执行 | 允许有界排队 |
| 公共组 → 其他公共组 | 仅当目标空闲且能立即取得额度时直接执行 | 立即返回 `ErrBusy`，避免双方循环等待 |

空闲组取得服务额度后直接执行首条消息。首条返回时若有排队请求，才启动消费协程，沿用当前额度按入队顺序处理。首条调用方无需等待队列清空。

组间通过目标组的 `Call` 进入，沿用 Origin、RequestID 和真实截止时间。组内与跨组共用 16 层深度预算，禁止返回仍在执行的祖先组。禁止公共组同步调用玩家、玩家直调其他玩家。不要持有执行权循环重试。

### 接入示例

每个服务只创建一次限制器，每个业务键只创建一个执行组。下例省略了实际业务，完整的玩家、公会、英雄和背包示例见 [benchmark_test.go](benchmark_test.go)。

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

| 要了解的行为 | 实现 | 测试 |
| --- | --- | --- |
| 引用、请求、错误和组内调用 | [actor.go](actor.go) | [actor_test.go](actor_test.go) |
| 本地事件订阅与同步发布 | [event.go](event.go) | [event_test.go](event_test.go) |
| 调用身份、帧复用与重入保护 | [context.go](context.go) | [上下文](actor_test.go) · [令牌与复用](runtime_test.go) |
| 服务注册、泛型工厂与启停 | [factory.go](factory.go) · [runtime.go](runtime.go) | [runtime_test.go](runtime_test.go) |
| Keyed 激活与回收、Spread 选槽与补建 | [instance.go](instance.go) | [instance_test.go](instance_test.go) |
| 统一调用、Router 选址和 RPC 调用栈 | [invoke.go](invoke.go) · [dispatch.go](dispatch.go) | [dispatch_test.go](dispatch_test.go) |
| 执行组准入、邮箱、取消与排空 | [group.go](group.go) · [mailbox.go](mailbox.go) | [group_test.go](group_test.go) |
| 服务并发额度、背压和热更新 | [limiter.go](limiter.go) | [limiter_test.go](limiter_test.go) |

## 测试与压测

在 64 并发、128 B 请求和 512 B 响应下，优化后的普通请求单点为 **504,696 TPS**，同机双进程集群为 **55,386 TPS**。[七档 TPS 与计算方法](../../README.md#mmo-actor-单点与集群-tps) · [P99、内存、GC 与复现命令](docs/benchmarks.md#protobuf-七档载荷)

在仓库根目录运行 `go test ./framework/actor`。并发检查用 `go test -race ./framework/actor`。

[Runtime 压测](docs/benchmarks.md#runtime-压测) · [MMO 调度与背压压测](docs/benchmarks.md#mmo-调度与背压压测) · [同组调用压测](docs/benchmarks.md#同组调用压测) · [压测用例](benchmark_test.go)
