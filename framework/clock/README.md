# GameClock 游戏时间

用于活动开放、每日刷新、体力恢复等游戏规则。真实时间直接用 Go 的 `time` 和 `context`。UID、Registry、日志、网络心跳和请求超时始终使用真实时间。

## 单点接入

在入口创建一次，只将只读接口交给 DI。各服务直接继承同一个时钟。

```go
game, control := clock.New()
builder := app.NewBuilder().Add(di.Supply(game))
```

业务构造器接收 `clock.GameClock`。无需调时时可用 `game, _ := clock.New()`。管理入口保留 `control`，普通业务无法从只读接口取得控制器。

```go
func (a *PlayerActor) Constructor(game clock.GameClock) {
    a.clock = game
}
```

一次业务判断尽量只读取一次 `Now()`，以免两次读取跨过刷新边界。`Now()` 返回 UTC 时间，业务按区服时区计算日期。`Unix()` 和 `UnixMilli()` 分别返回秒和毫秒。判断活动剩余时长用 `end.Sub(game.Now())`，`time.Until(end)` 会按系统时间计算。

## 单点调时

| 调用 | 效果 |
| --- | --- |
| `control.Advance(24 * time.Hour)` | 立刻前进 24 个游戏小时，暂停时也生效。负时长返回 `ErrBackward` |
| `control.SetRate(2500)` | 从当前游戏时刻开始按 2.5 倍速运行。千分比范围为 0～1,000,000，越界返回 `ErrRate` |
| `control.Pause()` | 冻结游戏时间，等同于设置倍率为 0 |
| `control.Resume()` | 恢复暂停前的倍率，反复暂停或恢复不会覆盖原倍率 |
| `control.SetRate(clock.NormalRate)` | 回到 1 倍速，保留已经快进的时长 |
| `game.Rate()` | 当前倍率的千分比，暂停时返回 0 |

测试可以从指定时间暂停启动，直接跨过活动边界。

```go
start := time.Date(2026, 12, 31, 23, 59, 59, 0, time.UTC)
game, control := clock.NewPaused(start)
if err := control.Advance(2 * time.Second); err != nil {
    return err
}
fmt.Println(game.Now().Format(time.RFC3339)) // 2027-01-01T00:00:01Z
control.Resume() // 首次恢复以 1 倍速运行。
```

## 集群同步

同一游戏环境的 Pod 共用 Redis 中的一份 [Snapshot](snapshot.go)。每个 Pod 只在启动、校准和管理操作时访问 Redis，业务调用 `GameClock.Now()` 始终在本地计算。时钟与 Registry 的后端选择互相独立，无需 MongoDB。同时注册 [MQ](../transport/mq/README.md) 时，DI 自动提供 `clock.Notifier`，复用节点的 NATS 连接。

### 首次建档

用已有的 `redis.UniversalClient` 创建 [RedisStore](redis.go)。客户端由调用方关闭，建议启用 `ContextTimeoutEnabled` 并设置连接、读写超时。

```go
store, err := clock.NewRedisStore(client, "mote-test")
if err != nil {
    return err
}
// 仅新环境首次部署时执行一次，已有记录返回 clock.ErrConflict。
return store.Initialize(ctx)
```

记录保存在 `{mote-test}:clock:state`，初始为当前系统时间、1 倍速、版本 1，无 TTL。请将该键排除在普通缓存清理之外，配置合适的 Redis 持久化和备份。**启动脚本不要在每次缺键时自动初始化**，否则清库可能使游戏日期回退。

### 节点启动

各 Pod 使用同一个 Redis 和注册域名创建 `store`，启动时直接加载已有记录。只给受信任的管理入口设置 `AllowChanges: true`。所有接入共享时钟的节点都会遵循已提交的计划。

```go
shared, err := clock.NewCluster(store, clock.Options{})
if err != nil {
    return err
}
b := app.NewBuilder().WithMode(app.Cluster).
    AddService(player).WithServices("player")
shared.Register(b)
node, err := b.Build()
if err != nil {
    return err
}
return node.Run(ctx)
```

`Register` 在根容器登记同步任务与只读接口。业务仍注入 `clock.GameClock`，构造阶段只保存引用，从组件 `Start` 起读取。首次加载失败时应用回滚，停服时取消后台同步。不要同时登记单点时钟。

### 变更广播

已使用 `mq.Register(b, mq.Config{})` 的节点只需调用一次 `shared.Register(b)`，两者顺序不限。启用 MQ 时先启动连接，再订阅 `<mq.namespace>.clock.revision` 并读取初始计划。停服时先退订时钟，再关闭连接。使用同一计划的节点应配置相同的 Redis 键、MQ 命名空间和轮询周期。

管理端成功提交后，通过 Core NATS 向每个在线节点广播版本号。收到更高版本会唤醒后台校准，合并重复刷新，从 Redis 读取完整计划。广播不会改变计划生效时间。漏收或发布失败时仍按轮询周期恢复。广播属于基础设施通知，无需声明 Actor 或业务事件。

显式指定的 `Options.Notifier` 优先。没有广播器时只轮询。直接调用 `shared.Start(ctx)` 不经过 DI，只使用显式传入的广播器。

### 管理端调时

管理端用 `clock.Options{AllowChanges: true}` 创建并启动自己的 `shared`。先读取计划，提交时带上操作人看到的版本。

```go
if err := shared.Refresh(ctx); err != nil {
    return err
}
revision := shared.Snapshot().Revision
return shared.Advance(ctx, revision, 24*time.Hour)
```

同样支持 `SetRate(ctx, revision, 2500)`、`Pause(ctx, revision)` 和 `Resume(ctx, revision)`。集群快进以整毫秒为单位。返回成功表示 Redis 已确认提交，变更在 `Snapshot().Next.RealMillis` 指定的 UTC 毫秒时刻生效。

1. 管理端默认提前两个轮询周期提交计划。默认 `PollInterval` 为 5 秒，即提前 10 秒。所有节点应配置相同周期，并保持机器时钟同步。
2. Redis Lua 原子比较版本并提交。版本不匹配返回 `ErrConflict`，已有待生效计划返回 `ErrPending`。提交超时后先核对快照，重试时沿用原版本，直接拿新版本重试会再次快进。
3. 各节点加载当前锚点和下一锚点，在本地按生效时刻切换。重启时能恢复待生效计划、暂停点和恢复倍率。收到广播后提前加载计划，漏收时由轮询恢复。
4. 可通过 `Options.OnChange` 在后台接收生效通知。回调应快速返回，例如唤醒调度器。首次加载已生效状态时不补发，断线期间的多个版本可能合并，不能依赖它逐笔发奖。

### 断线与恢复

| 情况 | 处理 |
| --- | --- |
| Redis 暂时不可用 | 已运行节点沿用本地计划。恢复后轮询校准。管理端无法确认写入时不提前修改本地时间 |
| Redis 缺键或内容损坏 | 返回 `ErrMissing` 或 `ErrInvalid`。新节点启动失败，已有节点保留最后一次有效计划。应从可信备份恢复并核对版本 |
| 网络分区期间错过暂停或减速 | 本地时间不会回退，读数暂时停在已到达的下界。若共享时间仍落后，`Refresh` 返回 `ErrAhead`，关键结算应暂停提交。恢复倍速或快进使共享时间追上后解除 |

延迟生效只能减少正常网络下的切换偏差。跨节点结算仍需独立的周期标识和幂等约束。

## 运行边界

- 用本机单调时长推进。变速时先按旧倍率结算，再切换锚点。正常读取只读原子快照，恰好遇到锚点切换时会短暂等待。单点无需后台协程，集群每个实例使用一个校准协程。
- 快进只改变时间读数。跨越多个周期时，刷新、补发和幂等结算由业务决定。暂停不会停止 Go 定时器或其他协程。
- 单点 `New()` 重启后重新取系统时间。无需调时的正式环境可直接用 `game, _ := clock.New()`，不连接时钟存储。

## 验证

```sh
go test -race ./framework/clock
go test ./framework/clock -run '^$' -bench 'Benchmark(Game|Cluster)Clock' -benchmem
```

默认测试使用进程内 Redis 模拟器。将 `MOTE_TEST_REDIS` 指向独立测试实例后，可运行 `go test -race ./framework/clock -run '^TestExternalRedisClock$' -count=3`，验证多个时钟实例并发提交、定期同步和重启恢复。
