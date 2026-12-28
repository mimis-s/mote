# ActorRef 与 ActorContext

`actor.Ref` 标识目标，`actor.Context` 是当前方法的执行凭证。已激活的同组 Actor 在当前协程同步调用，无需消息队列、序列化和网络连接。调用方负责取得执行组的独占权。执行组调度、按需激活、跨节点路由和引用生成器仍在[设计中](../../docs/server/deployment.md#actor-同步调用)。

## 源码导航

| 文件 | 职责 |
| --- | --- |
| [ref.go](ref.go) | `Ref` 和 `TypedRef` 表示目标身份 |
| [context.go](context.go) | 读取当前调用身份、截止时间和按需生成的 CallID |
| [call.go](call.go) | `Run` 接收根请求，`Call` 调用组员，定义请求参数和错误 |
| [execution.go](execution.go) | 在内部管理对象池、执行令牌、活跃调用栈和重入检查 |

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

由受信入口调用 `actor.Run`。示例中传入已验证的入口和请求编号，成员表由调用方提前创建，真实执行组应长期持有并复用它。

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

## 同组调用压测

Windows amd64，Intel i7-11700，Go 1.26.1，GOMAXPROCS=16。每项跑 3 轮，每轮基准目标时长 1 秒，取中位数。使用已激活实例和整数参数，背包方法更新计数器。下表每次操作包含该行完整调用链，耗时为整条链的平均值。

| 场景 | 每次操作耗时 | B/op | allocs/op |
| --- | ---: | ---: | ---: |
| 直接调用 Go 背包方法，禁止内联 | 1.36 ns | 0 | 0 |
| Player → Bag | 75.87 ns | 0 | 0 |
| Player → Bag，读取 Self、Caller、Origin、RequestID | 124.2 ns | 0 | 0 |
| Player → Hero → Bag | 142.2 ns | 0 | 0 |
| 同一请求顺序调用 Bag 10 次 | 705.6 ns | 0 | 0 |
| 嵌套至 16 层，含根帧 | 1,380 ns | 0 | 0 |
| 拒绝进入仍在栈中的 Actor | 39.81 ns | 0 | 0 |
| 根请求进出及一次 Bag 调用，已有 RequestID | 158.4 ns | 0 | 0 |
| 同上，生成 RequestID | 974.4 ns | 0 | 0 |
| 同上，另由 Bag 读取并生成 CallID | 1,950 ns | 0 | 0 |

16 个并发工作协程各自持有独立状态，每个根请求携带已有编号并调用背包 10 次。中位数为每个请求 127.5 ns 的摊销墙钟时间，约 784 万个请求/秒。该数字表示多核总吞吐，不能作为单请求延迟。

**累计分配验证**　在独立测试进程中设 GOMAXPROCS=1，预热后对比 `runtime.MemStats.Mallocs` 和 `TotalAlloc`。一个根请求内调用 100 万次，以及 10 万个根请求各调用 10 次，两种场景都复用实例和已有请求编号。各测 3 轮，每轮各自累计分配 **0 次、0 字节**。

**适用范围**　同组基准包括引用展开、成员表查询、类型断言、重入检查、令牌切换和方法执行。根请求另含池的借还。连续发号受 UID 每 4 ms 最多 4096 个编号的限制。首次建组、池未命中、业务对象分配、日志、接口逃逸及跨进程传输可能产生分配。没有测量邮箱等待或完整游戏服务器吞吐。

```powershell
go test ./framework/actor -run '^$' -bench . -benchmem -benchtime=1s -count=3
go test ./framework/actor -run '^TestAllocationTotals$' -cpu=1 -count=3 -v
go test -short -race -shuffle=on -count=5 ./framework/actor
```
