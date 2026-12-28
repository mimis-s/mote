# Router 节点选择

Router 每次从 [Registry](../registry/README.md#查询服务) 读取一次只读快照，返回目标节点和 `Local` 标记。单点和集群共用同一套接口。同组调用直接在当前执行组完成，跳过选址。

| 场景 | 策略 | 节点失效时 |
| --- | --- | --- |
| Gateway 调用 Player，尽量复用只读缓存 | `Affinity`，传入会话上次成功的节点 | 回退到 `Balanced`，成功后由 Gateway 更新会话 |
| 活动查询可由任意副本处理 | `Balanced`，也是零值策略 | 跳过不可用节点，找不到候选时返回 `ErrUnavailable` |
| 地图或比赛的实时状态在指定进程 | `Direct`，必须传入节点身份 | 返回错误，由业务重新确认归属，绝不自动换节点 |

路由信息独立于 ActorRef。Router 不保存玩家归属、不复制服务目录，也不决定目标节点如何创建或复用 Actor。

## 接入

```go
b := app.NewBuilder()
registry.Register(b, registry.Config{})
router.Register(b)
```

构造函数注入 `*router.Router`。已持有 Registry 时也可直接调用 `router.New(reg, load)`。服务发布后开始选址。

```go
// preferred 由 Gateway 会话持有，首次请求可用 registry.Target{}。
route, err := r.Do(ctx, router.Request{
    Service: "player",
    Method:  "/game.Player/Login",
    Policy:  router.Affinity,
    Node:    preferred,
}, func(ctx context.Context, route router.Route) error {
    if route.Local {
        return callLocal(ctx)
    }
    return callRemote(ctx, route.Target)
})
if err == nil {
    preferred = route.Target
}
```

`callLocal` 和 `callRemote` 是调用方提供的分发函数。只需要选址时，用 `Select` 取得同样的 `Route`。

```go
activity, err := r.Select(router.Request{Service: "activity"})
world, err := r.Select(router.Request{Service: "map", Policy: router.Direct, Node: mapNode})
```

- `Node` 复用 `registry.Target`。按 MachineID 查询后核对服务、InstanceID 和 Generation，地址始终取自本次快照。单点的 MachineID 0 有效。
- 空服务、非法策略或 Direct 缺少身份返回 `ErrInvalid`。指定节点已换代或服务已撤下返回 `ErrUnavailable`。Registry 未运行、租约失效、快照过期时保留 Registry 的原始错误。
- `Do` 默认只执行一次。业务显式设置 `Retry: true` 时，Affinity 和 Balanced 仅在远端调用被本机 RPC 客户端于发送前拒绝时换一次节点。回调须原样返回本次 RPC 错误。重选沿用原上下文和截止时间，跳过原机器编号。调用方应沿用 CallID。没有备用节点时保留第一次拒绝错误。
- 本地业务失败、邮箱或执行组繁忙、结果未知、上下文取消、Direct 调用均不会触发换节点重放。

## 负载与熔断

只登记 Registry 时所有候选节点视为等负载。通过 [rpc.RegisterClientCache](../transport/rpc/README.md#clientcache-复用远端连接) 接入缓存后，本地负载默认记为零，远端自动读取 `cache.Load`。选址不创建连接，未访问的目标视为零负载并允许尝试。

若还要使用本地计数，可显式注入 `router.LoadFunc` 覆盖默认行为。例如已持有缓存和本地计数时，可以这样构造查询函数。

```go
load := router.LoadFunc(func(route router.Route, method string) (int64, bool) {
    if route.Local {
        return localInFlight.Load(), true
    }
    return cache.Load(route.Target, method)
})
b.Add(di.Supply(load))
```

[Client.RouteLoad](../transport/rpc/client.go) 读取本客户端到该节点的在途一元请求总量，并按方法判断熔断。已关闭、并发额度耗尽、冷却中或已有半开探测在途的客户端暂时不可选。选址不预占额度，最终由实际调用完成准入。

Balanced 随机抽取两个不同节点，选在途请求更少的一个。两者相差不超过 1 时优先本地。遇到不可用节点时沿目录补选，每个节点最多检查一次。只有一个可用节点就选它。正常只访问两个候选，全部不可用时需扫描整组。

## 选址压测

Windows amd64，Intel i7-11700，Go 1.26.1，GOMAXPROCS=16。每项运行 3 次，取中位数。使用正在运行的 Registry 和内存 Redis 构造目录，用原子计数模拟负载。计时包含快照读取和选址，不含拨号、RPC 网络、Actor 排队和业务处理。

| 串行场景 | 每次选址 |
| --- | ---: |
| Affinity 命中首选节点 | 89.59 ns |
| Affinity 首选节点换代后回退 | 165.1 ns |
| Direct 命中 | 78.67 ns |
| Direct 拒绝过期身份 | 44.68 ns |
| Balanced，1 / 16 / 128 / 1,024 个候选 | 99.81 / 167.5 / 152.0 / 146.7 ns |
| Balanced，128 个候选中 116 个不可用 | 672.9 ns |
| Balanced，128 个候选全部不可用 | 4.965 µs |

**MMO 混合流量**使用 128 个模拟远端和一个本机节点，16 个并发调用者按 70% Player 亲和、20% Activity 均衡、10% Map 定向选址。每次选择后更新并归还在途计数。并行吞吐约 **4,545 万次选址/秒**，墙钟耗时折合 22.00 ns/op。各场景均为 **0 allocs/op**。并行折算值只表示总体吞吐，单次耗时参考串行表。

```sh
go test ./framework/router -run '^$' -bench . -benchmem -benchtime=1s -count=3
```
