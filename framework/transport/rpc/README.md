# RPC

跨节点调用复用标准 gRPC 连接。同步方法立即调用，地图视野推送使用双向流自动合批。单点和同进程调用留在本地执行组。

[调用与熔断设计](../../../docs/server/deployment.md#rpc-熔断与批量发送) · [协议](../../../proto/mote/cluster/v1/) · [可运行的集成测试](rpc_test.go)

## 配置与热更新

**默认监听端口为 9100**。在节点构建前调用一次 `rpc.RegisterFromConfig(b)`，所有服务共享 DI 注入的 `*config.Live[rpc.Config]`。登记配置本身不会开启监听，单点本地调用可以跳过网络启动。

```go
b, err := app.NewBuilderFromArgs(os.Args[1:])
if err != nil {
    return err
}
rpc.RegisterFromConfig(b)
// 继续注册服务，最后调用 b.Build()。
```

不传配置文件时使用内置默认值，不启动轮询。使用 `--config node.yaml` 后，文件中可以省略整个 `rpc` 段，也可以只写 `rpc: {port: 9200}`。以下是完整默认值。

```yaml
rpc:
  port: 9100                   # 本节点 TCP 监听端口
  connections: 1               # 每个目标节点的连接数
  max_in_flight: 256           # 同一目标共享的一元请求并发上限
  timeout: 3s
  breaker:
    window: 10s                # 滚动窗口，分成十个时间桶
    min_requests: 20
    failure_rate: 0.5
    consecutive_failures: 5
    cooldown: 3s
    max_cooldown: 30s
    recovery_successes: 2
  push:
    queue_size: 1024           # 包括在途条目
    queue_bytes: 8388608       # 条目编码大小，单位为字节
    max_pending: 8             # 最多未确认批次数
    ack_timeout: 3s
  batch:
    max_count: 64              # 网关协议允许 1 到 64 条
    max_bytes: 65536           # 单条超出目标大小时独立发送
    max_delay: 1ms             # 组批时间预算，取空即发
```

[Config](../../config/README.md) 默认每 5 秒检查一次文件。删除字段或整个段会恢复对应默认值。显式指定的文件必须存在且是有效的非空 YAML。端口范围为 1 到 65535，故障比例大于 0 且不超过 1，最大冷却时间不能小于初始冷却时间。未知字段、非法数值和类型错误会导致首次构建失败，重载时保留上一份有效配置。

| 配置 | 对运行中对象的影响 |
| --- | --- |
| `port` | `rpc.Listen(live)` 先绑定新端口，再停止旧端口接入。已建立的连接继续使用。新端口被占用时记录错误并保留旧监听，可用 `ln.Addr()` 查询实际地址 |
| `connections` | 后台增建连接，失败时保留已有连接。缩容先停止分配新请求，待旧连接上的调用返回后关闭。推送流始终使用首条连接 |
| `max_in_flight`、`timeout` | 下一次调用读取新值，已进入的调用保留自己的截止时间。缩容后先等待在途额度归还 |
| `breaker` | 下一次统计或状态切换使用新阈值。时间桶跨度变化时清空旧桶。已开始的冷却不重新计时 |
| `push` | 入队、取批按新预算执行，缩容不主动清空积压。确认窗口放宽会唤醒发送器。确认超时在下一次启动或重置计时器时生效 |
| `batch` | 下一批按新条件截断，已发批次继续等待原序号确认 |

**集群地址**　`rpc.port` 负责本机监听，`registry.endpoint` 仍由注册中心在启动时发布。例如监听 `:9100` 时可发布 `10.20.1.8:9100`。直接公布 Pod 地址的集群变更端口时，需要同步更新公布地址并滚动重启节点。监听端口热切换不会自动改写注册中心或 Kubernetes Service。

## 接入节点

### ClientCache 复用远端连接

在已登记 Registry 的节点上，用 [ClientCache](cache.go) 按需获取共享客户端。节点级 DI 持有缓存并在停服时关闭它。服务通过构造器注入 `*rpc.ClientCache`。

```go
rpc.RegisterFromConfig(b) // 可选，省略时使用默认策略
rpc.RegisterClientCache(b, rpc.Policy{}, grpc.WithTransportCredentials(clientCreds))
router.Register(b)
```

在 `Runtime.Route` 的远程回调中，沿用收到的上下文和 Router 选中的 `registry.Target`。下面的 `pb` 表示业务的标准 gRPC 生成包，`req` 和 `resp` 由外层调用持有。

```go
remote := func(ctx context.Context, target registry.Target) error {
    client, err := cache.Get(ctx, target)
    if err != nil {
        return err
    }
    resp, err = pb.NewPlayerActorClient(client.Conn()).Login(ctx, req)
    return err
}
```

- **共享范围**　同一 `MachineID + InstanceID + Generation + Endpoint` 共用一个 Client。多个服务共享连接池和并发额度，熔断默认按方法隔离。调用方不要对缓存返回的 Client 调用 `Close`。
- **首次访问**　同一目标的并发请求共享一次创建。等待者可单独取消，创建任务沿用 RPC 超时上限。默认 gRPC 非阻塞拨号，首次请求仍可能等待网络连接。失败的创建不会缓存。
- **负载查询**　`cache.Load(target, method)` 只读已有负载。未创建连接时返回零负载并允许尝试。本地路由跳过缓存，纯单点运行不会启动回收协程。
- **失效与回收**　`Get` 和新连接发布前都检查本机 Registry 快照。首次访问远端后每 5 秒扫描已创建的客户端，移除下线、换代或地址变更的连接。目录暂不可用时保留连接并拒绝新获取。短暂断线由 gRPC 重连。
- **关闭边界**　`cache.Remove(target)` 可主动移除指定身份。移除时直接关闭连接，可能中断在途调用。结果为 `Unknown` 时禁止自动重放。使用长流的服务应先排空推送，再退出。手动创建 `rpc.NewClientCache` 时由创建者负责 `Close`。

[缓存并发与换代测试](cache_test.go) · [Actor 远程调用回环](../../actor/dispatch_test.go) · [Router 选址](../../router/README.md)

### 服务端与独立拨号

Actor 入口使用 [actor.RegisterGRPC](../../actor/README.md#grpc-服务自动注册) 自动装配。它复用本包的身份校验、监听配置和端口热更新。下面的手动方式适用于自行持有的 Server，请勿与自动入口绑定同一端口。

若需要单独管理连接，可从注册中心快照中的 `InstanceID`、`Generation` 和 `Endpoint` 构造 `rpc.Target`，直接调用 `rpc.Dial`。调用方负责关闭独立客户端。

```go
// 服务端由启动层提供本节点身份、传输凭证和授权函数。
options := rpc.ServerOptions(self, authorize)
server := grpc.NewServer(append(options, grpc.Creds(serverCreds))...)
if err := rpc.RegisterPush(server, deliver); err != nil {
    return err
}
// 在这里注册其他生成的 gRPC 服务。live 由构造器注入。
ln, err := rpc.Listen(live)
if err != nil {
    return err
}
return server.Serve(ln) // 在服务协程执行，停服时由持有者调用 GracefulStop。
```

`authorize(ctx, method, call)` 必须校验对端身份、来源权限、调用栈和业务代次。未提供授权函数时拒绝请求。框架检查目标进程、节点代次、元数据大小和调用栈深度。业务进入前的明确拒绝使用 `rpc.Reject`。禁止把已执行或下游调用失败的结果包装成未执行。

```go
client, err := rpc.Dial(ctx, target, rpc.Policy{Live: live},
    grpc.WithTransportCredentials(clientCreds))
if err != nil {
    return err
}
defer client.Close()

// 业务客户端通过生成的 NewXxxClient(client.Conn()) 建立。
callCtx := rpc.WithCall(ctx, &wire.Call{
    TargetId: roleID, RequestId: requestID, CallId: callID,
})
// 将 callCtx 传给生成的同步方法，按 rpc.StageOf(err) 处理结果。
```

| 投递阶段 | 调用方处理 |
| --- | --- |
| `NotExecuted` | 根据拒绝原因决定是否重新选址或退避。重试沿用原 CallID |
| `Unknown` | 写请求可能已经生效，使用业务幂等键查证 |
| `Completed` | 返回明确业务结果，包括业务拒绝 |

`Policy.Live` 由客户端及其推送流共享。代码中显式设置的非零 `Policy` 和 `PushConfig` 数值优先于 YAML，该字段不跟随热更新。省略 `Live` 时沿用静态参数与默认值。授权、凭证和回调始终通过代码传入。

默认每个目标允许 256 个在途一元调用，超时上限 3 秒，调用方更短的截止时间优先。熔断按方法隔离，最近 10 秒至少 20 个样本且故障率达到 50%，或连续 5 次故障时打开。初始冷却 3 秒并带随机抖动，半开只放行一个探测，连续成功两次恢复。失败后冷却翻倍，基础时间上限 30 秒。

### 连接与流控

- 默认每个目标复用一条连接。设置 `rpc.Policy{Connections: 2}` 可让一元调用在两条连接间轮询。所有连接共享同一份并发额度、熔断状态和统计，推送流固定使用第一条连接。连接增多会增加调度成本，优先用单连接验证实际负载。
- 客户端和服务端默认将 HTTP/2 接收窗口设为每条流 256 KiB、每条连接 2 MiB。在当前 gRPC 版本下，这能减少小包动态窗口探测。高带宽、高延迟链路需按实测调整。客户端可在 `Dial` 传入 gRPC 窗口选项，服务端可在 `ServerOptions` 返回的选项之后追加覆盖值。
- 调用元数据复用编解码临时空间。未启用追踪且没有已有出站标头时，直接追加一个二进制键值对。其他情况重建标头，仅写入本次调用信息和追踪字段。不要在调用期间修改只读引用和调用栈。
- 客户端使用 gRPC 的分级接收缓冲池。缓冲只用于解码，业务响应由调用方独占。若上游截止时间更早，一元调用沿用上游预算和取消信号。

## 网关推送

```go
push, err := client.OpenPush(nodeCtx, rpc.PushConfig{OnGap: markForSnapshot})
if err != nil {
    return err
}
if err := push.Enqueue(update, deadline); err != nil {
    // 队列满时不阻塞地图 Tick，记录错误并安排恢复。
    return err
}
push.Flush() // 本轮 Tick 结束时标记尾批，可选。
```

- **发送**　每个 Client 同时只允许一个受管推送流。使用节点生命周期的上下文。入队复制消息到有界环形队列，按现有数据取批，取空立即发送。64 条、64 KiB、1 ms、临近截止时间或主动刷新均可结束组批。超出批量目标的单条可独立发送。
- **小包**　连续入队、载荷不超过 256 B 的条目可共用 2 KiB 内存块。每条只写自己的区间，发送后不覆盖。队列已满一批时直接取批，有业务截止时间的条目仍逐条检查。空闲流收到确认后无需唤醒发送协程。
- **流控**　默认总预算为 1024 条、8 MiB 条目编码大小，包含未确认数据。最多 8 批在途，3 秒无确认进展取消流。可用 `PushConfig` 调整。空闲流没有待确认数据时不判超时，半开探测另有限时。
- **接收**　`deliver(ctx, update)` 逐条校验会话、地图代次和增量基准。旧绑定直接忽略，缺少基准返回 `rpc.ErrGap`。适配器在本批处理完后返回累计确认。该确认只表示网关处理进度。
- **恢复**　`OnGap` 只登记补快照需求，不能阻塞。发生缺口后，同一绑定的新增量会被拒绝，直到完整快照成功入队。增量用 `Parts=0`，快照用 `Parts=1, Part=0`。超过 1 MiB 的快照自动分块，接收方按绑定、Tick 和块号组装后再发布。
- **关闭**　监听 `push.Done()`，用 `push.Wait()` 取得终止原因。流结束时所有已触发的 `OnGap` 回调均已返回。断流后由上层重新确认归属、打开新流并同步状态。停服先 `push.Drain(ctx)`，再 `client.Close()`。若排空超时，释放回调依赖前仍需等待流结束。不要在回调内等待同一条流结束。

## 性能压测

### 原生 gRPC 与 Mote

在 64 并发的一元 RPC 回显测试中，Mote 每秒完成 **80,035 次**调用，约为原生 gRPC 的 **79.1%**。Mote 的 P99 增加了 0.39 ms，客户端每次调用多分配 834 B。两组共完成 1,345,091 次调用，未出现失败。

| 实现 | QPS | P50 | P95 | P99 | 客户端分配量/次 | 分配次数/次 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 原生 gRPC | 101,232 | 0.510 ms | 1.383 ms | 1.847 ms | 7,146 B | 107 |
| Mote gRPC | 80,035 | 0.630 ms | 1.683 ms | 2.238 ms | 7,980 B | 117 |

两组使用相同的 Protobuf 消息、3 秒超时、单连接和固定 HTTP/2 窗口。原生组直接调用 gRPC，Mote 组经过调用元数据编解码、节点校验、并发限制、熔断和统计。差值反映整条调用路径的额外成本，无法据此单独估算某个拦截器的开销。

**测试环境**　Windows amd64，Intel i7-11700，Go 1.27.3，gRPC-Go v1.59.0。客户端和服务端在同机不同进程运行，分别设置 `GOMAXPROCS=4`，通过 TCP 回环通信。每次请求携带 256 B 业务载荷，校验回包内容。预热后交替测试 3 轮，每轮 2.5 秒，各指标分别取中位数。未启用 TLS，未计入 Actor 调度、数据库或集群网络延迟。

<details>
<summary>查看各轮原始结果</summary>

| 轮次 | 原生 gRPC QPS | Mote QPS | 原生 gRPC P99 | Mote P99 |
| --- | ---: | ---: | ---: | ---: |
| 1 | 92,296 | 82,257 | 2.189 ms | 2.160 ms |
| 2 | 101,232 | 79,528 | 1.847 ms | 2.238 ms |
| 3 | 102,463 | 80,035 | 1.808 ms | 2.261 ms |

</details>

### Mote 优化前后

下表来自另一组同机复测。单并发下长尾缩短最明显。64 并发的吞吐变化约 2.5%，仍在各轮波动范围内。

| 场景 | 优化前吞吐 | 优化后吞吐 | 优化前 P99 | 优化后 P99 |
| --- | ---: | ---: | ---: | ---: |
| 一元 RPC，1 并发 | 594 次/秒 | 6,132 次/秒 | 15.735 ms | 0.309 ms |
| 一元 RPC，64 并发 | 79,446 次/秒 | 81,437 次/秒 | 2.183 ms | 2.166 ms |
| 自适应批推 | 777,686 条/秒 | 993,850 条/秒 | 1.094 ms | 1.028 ms |

推送每轮发送 1,048,576 条更新，最多 8 批在途，从提交条目计时到网关累计确认。平均批次从 42.0 条增加至 48.6 条，每条客户端分配量从 915 B 降至 756 B。推送吞吐按确认的更新条数计算，不能直接与一元 RPC 的 QPS 比较。

## 观测与验证

`Client.RouteLoad(方法全名)` 供 [Router](../../router/README.md) 读取本客户端的一元调用在途总量和指定方法的可用性。冷却到期后允许参与选址，实际调用才争取半开探测资格。仅当客户端在发送前因熔断、并发额度或关闭而拒绝时，`CanReroute` 才对本次 RPC 的原始错误返回真。

启用 [Tracing](../../../plugins/oteltracing/README.md#rpc-错误定位) 后，可在同一条链路查看本次调用的投递结果、失败阶段和 gRPC 状态码。

`Client.Stats(方法全名)` 返回熔断状态、切换次数、在途量、投递阶段和拒绝计数。`Push.Stats()` 查看队列占用、在途批次、过期和缺口。通过 `Policy.OnStateChange` 和两个 `Observe` 回调接入日志和耗时分布。回调需并发安全，避免阻塞热路径。

### 断线与积压回归

[故障测试](failure_test.go) 使用 gRPC 内存连接，直接关闭底层连接或控制网关的确认进度。下表列出主要断言。

| 场景 | 预期行为 |
| --- | --- |
| 写请求已执行，响应前断线 | 返回 `Unknown`，不重放旧写请求。重连后新请求可以使用已释放的并发额度 |
| 已确认、在途和排队消息并存时断线 | 只通知有缺口的绑定，回收条数、字节和在途额度。新流从序号 1 开始，不带入旧消息 |
| 先溢出再断线 | 同一缺口只通知一次。新快照已入队但未确认时断线，需要再次补发 |
| 确认窗口已满 | 暂停取批，累计确认后按顺序恢复。重复和迟到确认不能释放新批次的额度 |
| 并发写满队列或耗尽字节预算 | 返回 `ErrBusy`，在途数据仍占预算。缺少基准的后续增量返回 `ErrGap` |
| 停服排空超时 | 取消推送流，释放资源，通知未确认的绑定，本地取消不计入远端故障 |

第一条命令重复验证断线与积压，第二条覆盖整个 RPC 包。最后一条只测进程内编码和组批成本，不包含上面的跨进程网络压测。

```powershell
go test -race ./framework/transport/rpc -run 'Disconnect|Backlog' -shuffle=on -count=30
go test -race ./framework/transport/rpc/...
go test ./framework/transport/rpc -run '^$' -bench . -benchmem
```

协议源文件在 `proto/mote/cluster/v1`，安装 protoc、protoc-gen-go 和 protoc-gen-go-grpc 后，在仓库根目录重新生成。

```powershell
protoc -I proto --go_out=. --go_opt=module=github.com/mimis-s/mote --go-grpc_out=. --go-grpc_opt=module=github.com/mimis-s/mote proto/mote/cluster/v1/actor.proto proto/mote/cluster/v1/push.proto
```
