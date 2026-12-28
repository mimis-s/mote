# Registry 注册中心

[节点启停](../app/README.md) · [UID 发号](../uid/README.md) · [集群部署](../../docs/server/deployment.md)

节点只登记一次 Registry。它自动装配 UID，发布 Application 实际启用的服务，供其他节点查询直连地址。单点使用内存。集群在启服时通过 `registry.backend` 选择一种后端，三者共用相同的业务接口、日志、Stats 和可选时间窗口保护。

| 集群后端 | 分配 MachineID | 服务发现和故障回收 |
| --- | --- | --- |
| `redis`（默认） | Lua 原子分配，代次由计数器产生 | 脚本按服务端时间过滤即将过期的记录 |
| `kubernetes` | 通过 API Server 创建或条件更新 Lease | 按标签列出 Lease，过滤空闲、已过期和未发布的节点 |
| `etcd` | 直接连接独立 etcd，事务抢占编号 | 按前缀查询目录，租约到期自动删除编号和服务记录 |

**切换后端要停服。** 同一个发号域内的节点必须使用同一后端、同一注册域和同一组共享数据。先停止旧节点，确认旧实例无法发号、时间已越过历史发号刻度，再统一更改配置并启动。不同后端独立分配编号，禁止混合滚动切换。连接失败会返回错误，不会自动降级。Gateway 的 Redis 在线归属与此选项相互独立。

## 服务发现架构

`Registry.Start` 在取得机器编号后等待首次全量同步，成功后才允许服务启动。`Discover` 和 `Snapshot` 都只访问本地目录。[Router](../router/README.md) 用 `Snapshot.Match` 校验服务与节点身份，用 `LocalID` 判断所选节点是否为本机。

![Registry 单份快照、三种后端同步与 Kubernetes 续租隔离](registry-discovery.svg)

**读路径**　每个进程由 Registry 持有一份服务目录。Router 每次选址时读取同一个版本的只读视图，可以按服务名选择候选节点，也可以按机器编号核对实例身份。连接复用时同时校验 `InstanceID`、`Generation` 和地址，避免把请求发给复用编号的新进程。

**写路径**　先全量加载，再串行处理变更。机器编号和服务索引共用一份节点数据，整批构建完成后原子发布。续租只更新期限，Redis 和 Kubernetes 共用按最近到期时间唤醒的检查逻辑。到期时重新核对最新租期，避免误删已续租节点。

**断线恢复**　同步失败时保留最后一份完整快照。距上次确认进度满 15 秒后，查询返回 `ErrUnavailable`，恢复时先全量加载。只有查询成功且结果为空，才能判定没有可用节点。

| 后端 | 正常同步 | 断线和过期处理 |
| --- | --- | --- |
| Redis | 先确认订阅，再读全量。发布、撤下、释放时通知，用 100ms 窗口合并通知后重新读取目录 | 重连立即刷新，以 5 秒和续租周期中的较小值为基准，加入 ±10% 抖动校准。按服务端返回的剩余租期在本地剔除过期节点 |
| Kubernetes API | 按注册域标签 List，使用列表返回的 `resourceVersion` 建立 Watch。续租只更新本地过期时间 | 断线从已处理的版本续看，遇到 410 重新 List。即使没有删除事件，也要按 Lease 到期时间剔除节点 |
| 独立 etcd | 对 `nodes/` 前缀做一致性读取，从返回的修订号 R + 1 开始 Watch。同一修订的变更一起发布 | 从最后完整应用的修订号加一恢复。历史被压缩后重新全量加载，租约到期按删除事件撤下节点 |

**Kubernetes 请求隔离**　两个客户端共用 Pod 身份，各自使用独立令牌桶。发现重连不会占用续租额度。

| 客户端 | 请求 | QPS / 突发 | 超时 |
| --- | --- | --- | --- |
| 身份 | 抢号、续租、发布、释放 | 5 / 10 | 5 秒与租期中的较小值 |
| 发现 | List、Watch | 2 / 5 | List 和 Watch 握手各限 5 秒，建立后持续监听 |

三种后端的同步重试均从 200 ms 开始，指数退避并加入抖动，最长等待 5 秒。目录故障影响选址，UID 始终以本地授权为准。

## 单点

```go
b := app.NewBuilder().AddService(player).AddService(world)
registry.Register(b, registry.Config{})
node, err := b.Build()
if err != nil {
    return err
}
return node.Run(ctx)
```

`player` 和 `world` 是已有的 `app.Service`。单点使用编号 0，不连接远端注册中心。默认不启动续租任务。已有 `uid.Standalone{}` 或 `uid.Cluster{}` 登记时，改用 Registry 统一装配，避免同层重复注册。

## 集群接入

以下示例在 Pod 内使用 Kubernetes API。只需给运行游戏的 ServiceAccount 授权，Pod 无需控制面 etcd 的地址或证书。

```yaml
registry:
  backend: kubernetes
  namespace: mote-prod-a
  endpoint: "10.20.1.8:9100"
  machine_id:
    min: 1
    max: 511
  lease_ttl: 30s
  renew_interval: 10s
  safety_margin: 5s
  kubernetes:
    namespace: game-registry
```

```go
b, err := app.NewBuilderFromArgs([]string{
    "--config", "node.yaml", "--mode", "cluster", "--services", "player",
})
if err != nil {
    return err
}
b.AddService(player).AddService(world)
registry.RegisterFromConfig(b)
node, err := b.Build()
if err != nil {
    return err
}
return node.Run(ctx)
```

这次只发布 `player`。也可通过 `registry.Register(b, cfg)` 直接传入配置。节点身份、地址、时间参数和分配范围在 Build 时确定，变更后需重启。

| 配置 | 约定 |
| --- | --- |
| `namespace` | 默认 `mote`。业务注册域，用于隔离目录。需要共享 UID 数据的不同注册域仍需划分不同的编号范围 |
| `endpoint` | 集群必填。公布可直连当前 Pod 的地址，避免多副本负载均衡地址 |
| `machine_id` | 默认 1～4095，闭区间。将来要合服的独立集群应预先分配不重叠的范围，例如 1～511 与 512～1023 |
| `lease_ttl` / `renew_interval` / `safety_margin` | 默认 30 秒、租期的 1/3、租期的 1/6。续租间隔必须短于扣除安全余量后的可用时间 |
| `backend` | 默认 `redis`。Kubernetes 和 etcd 要求 `lease_ttl` 为整秒 |

### Kubernetes API

`registry.kubernetes.namespace` 指定 Lease 所在的 Kubernetes 命名空间，省略时取 Pod 所在命名空间。跨命名空间部署时，所有节点要指向同一处。在集群外可指定可信的 `registry.kubernetes.kubeconfig` 路径，默认使用文件中当前上下文的命名空间。业务注册域使用小写字母、数字和中划线，最长 63 字符，两端为字母或数字。

下面示例假设已创建专用命名空间 `game-registry`，游戏 Pod 在 `game` 中使用 `mote` 账号。Role 授权范围包含该命名空间内的所有 Lease，建议和其他应用的选主记录分开。

```yaml
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata: {name: mote-registry, namespace: game-registry}
rules:
  - apiGroups: ["coordination.k8s.io"]
    resources: ["leases"]
    verbs: ["get", "list", "watch", "create", "update"]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata: {name: mote-registry, namespace: game-registry}
subjects:
  - {kind: ServiceAccount, name: mote, namespace: game}
roleRef: {apiGroup: rbac.authorization.k8s.io, kind: Role, name: mote-registry}
```

- 每个编号对应一个 `mote-<注册域>-<编号>` Lease。`holderIdentity` 保存随机实例身份，`leaseTransitions` 是该编号的代次，`mote.io/node` 注解只在服务发布时存在。更新时校验身份、代次和 `resourceVersion`，冲突后重新读取。正常停服清空持有人并保留代次。
- Lease 不会自动消失。占用时长按本地可用期向上取整，默认 25 秒。节点优先选择空闲编号。只剩疑似过期的编号时，从首次观察起再等完整占用期，原版本未变化才接管。自定义租期时给 `Application.StartTimeout` 留足观察和启动时间。节点时钟应保持同步，时钟偏差会影响目录过滤。
- 每次续租执行一次读取和一次更新。首次续租随机提前至正常间隔的 50%～100%，以后按配置周期执行。发现客户端优先接收 Protobuf，兼容 JSON。升级前请先给 ServiceAccount 增加 `watch` 权限。

### 独立 etcd

保留公共配置，替换 `registry` 下的后端字段。示例使用双向 TLS，有需要时可另配 `username` 和 `password`。本地无凭据测试可用 `http://127.0.0.1:2379`。

```yaml
backend: etcd
etcd:
  endpoints: ["https://etcd-0:2379", "https://etcd-1:2379", "https://etcd-2:2379"]
  ca_file: /etc/mote/etcd/ca.crt
  cert_file: /etc/mote/etcd/client.crt
  key_file: /etc/mote/etcd/client.key
```

监听进程每 5 秒主动请求一次 Watch 进度，正常续租不触发目录重建。同一租约绑定 `/mote/<注册域>/machines/<编号>` 和 `/mote/<注册域>/nodes/<编号>`。抢号事务要求机器键不存在，创建修订号作为代次。续租通过 `KeepAliveOnce` 确认租期并检查机器键归属。撤下服务只删目录键，最终停服撤销本实例的租约。进程异常退出后，服务在 etcd 回收租约前仍可能出现在目录中，调用方仍需处理连接失败和身份换代。

### Redis

Redis 客户端需有 `{注册域}:registry:changes` 频道的订阅和发布权限。保留公共配置，替换 `registry` 下的后端字段。一个地址连接单机，多个地址用作 Redis Cluster 种子。可设 `username`、`password` 和 `db`，Redis Cluster 仅支持库 0。

```yaml
backend: redis
redis:
  addrs: ["redis:6379"]
  db: 0
```

同一命名空间的四个 Redis 键使用相同哈希标签。Lua 脚本使用 Redis 服务端时间和有序集合中的截止时间判断过期，过期记录在复用时覆盖。编号空间耗尽返回 `ErrExhausted`。续租、发布及释放均须匹配编号、随机实例身份和代次。

## 日志和运行统计

默认使用 [Logger](../logger/README.md) 的启动日志，输出到标准错误。节点已经登记共享日志时，传入 `WithLogger()` 复用同一输出、级别、文件和热更新设置。它可以和 `WithTimeWindowStore` 一起使用。指定共享日志却没有登记时，Build 会报告缺失依赖。

```go
b.Add(
    di.SingleProvide(config.Section[logger.Config]("logger")),
    di.Single[*logger.Logger](),
)
registry.RegisterFromConfig(b, registry.WithLogger())
```

注册中心的日志带有 `service=registry`、`backend` 和 `namespace`，取得身份后附带 `machine_id` 与 `generation`。启动、服务列表变化、恢复和停止记录 INFO。续租和目录读取连续失败时，仅首次记录 WARN，正常成功不逐次打印。启动失败、授权撤销、发布或关闭失败记录 ERROR。日志只写故障类别，同步异常另计入 `SyncErrors`。

用注入的 `*registry.Registry` 调用 `s := directory.Stats()`。读取本地快照无需访问注册后端或时间窗口存储。各累计值从实例创建开始统计，停服后仍可读取。并发采集时不同字段可能来自相邻时刻，不能用监控结果代替发号授权。

| 观察项 | 字段与口径 |
| --- | --- |
| 节点身份 | `MachineID`、`Generation`、`LeaseValid`、`LeaseRemaining`、`PublishedServices`。默认单点不续租，剩余时长为 0，此时看有效标志 |
| 启停与发布 | `StartErrors`、`StopErrors`、`Publishes`、`PublishErrors`。成功发布包含更新和撤下 |
| 续租 | `Renewals` 为成功次数，`RenewErrors` 含失败重试，`ConsecutiveRenewErrors` 在恢复后归零。另有最近成功时间 `LastRenewAt` 和最近一次尝试耗时 `LastRenewDuration` |
| 失权与持久化 | `LeaseLosses` 仅统计运行中撤销授权，`WindowReservations`、`WindowErrors` 统计已调用的持久化预留结果 |
| 服务发现 | `Discoveries` 含全部已结束查询，`DiscoverErrors` 含调用方取消，`EmptyDiscoveries` 只统计成功但无匹配节点。区间平均耗时为 `DiscoverDuration` 增量除以同期查询增量，零请求时跳过 |
| 目录缓存 | `DiscoveryState` 为 initializing、healthy、stale、unavailable 或 closed。`LastSyncAt` 是最近一次确认进度的时间，`CachedNodes` 为快照节点数。过期快照不可用于新选址 |
| 同步开销 | `FullSyncs` 为成功全量同步次数，`SyncErrors` 为同步异常次数，`SnapshotUpdates` 只统计路由索引重建。直接读取 `Snapshot` 不计入 `Discoveries` |

## 查询服务

节点或服务的构造器接收 `*registry.Registry`。注册中心在业务启动前取得本机身份，全部组件启动后才发布地址。

```go
self, err := directory.Self()
if err != nil {
    return err
}
players, err := directory.Discover(ctx, "player")
if err != nil {
    return err
}
fmt.Println(self.MachineID, self.InstanceID, players)
```

`Discover(ctx, "")` 返回所有已发布节点。查询结果按 MachineID 排序，找不到目标服务时返回空列表。返回值及其中的服务列表可以独立修改。本机发布或撤下成功后立即可见，其他节点通过后台同步最终可见。缓存节点身份时应保留 `InstanceID`、`Generation` 和 `MachineID`，避免把复用编号的新 Pod 当成旧节点。

高频选址直接读取 [Snapshot](discovery.go)。每次路由重新获取视图，同一次选择使用同一个视图。下面取首个节点演示访问方式，实际选择策略交给 Router。

```go
view, err := directory.Snapshot()
if err != nil {
    return err
}
if target, ok := view.At("player", 0); ok {
    fmt.Println(view.Count("player"), target.Endpoint, target.Generation)
}
```

`view.Lookup(machineID)` 可以按编号查找目标。视图只返回按值复制的 `Target`，不会暴露内部 map 或切片。已经取得的旧视图不会自动更新，也不能证明远端节点仍然在线。

## 启停和故障处理

```text
Application.Start
   ├─ Registry.Start    取得 MachineID 和租约，等待初始目录
   ├─ UID.Start         读取本地授权快照，校验编号范围
   ├─ 启动选定服务
   └─ PublishServices   发布完整服务列表，成功后 Ready

Application.Stop
   ├─ PublishServices   撤下节点，单独停服务时只移除对应名称
   ├─ Drain             仍可为在途请求续租和发号
   ├─ UID.Stop          关闭发号入口
   └─ Registry.Stop     停止续租，校验所有者后释放编号
```

- 本地从发出申请前计算安全截止时间。短暂错误仅在原期限内重试，迟到的响应不能复活已撤销的授权。身份丢失或超期后，UID 拒绝发号，Application 监听 `Lost()` 并触发停服。`Run` 返回的错误可用 `errors.Is(err, registry.ErrLost)` 判断。此通道由应用独占消费。
- 运行中删除 Lease、清空 Redis、恢复旧快照或故障切换丢失租约时，旧进程在下次校验前仍可能持有本地权限。基础模式无法保证这种情况下的跨进程唯一性。维护时先停止全部相关进程，确认时间已越过此前的发号刻度后再启动。
- 节点租约不能替代玩家、地图、比赛的写入代次保护。注册中心不负责 Actor 归属或业务分片接管。

## 可选时间窗口

```go
b.Add(di.Single[*MyStore]())
registry.RegisterFromConfig(b, registry.WithTimeWindowStore[*MyStore]())
```

`MyStore` 由接入方实现。接口定义在 [config.go](config.go)，本包不引入数据库驱动。

```go
type TimeWindowStore interface {
    Reserve(ctx context.Context, machineID uint16, start, end int64) error
}
```

在同一发号域内按机器编号保存已授权刻度上界。原子检查 `start >= 历史上界` 并持久化 `end`，确认成功后才返回 nil。单位为相对 UID 纪元的 4ms 刻度，区间左闭右开。历史上界不得随业务回档降低。所有可能复用同一编号的进程需遵守同一保护策略。

启动时预留约两个租期，剩余不足一个租期时扩展。旧窗口尚未结束时，重新启动可能因重叠而失败，需换用空闲编号或等旧窗口结束。配置了保护后，缺少存储依赖会导致构建失败，首次授权失败会回滚启动，后续扩展失败不会自动切回无保护模式。

## 验证

```sh
go test -race ./framework/registry
```

默认使用进程内 Redis 模拟器和模拟 Kubernetes Lease API 的 HTTP 服务。可指定独立测试实例执行集成测试，Redis 使用 `MOTE_TEST_REDIS=127.0.0.1:6379`，etcd 使用 `MOTE_TEST_ETCD=http://127.0.0.1:2379`。清空数据的故障测试只操作模拟器。

### 目录重建与读取

单进程、单协程、128 个内存节点，半数提供 `player`。在 Windows amd64、Go 1.26.1、i7-11700 上各跑三轮，取中位数。两版均已启用缓存，测试不访问远端。

```sh
go test ./framework/registry -run '^$' -bench BenchmarkRegistry -benchmem -count=3
```

| 操作 | 优化前 | 优化后 | 每次分配字节（前 → 后） | 分配次数（前 → 后） |
| --- | ---: | ---: | ---: | ---: |
| 重建 128 个节点的索引 | 44.56 µs | 24.34 µs | 47,384 → 18,008 | 22 → 26 |
| `Discover` 复制 64 个节点 | 4.61 µs | 3.19 µs | 6,016 → 6,016 | 2 → 2 |
| `Snapshot + Count + At` 选一个目标 | 32.01 ns | 32.54 ns | 0 → 0 | 0 → 0 |

重建时索引共享节点，并预先统计各组的服务名称数量。每次重建增加 4 次小分配，分配总字节减少约 62%。选址保持零分配。耗时受本机负载影响，适合观察量级。

### 三种后端压测

[TestRegistryLoad](load_test.go) 需要三个独占的临时环境。设置 `MOTE_BENCH_REDIS`（地址）、`MOTE_BENCH_ETCD`（带协议的地址）和 `MOTE_BENCH_KUBECONFIG`（专用 kubeconfig 文件路径）。测试会持续读取本地目录并在远端写入租约，Kubernetes 停服后仍保留空闲 Lease。请勿指向生产环境。

```sh
go test ./framework/registry -run '^TestRegistryLoad$' -count=1 -timeout=4m -v
go test ./framework/registry -run '^TestRegistryLoad$/^128$' -count=3 -timeout=6m -v
```

每组在一个 Go 进程内启动 32 或 128 个 Registry，16 路并发申请编号和发布服务，一半发布 `player`，其余发布 `gateway`。每个实例先串行查询 3 次，再由一个实例的 8 个协程持续调用 `Discover(ctx, "player")`。预热 4 秒后统计 8 秒内完成的请求，全程保持默认后台续租。每次校验返回数量，同时检查编号冲突、续租错误和失权。

#### 启用缓存后的实测

以下为引入缓存后、优化内存索引前的实测，机器和后端版本与下方基线相同。三种后端均使用默认限流设置。32 节点各测一次，128 节点各测三次，各列取各自中位数。QPS 对全部成功调用计数，每 64 次采样一次延迟，Windows 使用高精度计数器。测试包含将 16 或 64 个节点复制给调用方的开销。

| 后端 | 32 节点 QPS | 128 节点 QPS | 128 节点并发 P95（微秒） | 128 节点并发 P99（微秒） |
| --- | ---: | ---: | ---: | ---: |
| Redis | 2,435,037 | 976,793 | 20.7 | 199.1 |
| 独立 etcd | 1,980,280 | 723,730 | 26.5 | 185.6 |
| Kubernetes API | 1,795,057 | 643,180 | 39.5 | 204.2 |

| 128 节点，单位毫秒 | 整批启动 | 整批发布 | 撤下至全部可见 | 重发至全部可见 | 续租 P95 | 繁忙节点续租 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Redis | 166 | 58 | 167.2 | 165.6 | 3.86 | 3.78 |
| 独立 etcd | 437 | 646 | 20.4 | 16.4 | 7.82 | 4.25 |
| Kubernetes API | 794 | 513 | 18.6 | 15.4 | 51.50 | 28.43 |

传播耗时从一个节点发起变更算到全部实例观察到结果，包含远端提交时间。Redis 会合并通知后重新读取全量目录。etcd 和 Kubernetes API 增量推送，传播更快。预加载、建立监听和向观察者分发变更增加了批量启动与发布的耗时。各组均未发现查询失败、同步错误、续租错误、失权或编号冲突。

三组查询都走相同的本地读路径。进程内的后台同步、内存分配和 GC 仍会影响吞吐，表中 QPS 不代表远端注册中心的请求处理能力。Kubernetes 缓存前后的客户端参数和采样轮次不同，旧数据只作参考。

#### 缓存前的基线

**本机参考结果**　Windows amd64、Go 1.26.1、16 个逻辑处理器。同机 Docker 分别运行 Redis 8.0（关闭持久化）、单节点 etcd 3.5.17、kube-apiserver 1.30.14（HTTPS，独享另一套单节点 etcd）。三者均未使用发现缓存。QPS 为单个 Registry 每秒成功完成的查询数，耗时单位为毫秒。

**采样口径**　Redis 和独立 etcd 在 32 节点各测一次，128 节点取三轮各项指标的中位数。Kubernetes API 两组各测一次，使用独立压测构建，在 `typed.NewForConfig` 前将 `cfg.QPS` 和 `cfg.Burst` 均设为 2000，降低客户端排队对对比的影响。上面的命令执行当前缓存版本，使用默认参数。

| 后端 | 32 节点 QPS | 128 节点 QPS | 128 节点串行 P50 | 128 节点并发 P95 | 128 节点并发 P99 |
| --- | ---: | ---: | ---: | ---: | ---: |
| Redis | 6385 | 2734 | 1.57 | 4.71 | 10.72 |
| 独立 etcd | 4952 | 2680 | 1.62 | 5.09 | 7.49 |
| Kubernetes API | 616.38 | 325.50 | 10.38 | 38.32 | 63.54 |

| 128 节点 | 整批启动耗时 | 整批发布耗时 | 各节点续租 P95 | 承担持续查询的节点续租耗时 |
| --- | ---: | ---: | ---: | ---: |
| Redis | 115 | 14 | 5.07 | 2.09 |
| 独立 etcd | 321 | 161 | 8.39 | 4.66 |
| Kubernetes API | 447 | 335 | 74.52 | 71.69 |

128 节点下，Redis 和独立 etcd 的查询吞吐接近，Redis 批量启动和发布更快。Kubernetes API 每次查询都需要列出并解析整个注册域的 Lease，线上应减少全量读取，给续租留出请求额度。

本次未发现编号冲突、查询失败、续租错误或失权。结果仅反映本地短时负载，未覆盖跨机网络、多副本共识或真实集群其他控制面流量。
