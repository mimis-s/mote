# Actor 性能与背压测试

[返回 Actor 使用说明](../README.md) · [Runtime 压测](#runtime-压测) · [MMO 调度与背压压测](#mmo-调度与背压压测) · [同组调用压测](#同组调用压测) · [本地事件](#本地事件与直接调用)

下列数据来自各功能实现时的本机测试。各节使用不同的调用路径和负载，复现命令均在仓库根目录执行。

## Runtime 压测

[运行时用例](../runtime_test.go)分别测量 Keyed 命中、Spread 选槽和完整本地调用链。Windows amd64，i7-11700，Go 1.26.1，GOMAXPROCS=16。每项运行 3 次，取中位数。

| 场景 | ns/op | B/op | allocs/op |
| --- | ---: | ---: | ---: |
| Keyed 已激活组查询 | 18.45 | 0 | 0 |
| Spread 从 32 个空闲槽中选取两个候选并排序 | 29.83 | 0 | 0 |
| 16 并发本地 MMO 调用链 | 1,104 | 48 | 1 |

前两项单独测查询和选择。混合调用链按每个并发调用者一个会话运行，经过 Gateway 邮箱、Player、同组 Bag 和含 32 个实例的 Activity 池，约 **90.6 万条链路/秒**。使用一个测试服务共享 Limiter 和预置 RequestID，业务方法为空或读取 ID。并行结果是总吞吐折算，未计入数据库、网络或游戏逻辑。

```sh
go test ./framework/actor -run '^$' -bench '^BenchmarkRuntime$' -benchmem -benchtime=1s -count=3
```

## MMO 调度与背压压测

[压测用例](../benchmark_test.go)使用本地真实执行组、邮箱和限制器，角色、公会操作用计数器模拟。Windows amd64，i7-11700，Go 1.26.1，GOMAXPROCS=16。请求已有编号，不含网络、数据库、登录和跨 Pod 传输。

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

## 本地事件与直接调用

[对照用例](../event_test.go)在已激活的 Player 组内传递同一个含两个 `int64` 的道具事件。两条路径均调用相同的计数方法，并在计时结束后核对每位接收者的结果。Windows amd64、i7-11700、Go 1.26.1，每项 5 轮，每轮目标 1 秒，取中位数。

| 同一根请求内的操作（单协程） | 直接调用 | 同步发布 | 额外耗时 | 两条路径的分配 |
|---|---:|---:|---:|---:|
| 无订阅者 | — | 22.31 ns | — | 0 B/op，0 allocs/op |
| 1 个接收者 | 64.97 ns | 105.8 ns | 40.83 ns | 0 B/op，0 allocs/op |
| 4 个接收者 | 233.3 ns | 281.4 ns | 48.1 ns | 0 B/op，0 allocs/op |

直接调用对每位接收者执行一次 `actor.Call`，同步发布执行一次 `actor.Publish`。表中耗时覆盖完整的一轮通知。单订阅者发布的 5 轮结果为 87.70 至 139.4 ns，短调用对机器负载较敏感。

**16 个玩家并发**　每个工作协程使用独立玩家组，所有组共享订阅表。每轮进入一次执行组并通知 4 个成员，含准入和退出。直接调用约 **832 万轮/秒**（120.2 ns/op），同步发布约 **800 万轮/秒**（125.0 ns/op）。两者均为 0 B/op、0 allocs/op。并行耗时是总吞吐量折算值，单个请求的响应时间需单独测量。

**累计分配**　单独运行分配测试，预热后停用测试 Runtime 的后台维护，保留已激活的执行组。通过 `runtime.MemStats` 对比 3 轮，每条路径每轮完成 10 万次通知、40 万次处理，累计均为 **0 次、0 字节**。结论限于已激活实例的同步分发，未包含启动装配、业务自行分配、数据库和 RPC。

```powershell
go test ./framework/actor -run '^$' -bench '^BenchmarkLocalEvent$' -cpu=1 -benchmem -benchtime=1s -count=5
go test ./framework/actor -run '^$' -bench '^BenchmarkParallelLocalEvent$' -cpu=16 -benchmem -benchtime=1s -count=5
go test ./framework/actor -run '^TestLocalEventAllocations$' -cpu=1 -count=3 -v
```

## 同组调用压测

[同组调用与分配测试](../benchmark_test.go)使用手写的强类型引用。Windows amd64，Intel i7-11700，Go 1.26.1，GOMAXPROCS=16。每项跑 3 轮，每轮基准目标时长 1 秒，取中位数。使用已激活实例和整数参数，背包方法更新计数器。下表每次操作包含该行完整调用链，耗时为整条链的平均值。

| 场景 | 每次操作耗时 | B/op | allocs/op |
| --- | ---: | ---: | ---: |
| 直接调用 Go 背包方法，禁止内联 | 1.231 ns | 0 | 0 |
| Player → Bag，`actor.Call` 传具体方法 | 80.81 ns | 0 | 0 |
| Player → Bag，`actor.Invoke` 传接口方法和路由参数 | 103.9 ns | 0 | 0 |
| Player → Bag，读取 Self、Caller、Origin、RequestID | 121.6 ns | 0 | 0 |
| Player → Hero → Bag | 139.8 ns | 0 | 0 |
| 同一请求顺序调用 Bag 10 次 | 724.9 ns | 0 | 0 |
| 嵌套至 16 层，含根帧 | 1,298 ns | 0 | 0 |
| 拒绝进入仍在栈中的 Actor | 35.93 ns | 0 | 0 |
| 根请求进出及一次 Bag 调用，已有 RequestID | 150.6 ns | 0 | 0 |
| 同上，生成 RequestID | 976.5 ns | 0 | 0 |
| 同上，另由 Bag 读取并生成 CallID | 1,950 ns | 0 | 0 |

接入统一入口后单独复测了表中 `actor.Call` 和 `actor.Invoke` 两行。两者执行相同的背包方法，均命中同组成员，不经过 Router、邮箱和网络。两种写法的耗时中位数相差约 23 ns。

16 个并发工作协程各自持有独立状态，每个根请求携带已有编号并调用背包 10 次。中位数为每个请求 141.4 ns 的摊销墙钟时间，约 707 万个请求/秒。该数字表示多核总吞吐，不能作为单请求延迟。

**累计分配验证**　在独立测试进程中设 GOMAXPROCS=1，预热后对比 `runtime.MemStats.Mallocs` 和 `TotalAlloc`。一个根请求内调用 100 万次，以及 10 万个根请求各调用 10 次，两种场景都复用实例和已有请求编号。各测 3 轮，每轮各自累计分配 **0 次、0 字节**。

**适用范围**　同组基准包括引用展开、成员表查询、类型断言、重入检查、令牌切换和方法执行。根请求另含池的借还。连续发号受 UID 每 4 ms 最多 4096 个编号的限制。首次建组、池未命中、业务对象分配、日志、接口逃逸及跨进程传输可能产生分配。没有测量邮箱等待或完整游戏服务器吞吐。

```powershell
go test ./framework/actor -run '^$' -bench . -benchmem -benchtime=1s -count=3
go test ./framework/actor -run '^$' -bench '^BenchmarkSameGroup$/^(Bag|Invoke)$' -benchmem -benchtime=1s -count=3
go test ./framework/actor -run '^TestAllocationTotals$' -cpu=1 -count=3 -v
go test -short -race -shuffle=on -count=5 ./framework/actor
```
