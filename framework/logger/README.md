# Logger 启动日志与业务日志

[节点启停](../app/README.md) · [配置热更新](../config/README.md#订阅配置变化) · [DI 作用域](../di/README.md#注册时怎么选)

**节点登记一次，所有服务共享。** 在解析参数前用 `logger.Bootstrap()` 报告启动错误。构建节点时登记日志配置和 `*logger.Logger`，业务对象通过构造方法接收它。底层使用标准库 `log/slog`，不修改进程的全局日志。

```go
builder.Add(
    di.SingleProvide(config.Section[logger.Config]("logger")),
    di.Single[*logger.Logger](),
)
```

| 场景 | 默认输出 | 写入方式 | 格式 |
| --- | --- | --- | --- |
| 启动失败、退出错误 | 标准错误 | 同步 | 文本，最低级别 INFO |
| 单点运行 | 标准输出 | 同步 | 文本，包含 `mode=standalone` |
| 集群运行 | 标准输出 | 异步 | 每行一条 JSON，包含 `"mode":"cluster"` |

## 核心优势

| 优势 | 实际收益 |
| --- | --- |
| 自适应批量写入 | 空闲后的首批立即写出，持续积压时短暂合批，减少底层 `Write` 调用。WARN、ERROR 入队或停服时立即结束合批等待。 |
| 入队前固定日志内容 | 业务协程用 `slog` 完成脱敏和格式化，Worker 只处理字节副本。业务对象后续变化不会影响已入队的日志。 |
| 复用写入缓冲区 | 单条日志复用对象池中的缓冲区，Worker 独占并复用批次缓冲区和计时器，减少持续写入时的内存分配和 GC 压力。 |
| 环形队列分段出队 | 每批最多分两段取出记录并清理引用。字节拼接和写入都在锁外完成，减少业务协程等待队列锁的时间。 |
| 分级过载保护 | 为 WARN 和 ERROR 预留队列容量。队列满时，ERROR 仍可限频写入标准错误，已入队的日志保持原有顺序。 |
| 积压与丢弃可观测 | 通过 `Stats()` 查看当前积压、历史峰值、各级别丢弃量和写入错误，采集时无需等待底层写入。 |

## 运行示例

在当前 Go 模块下新建示例目录，将以下内容保存为 `local.yaml`。

```yaml
logger:
  level: info
```

同目录下的 `main.go` 模拟玩家服务启动和停服。示例用回车触发停服，正式入口可用 `a.Run(ctx)` 等待进程退出信号。

```go
package main

import (
    "bufio"
    "context"
    "log/slog"
    "os"

    "github.com/mimis-s/mote/framework/app"
    "github.com/mimis-s/mote/framework/config"
    "github.com/mimis-s/mote/framework/di"
    "github.com/mimis-s/mote/framework/logger"
)

type PlayerService struct{}

func (PlayerService) Name() string { return "player" }
func (PlayerService) Register(scope *di.Container) error {
    return scope.Add(di.Scoped[*PlayerStore]())
}

type PlayerStore struct{ log *slog.Logger }

func (s *PlayerStore) Constructor(root *logger.Logger) {
    s.log = root.With("service", "player", "component", "store")
}
func (s *PlayerStore) Init(context.Context) error { return nil }
func (s *PlayerStore) Start(context.Context) error {
    s.log.Info("玩家存储已启动")
    return nil
}
func (s *PlayerStore) Stop(context.Context) error {
    s.log.Debug("检查待保存角色", "pending", 0)
    s.log.Info("玩家存储已停止")
    return nil
}

func run() error {
    b, err := app.NewBuilderFromArgs(os.Args[1:])
    if err != nil {
        return err
    }
    a, err := b.Add(
        di.SingleProvide(config.Section[logger.Config]("logger")),
        di.Single[*logger.Logger](),
    ).AddService(PlayerService{}).Build()
    if err != nil {
        return err
    }
    ctx := context.Background()
    if err := a.Start(ctx); err != nil {
        return err
    }
    bufio.NewScanner(os.Stdin).Scan()
    return a.Stop(ctx)
}

func main() {
    boot := logger.Bootstrap()
    if err := run(); err != nil {
        boot.Error("节点运行失败", "error", err)
        os.Exit(1)
    }
}
```

在示例目录中任选一种模式启动。

```sh
go run main.go --config local.yaml
go run main.go --config local.yaml --mode cluster --services player
```

## 验证热更新

1. 单点启动后，确认终端显示 `玩家存储已启动`，并带有 `service=player` 和 `component=store`。
2. 保持进程运行，将文件改成 `logger: {level: debug, format: json}`，保存后等待 5 秒。
3. 按回车停服。应看到一条 DEBUG 和一条 INFO 的 JSON 日志，原先通过 `With` 绑定的字段仍然存在。

`level` 支持 `debug`、`info`、`warn`、`error`，默认 `info`。`format` 支持 `text` 和 `json`，省略时由节点模式决定。只使用默认值时保留 `logger: {}`。非法配置会让首次构建失败，热更时则保留上次有效值。

## 异步写入

业务协程完成级别检查、脱敏和格式化，将独立的字节副本放入环形队列。每个异步 Logger 只有一个 Worker，按入队顺序拼接字节并写出。业务对象在日志调用返回后可以修改，热更格式也不会改变已入队的内容。

```yaml
logger:
  level: info
  async: true
  queue_size: 8192
  batch_size: 256
  flush_interval: 50ms
  shutdown_timeout: 5s
```

省略 `async` 时跟随节点模式。其余四项的默认值如上，填 0 使用默认值，负数无效。修改 `async`、`queue_size` 需重启，其他配置支持热更新。

**批量写入**　每批最多取 `batch_size` 条，按入队顺序调用一次 `Write`。Worker 根据积压情况决定何时取下一批。

- **低流量**　空闲后的第一条日志立即唤醒 Worker。连续写出不足 16 条时，有多少就取多少。
- **持续积压**　连续写出至少 16 条且队列仍有积压时，下一批允许短暂等待。目标条数取 `batch_size` 和队列容量四分之一中的较小值。达到目标、200 微秒计时结束或到达下次刷新时间，任一条件满足就取出当前批次。实际延迟还取决于系统调度和输出速度。
- **告警与停服**　WARN 或 ERROR 入队、开始关闭时立即结束合批等待。高优先级记录仍按原顺序写出。

若输出支持 `Flush() error`，队列空闲时立即刷新。持续积压时，每批写完检查是否已到 `flush_interval`。该间隔无法中断阻塞的写入。

**分级丢弃**　队列只限制条数，单条日志和批次均不限字节。大记录会增加内存占用。默认容量下，按入队前的积压条数执行以下规则。

| 当前积压 | 处理方式 |
| --- | --- |
| 0–7167 | 所有通过级别检查的日志均可入队 |
| 7168–7935 | 丢弃 DEBUG 和 INFO，保留 WARN 和 ERROR |
| 7936–8191 | 仅 ERROR 可入队 |
| 8192 | ERROR 由业务协程同步写标准错误，每个 1 秒窗口最多 10 条，超出也丢弃。其他级别全部丢弃 |

调整容量后，约 1/8 留给 WARN 和 ERROR，其中约 1/32 的总容量专供 ERROR。已入队记录不会被挤出。队列满时不等待空位，但应急写标准错误仍可能阻塞调用方。

## Grafana 监控与 PromQL

[![Logger 运行状态示例，player-03 队列已满，player-02 使用率达到 85%](grafana-logger.svg)](grafana-logger.svg)

**当前只提供 `root.Stats()` 快照。** 上图是面板示意。以下指标名和查询供后续 Metrics 接入 Prometheus 时使用，当前没有暴露采集端点。共享同一个 Logger 的服务只采集一次。队列长度不含 Worker 已取出的批次，同步实例的容量为 0。

| `Stats()` 字段 | 建议指标名 | 类型与含义 |
| --- | --- | --- |
| `QueueSize` | `mote_logger_queue_size` | Gauge，当前排队条数 |
| `QueueCapacity` | `mote_logger_queue_capacity` | Gauge，队列总容量 |
| `HighWatermark` | `mote_logger_queue_high_watermark` | Gauge，实例启动以来的最大积压 |
| `Written` | `mote_logger_written_total` | Counter，主输出成功写入的条数 |
| `Batches` | `mote_logger_batches_total` | Counter，主输出成功写入的批次数 |
| `DroppedDebug`、`DroppedInfo`、`DroppedWarn`、`DroppedError` | `mote_logger_dropped_total` | Counter，按 `level` 区分容量不足丢弃的条数，取值为 `debug`、`info`、`warn`、`error`，不含级别过滤 |
| `WriteErrors` | `mote_logger_write_errors_total` | Counter，主输出、应急输出和刷新失败的次数 |
| `Fallback` | `mote_logger_fallback_total` | Counter，尝试转写标准错误的条数 |

### 顶部四个数值面板

在 Grafana 中使用 Stat 面板，依次粘贴下列即时查询。默认汇总当前数据源下所有节点。速率窗口取 1 分钟，采集间隔较长时可将 `[1m]` 换成 `[$__rate_interval]`。

**每秒写入**（条/秒）

```promql
sum(rate(mote_logger_written_total[1m]))
```

**当前积压**（条）

```promql
sum(mote_logger_queue_size)
```

**每秒丢弃**（条/秒）

```promql
sum(rate(mote_logger_dropped_total[1m]))
```

**写入错误**（当前实例启动以来累计次数）

```promql
sum(mote_logger_write_errors_total)
```

### 各 Pod 队列使用率

用 Bar gauge 面板，开启即时查询，单位选百分比（0–100），按使用率降序排列。基础色设为绿色，达到 80% 显示黄色，达到 95% 显示红色。单个命名空间可用 `{{pod}}` 作图例，跨命名空间用 `{{namespace}}/{{pod}}`。采集端需提供 `namespace` 和 `pod` 标签。分母过滤容量为 0 的同步实例。

```promql
100 * sum by (namespace, pod) (mote_logger_queue_size)
  / (sum by (namespace, pod) (mote_logger_queue_capacity) > 0)
```

### 排查丢弃与降级

**按 Pod 和级别查看每秒丢弃条数**

```promql
sum by (namespace, pod, level) (rate(mote_logger_dropped_total[1m]))
```

**最近 5 分钟转写标准错误的条数**

```promql
sum by (namespace, pod) (increase(mote_logger_fallback_total[5m]))
```

**最近 5 分钟新增的写入或刷新错误次数**

```promql
sum by (namespace, pod) (increase(mote_logger_write_errors_total[5m]))
```

## 作用域与关闭

- **共享**　服务通过 `root.With(...)` 绑定服务名等固定字段，按次调用 `Info`、`Error` 或 `LogAttrs` 记录请求字段。停掉单个服务不会关闭节点日志。
- **覆盖**　若只给玩家服务开启 DEBUG，在它的 `Register` 中同时登记 `di.ScopeProvide(config.Section[logger.Config]("player_log"))` 和 `di.Scoped[*logger.Logger]()`。节点共享的数据库等对象继续使用节点日志。
- **输出**　使用自定义输出时，将节点的 `di.Single[*logger.Logger]()` 换为 `di.SingleProvide(logger.Factory{Writer: w})`。主输出失败或短写时，整批转写标准错误，部分写入的内容可能重复。多个独立实例共用外部输出时，调用方需保证写入安全。
- **释放**　DI 在依赖方释放后调用 `Close()`，停止接收、取消订阅、排空队列并刷新，返回首次写入和刷新错误。服务不应主动关闭共享 Logger。
- **超时**　`Close()` 默认最多等待 5 秒。超时只结束等待，后台仍可能使用外部输出。再次调用 `Shutdown(ctx)` 等待结束后，调用方才能释放该输出。进程强制退出时，内存中尚未写出的日志会丢失。

## 敏感字段

结构化字段中的 `password`、`secret`、`token`、`access_token`、`refresh_token`、`authorization`、`cookie`、`set-cookie`、`api_key` 和 `x-api-key` 会按字段名忽略大小写替换为 `[REDACTED]`。消息正文、错误字符串和普通对象内部的字段不会自动清理。请勿记录登录凭据、原始请求体或带密码的连接串。

## 性能验证

### MMO 玩家邮箱压测

**集中投递时，建议对高频 INFO 日志采样。** 在每秒 10 万条业务消息的负载下，集中投递时每条都记录，消息处理 P99 为 36.34 ms。改为每 10 条记录一次后，P99 降至 3.50 ms，三轮均未观察到日志丢弃。

测试使用真实 Logger 和[玩家执行组设计](../../docs/server/architecture.md)的模拟实现。1 万名玩家各有一个 FIFO 邮箱，按需启动协程，组内串行扣除道具、更新经验，玩家之间并行。测试未覆盖正式 ActorRuntime、网络、数据库和地图逻辑，结果仅用于评估日志开销。

- **分散投递**　每毫秒向不同玩家投递 100 条消息。
- **集中投递**　每 200 ms 向每名玩家同时投递两条消息，共 2 万条。
- **运行环境**　Windows amd64，Go 1.26.1，`GOMAXPROCS=16`。使用集群默认异步 JSON 配置，写入临时文件，不调用 `fsync`。

| 投递方式 | INFO 记录策略 | P99（ms） | P99.9（ms） | 日志丢弃率 |
| --- | --- | ---: | ---: | ---: |
| 分散 | 不记录 | 0.056 | 0.126 | — |
| 分散 | 每 10 条记录一次 | 0.079 | 0.216 | 0% |
| 分散 | 逐条记录 | 0.159 | 0.301 | 0% |
| 集中 | 不记录 | 1.164 | 1.730 | — |
| 集中 | 每 10 条记录一次 | 3.502 | 3.908 | 0% |
| 集中 | 逐条记录 | 36.340 | 41.426 | 1.73% |
| 集中 | 逐条记录，16 个独立 Handler（实验组） | 20.743 | 23.745 | 0.28% |

每个场景运行 3 轮，每轮 2 秒、20 万条业务消息。延迟从消息进入邮箱算到业务处理完成，包含排队和日志调用时间，不含 Worker 后续写入时间。表中取各轮分位数的中位数。丢弃率按三轮丢弃条数除以尝试记录的日志总数计算，采样跳过的消息不计入丢弃。

**锁竞争**　集中逐条记录时，默认配置共丢弃 10,396 条日志，占 60 万条的 1.73%。单独采集的 Go Mutex Profile 显示，约 99% 的采样锁等待时间集中在 `slog` 共享写入锁上。实验组让 16 个独立 Handler 共用同一队列和 Worker，仅用于定位竞争。当前实现仍保留共享 Handler。

### Logger 独立基准

在仓库根目录执行。`Discard` 测量没有实际 I/O 时的开销，`File` 写临时文件，不调用 `fsync`。两组都包含格式化和最终排空。对照 `ns/op` 时同时检查 `drop-%`（丢弃率）和 `records/batch`（平均每批成功写入条数）。

```sh
go test -run '^$' -bench BenchmarkLogger -benchmem -benchtime=5000x -count=3 ./framework/logger
```

[配置](logger.go) · [格式化](handler.go) · [环形队列](queue.go) · [批量写入与统计](output.go) · [集成与并发测试](logger_test.go)
