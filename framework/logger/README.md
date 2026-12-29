# Logger 启动日志与业务日志

[节点启停](../app/README.md) · [配置热更新](../config/README.md#订阅配置变化) · [DI 作用域](../di/README.md#注册时怎么选)

**节点登记一次，所有服务共享。** 在解析参数前用 `logger.Bootstrap()` 报告启动错误。构建节点时登记日志配置和 `*logger.Logger`，业务对象通过构造方法接收它。业务使用标准库 `log/slog` 接口，Mote 的 Handler 负责格式化和提交，不修改进程的全局日志。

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

两种模式都可配置[日志文件](#日志文件)。启用后，控制台和文件同时输出，历史文件默认保留 7 天。

## 输出样式

```go
player := root.With("service", "player").With("player_id", 10001)
player.Info("玩家登录")
player.Warn("背包已满", "item_id", 42)
root.With("service", "gateway", "session_id", 42).Error("连接断开")
```

单点默认使用 `text`。时间精确到毫秒，级别和服务名分别至少占 5 和 12 个显示格，用空格对齐。无服务名时显示 `-`，长名称完整保留。换行和制表符会转义，保证一条记录占一行。

```text
14:32:08.125  INFO   player        mode=standalone  player_id=10001  玩家登录
14:32:08.131  WARN   player        mode=standalone  player_id=10001  背包已满  item_id=42
14:32:09.002  ERROR  gateway       mode=standalone  session_id=42  连接断开
```

`With` 绑定的固定字段按绑定顺序显示在消息正文前。单次调用传入的字段显示在正文后。顶层的字符串字段 `service` 单独占一列。

**终端颜色**　支持 ANSI 的终端默认按级别为整行文本上色，覆盖时间、级别、服务名、消息和全部字段。DEBUG 青色、INFO 绿色、WARN 黄色、ERROR 红色。换行前恢复默认颜色。启动日志遵循同一规则，无需配置。

JSON、文件、管道、非文件 Writer 和应急输出不附加颜色。创建 Logger 时若检测到非空的 `NO_COLOR` 或 `TERM=dumb`，也会使用纯文本。Windows 控制台需已启用 ANSI 转义。

集群默认使用 `json`。服务名保留为 `service` 字段，`WithGroup("request")` 生成嵌套对象，文本中则显示为 `request.player_id`。

```json
{"time":"2026-01-01T14:32:08.125+08:00","level":"INFO","msg":"玩家登录","mode":"cluster","service":"player","player_id":10001}
```

## 核心优势

| 优势 | 实际收益 |
| --- | --- |
| 自适应批量写入 | 默认单批上限按积压从 1024 条增至 2048、4096 条，积压回落时自动缩小。空闲后的首批立即写出，WARN、ERROR 入队或停服时立即结束合批等待。 |
| 轻量派生 | 每次 `With` 只派生一个 Handler，固定字段的 `LogValue` 求值一次，预先生成文本和 JSON 片段。热更格式后已有 Actor 立即沿用新格式。 |
| 入队前固定日志内容 | 业务协程完成脱敏和格式化，直接移交缓冲区。Worker 只处理字节，业务对象后续变化不会影响已入队的日志。 |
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

1. 单点启动后，确认终端显示 `玩家存储已启动`，服务列是 `player`，消息前带有 `component=store`。
2. 保持进程运行，将文件改成 `logger: {level: debug, format: json}`，保存后等待 5 秒。
3. 按回车停服。应看到一条 DEBUG 和一条 INFO 的 JSON 日志，原先通过 `With` 绑定的字段仍然存在。

`level` 支持 `debug`、`info`、`warn`、`error`，默认 `info`。`format` 支持 `text` 和 `json`，省略时由节点模式决定。只使用默认值时保留 `logger: {}`。非法配置会让首次构建失败，热更时则保留上次有效值。

## 日志文件

只需设置 `logger.file.path` 即可同时保留原输出和文件副本。文件与主输出使用相同的级别、格式、脱敏规则和写入顺序，文件不带终端颜色。启动阶段的 `Bootstrap()` 仍只写标准错误。

```yaml
logger:
  level: info
  file:
    path: "./logs/game_{yyyy}-{MM}-{dd}.log"
    max_size: 100MB
    max_age: 7d
    max_backups: 0
    compress: true
```

| 字段 | 默认值 | 规则 |
| --- | --- | --- |
| `path` | 空 | 为空或移除 `file` 时关闭文件输出。相对路径以进程工作目录为准，自动创建目录。 |
| `max_size` | `100MB` | 可写 `KB`、`MB`、`GB`，按 1024 进制换算，纯整数按 MiB 解析。填 0 恢复默认值。 |
| `max_age` | `7d` | 历史日志默认保留 168 小时。支持整数天数、`7d`、`24h` 等，填 0 恢复默认值。 |
| `max_backups` | `0` | 正数限制同一模板的历史文件总数，超出后先删最旧的文件，可能早于保留期限。0 不限制数量。 |
| `compress` | `false` | 开启后后台压缩历史文件，关闭后已有的压缩包保持原状。 |

**轮转**　文件名必须以 `.log` 结尾。文件名可以使用 `{yyyy}`、`{yy}`、`{MM}`、`{dd}`、`{HH}`、`{mm}`，目录使用固定路径。按写入时的本地时间展开模板，缓存到分钟，跨日期后在下一批写入时切换。按大小轮转时，`game_2026-12-22.log` 会归档为 `game_2026-12-22_0001.log`，开启压缩后再加 `.gz`。进程重启后追加写入，并跳过已存在的备份序号。超大单条日志独占一个文件，允许超过大小阈值。

**清理与压缩**　启用、热更和轮转时通知后台维护协程，空闲时也每小时检查一次。按最后修改时间清理历史文件，排除当前写入文件、子目录和符号链接。压缩时先写同目录临时文件，回读校验通过后保留原修改时间并发布压缩包，最后删除源文件。压缩失败保留源文件。

**热更新**　以上五个字段均可热更。异步模式按入队顺序切换路径，变更前已入队的记录先写完旧文件，后续记录写新文件。移除路径后仅保留主输出，旧目录不再自动维护。每个实例应使用独立目录或互不重叠的文件名模板，匹配模板的历史文件都会纳入清理范围。

**故障与停服**　启动时无法打开文件会返回构造错误。热更时格式校验失败会拒绝新配置。若新路径通过校验但实际打开失败，Logger 继续写旧文件，记录错误并在关闭时返回。文件错误不阻断主输出。文件写入和轮转复用当前写入流程，慢盘仍可能拖慢同步调用或异步队列消费。关闭时等待队列排空、文件关闭和后台维护完成，受 `shutdown_timeout` 限制。

## 异步写入

`slog` 先调用 `Enabled` 检查级别，再把记录交给 `Handle`。业务协程按当前格式编码，直接根据记录级别选择入队优先级。入队成功后由唯一的 Worker 按顺序拼接、写出并回收缓冲区。业务对象在日志调用返回后可以修改，热更格式也不会改变已入队的内容。

```yaml
logger:
  level: info
  async: true
  queue_size: 24576
  batch_size: 0
  flush_interval: 50ms
  shutdown_timeout: 5s
```

省略 `async` 时跟随节点模式。其余四项的默认值如上，填 0 使用默认值，负数无效。修改 `async`、`queue_size` 需重启，其他配置支持热更新。

**批量写入**　省略 `batch_size` 或设为 `0` 时，Worker 在每次出队前按当前队列使用率决定批次上限。下表中的条数按默认容量计算。自定义队列容量时按相同比例调整分界点。

| 使用率 | 当前积压 | 单批上限 | 取出时机 |
| --- | ---: | ---: | --- |
| 低于 25% | 0–6143 | 1024 | 有日志时根据连续写入情况决定是否短暂合批 |
| 25% 至不足 50% | 6144–12287 | 1024 | 立即取出 |
| 50% 至不足 75% | 12288–18431 | 2048 | 立即取出 |
| 75% 及以上 | 18432–24576 | 4096 | 立即取出 |

显式配置正数会固定单批上限。例如 `batch_size: 1024` 在高峰期也不超过 1024 条。要让旧配置启用自适应，可热更为 `batch_size: 0`。每批按入队顺序调用一次 `Write`，队列里已取出的记录不再占用槽位。

- **低流量**　空闲后的第一条日志立即唤醒 Worker。连续写出不足 16 条时，有多少就取多少。
- **持续写入**　连续写出至少 16 条且队列仍有积压时，下一批允许短暂等待。目标条数取单批上限和队列容量四分之一中的较小值。达到目标、200 微秒计时结束或到达下次刷新时间，任一条件满足就重新检查积压和配置并取出当前批次。实际延迟还取决于系统调度和输出速度。
- **告警与停服**　WARN 或 ERROR 入队、开始关闭时立即结束合批等待。高优先级记录仍按原顺序写出。

若输出支持 `Flush() error`，队列空闲时立即刷新。持续积压时，每批写完检查是否已到 `flush_interval`。该间隔无法中断阻塞的写入。

**分级丢弃**　队列只限制条数，单条日志和批次均不限字节。大记录会增加内存占用。默认容量下，按入队前的积压条数执行以下规则。

| 当前积压 | 处理方式 |
| --- | --- |
| 0–21503 | 所有通过级别检查的日志均可入队 |
| 21504–23807 | 丢弃 DEBUG 和 INFO，保留 WARN 和 ERROR |
| 23808–24575 | 仅 ERROR 可入队 |
| 24576 | ERROR 由业务协程同步写标准错误，每个 1 秒窗口最多 10 条，超出也丢弃。其他级别全部丢弃 |

调整容量后，约 1/8 留给 WARN 和 ERROR，其中约 1/32 的总容量专供 ERROR。已入队记录不会被挤出。队列满时不等待空位，但应急写标准错误仍可能阻塞调用方。

## Grafana 监控与 PromQL

[![Logger 运行状态示例，player-03 队列已满，player-02 使用率达到 85%](grafana-logger.svg)](grafana-logger.svg)

启用 [Metrics](../../plugins/prommetrics/README.md) 后，Prometheus 可通过 `/metrics` 抓取以下 `root.Stats()` 指标。上图为面板示意。共享同一个 Logger 的服务只采集一次。队列长度不含 Worker 已取出的批次，同步实例的容量为 0。

| `Stats()` 字段 | 指标名 | 类型与含义 |
| --- | --- | --- |
| `QueueSize` | `mote_logger_queue_size` | Gauge，当前排队条数 |
| `QueueCapacity` | `mote_logger_queue_capacity` | Gauge，队列总容量 |
| `HighWatermark` | `mote_logger_queue_high_watermark` | Gauge，实例启动以来的最大积压 |
| `Written` | `mote_logger_written_total` | Counter，主输出成功写入的条数 |
| `FileWritten` | `mote_logger_file_written_total` | Counter，文件副本完整写入的批次所含条数 |
| `FileErrors` | `mote_logger_file_errors_total` | Counter，文件打开、写入、轮转、维护和关闭错误次数 |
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

**每条消息都记录 INFO 时，默认配置在 1 万玩家集中投递的 120 万条日志中未观察到丢弃。** 将玩家数翻倍后，默认配置仍丢弃了 8,091 条。对高频且允许采样的业务日志，仍建议按需采样。

测试使用真实 Logger 和[玩家执行组设计](../../docs/server/architecture.md)的模拟实现。每名玩家各有一个 FIFO 邮箱，按需启动协程，组内串行扣除道具、更新经验，玩家之间并行。测试未覆盖正式 ActorRuntime、网络、数据库和地图逻辑，结果仅用于评估日志开销。

- **分散投递**　每毫秒向不同玩家投递 100 条消息。
- **集中投递**　每 200 ms 向每名玩家投递两条消息。1 万玩家每波 2 万条，2 万玩家每波 4 万条。
- **运行环境**　Windows amd64，Go 1.26.1，`GOMAXPROCS=16`。使用集群异步 JSON，主输出写入临时文件，不调用 `fsync`。本节未启用文件副本。

三组配置在同一版自研 Handler 上轮换执行，每组每个场景 6 轮，每轮 2 秒。旧配置使用 8192 条队列、固定 256 条批次。扩容组使用 24576 条队列、固定 1024 条批次。默认组在扩容基础上开启自适应。每轮停服排空后核对文件行数和 `Stats()`，确保写入与丢弃条数之和等于尝试记录的条数。

| 玩家与投递方式 | 配置 | 消息 P99（ms） | 消息 P99.9（ms） | 丢弃条数 | 丢弃率 |
| --- | --- | ---: | ---: | ---: | ---: |
| 1 万分散 | 旧配置 | 0.084 | 0.189 | 0 | 0% |
| 1 万分散 | 扩容、固定批次 | 0.091 | 0.275 | 0 | 0% |
| 1 万分散 | **默认自适应** | 0.110 | 1.044 | 0 | 0% |
| 1 万集中 | 旧配置 | 7.848 | 10.178 | 45,913 | 3.826% |
| 1 万集中 | 扩容、固定批次 | 7.965 | 9.774 | 0 | 0% |
| 1 万集中 | **默认自适应** | 7.651 | 9.826 | 0 | 0% |
| 2 万集中 | 旧配置 | 14.218 | 15.719 | 216,611 | 9.025% |
| 2 万集中 | 扩容、固定批次 | 14.308 | 15.889 | 19,906 | 0.829% |
| 2 万集中 | **默认自适应** | 15.449 | 17.186 | 8,091 | 0.337% |

延迟从消息进入邮箱算到业务处理完成，包含排队和日志调用，不含 Worker 后续写入。表中取各轮分位数的中位数。丢弃率按六轮累计计算，1 万玩家每组 120 万条，2 万玩家每组 240 万条。

在 2 万玩家集中投递时，自适应组实际写出了 18 批 2048 条和 1 批 4096 条。相比扩容后固定批次，丢弃更少，消息 P99 增加约 1.14 ms。该组丢弃集中在 1 轮，环境和调度波动会影响结果。1 万玩家分散投递时三组都未触发扩批，仍有尾延迟差异。上线时应结合实际输出速度、队列峰值和玩家消息延迟复测。

<details>
<summary>历史对照 · 扩容前的 INFO 采样测试（8192 条队列、固定 256 条批次）</summary>

以下为此前独立运行的 1 万玩家测试。集中投递且逐条记录时，共丢弃 71,119 条 INFO 日志。改为每 10 条记录一次后，六轮均未观察到日志丢弃。

| 投递方式 | INFO 记录策略 | P99（ms） | P99.9（ms） | 日志丢弃率 |
| --- | --- | ---: | ---: | ---: |
| 分散 | 不记录 | 0.497 | 2.471 | — |
| 分散 | 每 10 条记录一次 | 0.193 | 0.417 | 0% |
| 分散 | 逐条记录 | 0.411 | 0.752 | 0% |
| 集中 | 不记录 | 2.206 | 3.067 | — |
| 集中 | 每 10 条记录一次 | 3.011 | 5.452 | 0% |
| 集中 | 逐条记录 | 11.178 | 15.277 | 5.93% |

每个场景分两批共运行 6 轮，每轮 2 秒、20 万条业务消息。延迟从消息进入邮箱算到业务处理完成，包含排队和日志调用时间，不含 Worker 后续写入时间。表中取各轮分位数的中位数。丢弃率按六轮丢弃条数除以尝试记录的日志总数计算，采样跳过的消息不计入丢弃。

**如何解读结果**　集中逐条记录时，六轮都触及了 INFO 入队上限 7,168 条，单轮丢弃率在 1.59% 到 14.42% 之间。即使关闭日志，分散投递的 P99 也在 0.068 到 212.064 ms 之间波动。测试环境有明显抖动，不能据此推断采样比关闭日志更快。

旧版标准 Handler 在此前三轮集中逐条记录测试中的 P99 为 36.340 ms，丢弃率为 1.73%。新版省去了标准 Handler 的共享写入锁和入队前的字节复制，突发时仍受队列容量和 Worker 写入速度限制。两次测试分开运行，无法将差异单独归因于 Handler。

</details>

### 文件双写与轮转压测

**1 万玩家逐条记录 INFO 时，三种写入方式均未观察到丢弃。** 2 万玩家集中投递时，默认双写的丢弃率高于单写。若需要压缩归档，建议先用实际日志量验证轮转频率。

沿用上面的玩家邮箱、运行环境和统计口径，使用默认自适应批次。单写仅将主输出写入临时文件，双写通过 `file.path` 再写一份独立文件。每种组合运行 6 轮，表中每格为**消息 P99（ms）/ 日志丢弃率**。

| 玩家与投递方式 | 每轮时长 | 仅主输出 | 默认双写（100 MiB） | 双写并压缩归档 | 压缩组轮转阈值 |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1 万分散 | 2 秒 | 0.0773 / 0% | 0.0843 / 0% | 0.0926 / 0% | 8 MiB |
| 1 万集中 | 2 秒 | 6.8567 / 0% | 7.5379 / 0% | 6.8234 / 0% | 8 MiB |
| 2 万集中 | 2 秒 | 12.7993 / 0.2006% | 15.9295 / 0.8053% | 12.9898 / 5.0658% | 8 MiB |
| 2 万集中 | 4 秒 | 14.6331 / 0.6369% | 14.7129 / 1.1640% | 13.4715 / 1.2472% | 100 MiB |

2 秒组默认双写未触发轮转，压缩组将阈值降至 8 MiB 以触发频繁轮转，两组差异同时受轮转频率和 Gzip 压缩影响。4 秒组统一使用 100 MiB 阈值，两种双写方式每轮均轮转一次。

共 72 轮，尝试记录 28,800,000 条日志。双写组将归档解压后连同当前文件一起校验，18,943,360 行日志与主输出逐字节一致。主输出错误、文件错误和应急输出均为 0。

### 256 KiB 文件缓冲对照

**保留 Worker 直接批量写入。** 额外缓冲能减少小批次写文件的耗时，但在模拟玩家邮箱中，消息 P99 和日志丢弃率没有稳定改善。

Worker 已将多条日志合并为一批。实验组仅在文件副本上增加 256 KiB 的 `bufio.Writer`，在队列空闲、忙时每隔 50 ms、文件切换及关闭时刷新。两组交替运行，与上节的双写压测分开执行，仅比较同一轮实验内的两种写法。

**固定数据重放**　按原始批次和刷新位置重放相同日志，仅计文件副本的写入和刷新耗时。每组预热后运行 8 轮，取中位数。

| 数据来源 | 数据量 | 直接批量写 | 增加缓冲 | 底层 `Write` 次数（直接 → 缓冲） |
| --- | ---: | ---: | ---: | ---: |
| 1 万分散 | 32.66 MiB | 49.689 ms | 26.485 ms | 6,856 → 1,746 |
| 1 万集中 | 32.66 MiB | 14.075 ms | 14.228 ms | 214 → 147 |
| 2 万集中 | 63.17 MiB | 29.285 ms | 27.755 ms | 385 → 260 |

**模拟玩家邮箱**　两组均开启双写，轮转阈值为 100 MiB，关闭压缩。每种组合运行 6 轮，2 秒组未轮转，4 秒组每轮轮转一次。

| 玩家与投递方式 | 每轮时长 | 直接写 P99（ms） | 缓冲写 P99（ms） | 直接写丢弃率 | 缓冲写丢弃率 |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1 万分散 | 2 秒 | 0.0792 | 0.0832 | 0% | 0% |
| 1 万集中 | 2 秒 | 6.6884 | 7.9943 | 0% | 0% |
| 2 万集中 | 2 秒 | 13.9213 | 13.8159 | 1.9208% | 2.0280% |
| 2 万集中 | 4 秒 | 14.9123 | 14.0901 | 1.2898% | 2.8651% |

1 万玩家分散投递的固定数据重放耗时降低了 46.7%，但同负载下消息 P99 未降低。2 万玩家集中投递 4 秒时，6 对测试中有 5 对的缓冲组丢弃更多。共 48 轮，成功写入的 18,905,796 行日志与文件副本逐字节一致，主输出错误、文件错误和应急输出均为 0。

### Logger 独立基准

在同一台机器上运行 `BenchmarkLoggerWith`，每轮从玩家服务日志派生 10,000 次 `With("player_id", i)`，共 3 轮。异步模式下，单次派生的分配次数从 36 次降到 5 次，分配量从 2,427 字节降到 279 字节。这里统计创建时累计分配的字节数，不代表每名在线玩家的常驻内存。

在仓库根目录执行。`Discard` 测量没有实际 I/O 时的开销，`File` 写临时文件，不调用 `fsync`。两组都包含格式化和最终排空。对照 `ns/op` 时同时检查 `drop-%`（丢弃率）和 `records/batch`（平均每批成功写入条数）。

```sh
go test -run '^$' -bench BenchmarkLogger -benchmem -benchtime=5000x -count=3 ./framework/logger
```

[配置](logger.go) · [Handler](handler.go) · [格式化](format.go) · [环形队列](queue.go) · [批量写入与统计](output.go) · [文件轮转](file.go) · [归档清理](archive.go) · [集成与并发测试](logger_test.go)
