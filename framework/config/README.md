# Config 配置加载与热更新

[App 服务注册](../app/README.md#注册和选择服务) · [DI 使用指南](../di/README.md) · [节点启停](../../docs/server/startup.md)

**公共配置在节点登记一次，所有服务自动继承。** 默认每 5 秒检查一次文件。组件保存 DI 注入的 `*config.Live[T]`，处理业务时用 `Get()` 读取当前值。需要调整运行中对象的参数时，可用 [OnChange 订阅变更](#订阅配置变化)。

只在启动时使用的配置可通过 `config.Read[T](file, "redis.session")` 读取一次。路径按点分隔，每一段对应一层 YAML 映射。只对选中的结构体做严格字段检查和 `Validate` 校验，不建立订阅或启动轮询。已返回的值不会随 `Reload` 改变。参见 [Redis 多实例接入](../storage/redisx/README.md#多实例)。

## 配置放在哪一层

| 使用场景 | 登记方式 | 生效范围 |
| --- | --- | --- |
| 节点共享 | `builder.Add(di.SingleProvide(config.Section[NodeConfig]("node")))` | 所有服务共享同一份订阅，随节点释放 |
| 服务私有 | 在玩家服务的 `Register` 中调用 `scope.Add(di.ScopeProvide(config.Section[PlayerConfig]("player")))` | 只在启用玩家服务的节点加载，随该服务释放 |
| 局部覆盖 | 在玩家服务中登记 `di.ScopeProvide(config.Section[NodeConfig]("player_node"))` | 玩家服务读取 `player_node`，其余服务继续读取 `node` |

DI 按 `*config.Live[T]` 区分依赖，段名用于定位 YAML。相同类型在同一作用域只能登记一次。覆盖会替换整个配置段，不会逐字段合并。若某项配置只在 Player Pod 上提供，把它放进 `PlayerService.Register`，其他 Pod 就无需准备这一段。

```go
type PlayerStore struct {
    node   *config.Live[NodeConfig]
    player *config.Live[PlayerConfig]
}

func (s *PlayerStore) Constructor(node *config.Live[NodeConfig], player *config.Live[PlayerConfig]) {
    s.node, s.player = node, player
}

func (s *PlayerStore) Timeout() time.Duration {
    return s.player.Get().Timeout
}
```

## 运行示例

下面的示例直接使用 DI，方便在终端观察两层配置的变化。正式启动时可用 [Builder 登记和选择服务](../app/README.md#注册和选择服务)。在当前 Go 模块下新建示例目录，将配置保存为 `local.yaml`。

```yaml
node:
  zone: east
player:
  timeout: 3s
```

将程序保存为同目录下的 `main.go`。

```go
package main

import (
    "bufio"
    "errors"
    "fmt"
    "os"
    "time"

    "github.com/mimis-s/mote/framework/config"
    "github.com/mimis-s/mote/framework/di"
)

type NodeConfig struct {
    Zone string `yaml:"zone"`
}

type PlayerConfig struct {
    Timeout time.Duration `yaml:"timeout"`
}

func (c *PlayerConfig) Validate() error {
    if c.Timeout <= 0 {
        return errors.New("timeout 必须大于零")
    }
    return nil
}

func must(err error) {
    if err != nil {
        panic(err)
    }
}

func main() {
    cfg, err := config.Load("local.yaml")
    must(err)
    node := di.NewNode()
    player := node.Service("player")
    must(node.Add(di.Supply(cfg), di.SingleProvide(config.Section[NodeConfig]("node"))))
    must(player.Add(di.ScopeProvide(config.Section[PlayerConfig]("player"))))
    must(node.Build())
    defer node.Close()

    // 两个依赖都从玩家作用域获取，节点配置会自动向上查找。
    shared, err := di.Resolve[*config.Live[NodeConfig]](player)
    must(err)
    local, err := di.Resolve[*config.Live[PlayerConfig]](player)
    must(err)
    cancel := local.OnChange(func(old, next *PlayerConfig) {
        fmt.Printf("超时从 %s 调整为 %s\n", old.Timeout, next.Timeout)
    })
    defer cancel()
    input := bufio.NewScanner(os.Stdin)
    for {
        fmt.Println(shared.Get().Zone, local.Get().Timeout)
        if !input.Scan() || input.Text() == "q" {
            return
        }
    }
}
```

在示例目录执行 `go run main.go`。每次保存文件后等待 5 秒再按回车，输入 `q` 退出。

| 操作 | 预期输出 |
| --- | --- |
| 启动 | `east 3s` |
| 同时改为 `zone: west` 和 `timeout: 0s` | 校验失败，仍输出 `east 3s` |
| 将超时修正为 `timeout: 5s` | 自动打印 `超时从 3s 调整为 5s`，按回车后输出 `west 5s` |

## 订阅配置变化

- **触发条件**　注册时不回调。初始值用 `Get()` 读取。所有活跃段校验通过并完成更新后，只通知解码结果发生变化的段。改注释、字段顺序或其他段不会触发本段通知。
- **执行顺序**　同一份 `Config` 按配置段构造顺序、回调注册顺序依次执行。回调不持有配置锁，可以取消订阅或再次调用 `Reload()`。如果已有通知正在执行，后续批次排队，重载不会等待排队的回调。使用参数 `old` 和 `next` 获取本次变更的确切版本。
- **失败处理**　回调应尽快返回。回调 panic 会记录错误，已发布的值保留，后续回调继续。需要拒绝的配置应在 `Validate()` 中检查。
- **取消订阅**　`cancel()` 可重复调用。关闭 `Live` 也会取消它的回调，已经开始的回调会继续执行。服务订阅节点共享配置时，应在自己的 `Stop` 中调用 `cancel()`，由节点负责关闭共享的 `Live`。

## 启动参数

`app.NewBuilderFromArgs` 接收去掉程序名和子命令后的参数。命令行优先于环境变量，环境变量只用于下表中的启动选项。

| 参数 | 环境变量 | 省略时 |
| --- | --- | --- |
| `--config` | `MOTE_CONFIG` | 不读文件。若登记了配置段，构建时需要自行提供 `*config.Config` |
| `--mode` | `MOTE_MODE` | `standalone` |
| `--services` | `MOTE_SERVICES` | 单点启用全部服务，集群必须指定，例如 `player,world` |

`NewBuilderFromArgs` 先检查文件，首次构建复用已读内容，后续构建重新读取。每个节点独立管理订阅和轮询。手动使用 `app.NewBuilder()` 时，可用 `config.Load(path)` 加载后通过 `builder.Add(di.Supply(cfg))` 登记。复用手动传入的 `cfg` 时，各节点也会共享这个实例。

## 装配与校验

1. `Load` 读取单份 YAML 文档，拒绝空配置、重复顶层键和语法错误。每个配置段使用独立的顶层映射，避免跨段引用 YAML 锚点。
2. `Build` 只解析已登记的段。缺段、未知结构体字段、重复字段和类型不匹配都会报错。未选中服务无需提供配置，其他未使用的顶层段不做类型校验。
3. `Section[T]` 的 `T` 填结构体。缺少字段时使用 Go 零值。若实现 `Validate() error`，框架会在初次构造和每次更新时检查必填项和业务范围。
4. 允许省略整段时，工厂可调用 `config.Section[T]("name").WithDefaults(cfg, defaults)`。每次解码先调用 `defaults() T`，再覆盖文件中提供的字段并校验。传入 `nil` 文件时只使用默认值，不启动轮询。[RPC 示例](../transport/rpc/README.md#配置与热更新)

## 自动热更新

| 操作 | 行为 |
| --- | --- |
| 自动检查 | 首个 `Section` 构造成功后，当前 `Config` 默认每 5 秒重新读取原路径一次。全部配置段共用一个轮询协程，文件内容相同时跳过解析 |
| 手动重载 | 注入 `*config.Config` 后调用 `cfg.Reload()`，同步返回结果。用 `cfg.SetReloadInterval(0)` 关闭轮询，传入正的 `time.Duration` 可恢复或调整间隔 |
| 发布条件 | 所有仍在使用的节点与服务配置段都必须通过严格解码和业务校验。单段失败时整批保留旧值，自动检查会记录错误并继续重试 |
| 读取 | `Get()` 只执行一次原子指针读取。一次业务操作取一次指针并复用，禁止修改其中的字段、切片和映射 |
| 服务关闭 | DI 自动取消本作用域的订阅，无需等待正在执行的文件读取或校验。已关闭订阅的 `Get()` 返回 `nil`，节点共享配置继续可用。最后一个订阅关闭后停止轮询 |

**一致性范围**　所有段先统一校验，再逐段替换原子指针。并发读取多个段时可能看到不同版本。需要同时生效的字段应放进同一个配置段，通过一次 `Get()` 读取。

建议写完临时文件再替换原路径，避免读取写入中的文件。校验方法应只检查当前值，避免在校验中再次调用重载或修改订阅。运行模式、服务清单和环境变量只在启动时读取。

[配置加载与构造](config.go) · [热更新](live.go) · [配置测试](config_test.go) · [热更新测试](live_test.go) · [启动参数](../app/config.go) · [跨服务注入测试](../app/config_test.go)
