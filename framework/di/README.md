# DI 容器的依赖注册与解析

[组件生命周期与启停编排](lifecycle.md) · [启动流程](../../docs/server/startup.md) · [泛型 Actor 工厂](../../docs/server/actor-factory.md) · [设计问答](../../docs/server/summary.md)

## 当前可用的最小版本

使用 Go 1.22 或更高版本，导入 `github.com/mimis-s/mote/framework/di`。`di.Provide` 接收具有 `Constructor` 方法的对象。形参数量不限，必须固定，返回值为 `(T, error)`。下面用配置和日志两个依赖构建存储实例。

```go
type StoreConstructor struct{}

func (StoreConstructor) Constructor(cfg *Config, log Logger) (*Store, error) {
    return NewStore(cfg, log)
}

func buildStore(cfg *Config, log Logger) (*Store, error) {
    node := di.NewNode()
    if err := node.Add(di.Supply(cfg), di.Supply(log), di.Provide(StoreConstructor{})); err != nil {
        return nil, err
    }
    if err := node.Build(); err != nil {
        return nil, err
    }
    return di.Resolve[*Store](node)
}
```

| 方法形参 | 注入规则 |
| --- | --- |
| `Constructor()` | 无依赖 |
| `Constructor(d StoreDeps)` | 单个依赖结构体按字段注入，所有字段都要导出 |
| `Constructor(base di.Parent[Logger])` | 服务构造器返回 `Logger` 时，可用此参数读取节点的原始 Logger |
| `Constructor(cfg *Config)` | 单个非结构体值按类型注入 |
| `Constructor(cfg *Config, log Logger, opts Options)` | 按声明顺序匹配每个参数的完整类型，包括结构体值。同类型形参共享一个实例 |

单线程注册和构建。`Build` 先检查所有方法签名和依赖图，再按顺序通过反射调用构造器。裸函数、可变参数和错误返回签名均在构建时被拒绝。需要额外编译期检查时，单参数构造器可用 `di.Constructor[D, T]` 做接口断言，多参数构造器可声明对应的 Go 接口。

调用统一写成 `di.Provide(ctor)`，不再传入显式泛型类型参数。构建成功后禁止追加注册，重复构建或读取均复用已有实例。构造器请保持无外部副作用，当前没有启停和回滚管理。

在仓库根目录执行 `go test ./framework/di` 可运行[单元测试和完整示例](container_test.go)。

### 接口绑定

`di.Bind[I, T]()` 将接口 I 指向已注册的 T。下面的例子中，按 `io.Reader` 和 `*strings.Reader` 获取的是同一个对象。

```go
node := di.NewNode()
if err := node.Add(
    di.Bind[io.Reader, *strings.Reader](),
    di.Supply(strings.NewReader("mote")),
); err != nil {
    return err
}
if err := node.Build(); err != nil {
    return err
}
reader, err := di.Resolve[io.Reader](node)
```

绑定可以先于目标登记，目标可由 `Supply`、`Provide` 或其他接口绑定提供。`Build` 在调用构造器前检查接口兼容性、目标缺失、重复绑定和循环依赖。接口可用于构造方法的形参或依赖结构体的导出字段。见[接口绑定测试](bind_test.go)。

### 服务作用域与隐式覆盖

节点提供默认日志。玩家服务为日志加上服务名，世界服务继续共享节点日志。

```go
type Logger interface {
    With(key, value string) Logger
}

type PlayerLoggerConstructor struct{}

func (PlayerLoggerConstructor) Constructor(base di.Parent[Logger]) (Logger, error) {
    return base.Value.With("service", "player"), nil
}

func buildNode(log Logger) (*di.Container, error) {
    node := di.NewNode()
    player := node.Service("player")
    node.Service("world")
    if err := node.Add(di.Supply[Logger](log)); err != nil {
        return nil, err
    }
    if err := player.Add(di.Provide(PlayerLoggerConstructor{})); err != nil {
        return nil, err
    }
    if err := node.Build(); err != nil {
        return nil, err
    }
    return node, nil
}
```

- `node.Service(name)` 按名称复用服务。空名称、嵌套服务、构建中或构建成功后新增服务均返回 `nil`。
- `di.Resolve[Logger](node.Service("player"))` 读取玩家日志。服务先查本地，再查节点。节点和其他服务无法访问玩家私有依赖。`With` 应返回新对象，避免修改共享日志。
- 服务用 `Supply`、`Provide` 或 `Bind` 注册与节点相同的类型，即可在本服务内覆盖。需要包装原实例时，返回 T 的构造器可接收 `Parent[T]`。同一作用域内重复登记仍会报错。
- 只调用 `node.Build()`。所有作用域校验通过后，先构造节点，再按服务创建顺序构造各服务。全部成功后才开放读取。失败可重试，已执行的构造器会重新运行。

完整测试见[服务作用域与覆盖](scope_test.go)。

### DI 容器关系图

以玩家存储为例，`Build` 先把配置注入 `StoreDeps.Config`，再将存储接口和同一份配置传给玩家构造器。按接口或具体类型读取，得到的都是同一个存储实例。相关测试见[构造器注入](container_test.go)和[接口绑定](bind_test.go)。

![DI 容器关系图。Add 登记配置、构造器和接口绑定，Build 按依赖顺序注入，Resolve 通过 PlayerStore 和 *MongoPlayerStore 读取同一实例。](di-graph.svg)

## 后续设计

以下章节中尚未实现的 API 仅用于说明设计。

**已确认**　服务内同类型注册隐式覆盖节点绑定。同一作用域内的多个固定用途实例通过[泛型标记类型](tagged.md)区分。

**实现边界**　节点和服务两级作用域、继承与隐式覆盖已实现。下文的受管组件、Actor 工厂接入和按入口筛选依赖仍在设计中。

## 1. 从玩家服务的日志需求出发

节点提供默认日志和 MongoDB 客户端。玩家服务希望自己的日志带有 `service=player` 字段，世界服务继续使用默认日志。两个服务复用同一个数据库客户端。

```go
node := di.NewNode()
node.Add(
    di.Supply(cfg),             // cfg 的声明类型为 *Config
    di.SingleProvide(NewNodeLogger), // func(*Config) *NodeLogger
    di.Bind[Logger, *NodeLogger](),
    di.SingleProvide(NewMongo),      // func(*Config, Logger) (*MongoPool, error)
)

player := node.Service("player")
player.Add(
    di.Provide(PlayerLoggerConstructor{}),
    di.ScopeProvide(NewPlayerCache), // func(Logger) *PlayerCache
    di.Provide(PlayerStoreConstructor{}), // 依赖 MongoPool、PlayerCache 和 Logger
    di.Bind[PlayerStore, *MongoPlayerStore](),
)
player.Actor("player", actor.Register[PlayerActor, PlayerDeps]())

world := node.Service("world")
world.Actor("map", actor.Register[MapActor, MapDeps]())
```

示例约定 `With` 返回新的日志视图，保留原 Logger 的字段。若在原对象上直接修改字段，其他服务仍会受影响。作用域隔离决定注入哪一个对象，不能隔离业务代码对共享对象的写入。

| 请求依赖的位置 | 最终使用的对象 | 原因 |
| --- | --- | --- |
| `PlayerDeps.Log` | 玩家 Logger | 玩家服务登记了自己的 Logger |
| `PlayerStoreConstructor` 的 Logger 依赖 | 玩家 Logger | 构造器登记在玩家作用域 |
| `MapDeps.Log` | 节点 Logger | 世界作用域继承节点默认值 |
| `NewMongo` 的 Logger 参数 | 节点 Logger | 构造函数登记在节点，即使玩家服务最先请求数据库 |
| `PlayerDeps.Store` 和直接请求 `*MongoPlayerStore` | 同一存储实例 | 接口绑定只建立别名 |

## 2. 注册的对象与唯一键

**注册只收集声明。** 先收齐本节点选中的模块，再检查冲突和依赖关系。注册时不执行构造函数，不连接数据库，不启动 goroutine。

| 操作 | 登记内容 | 建议约束 |
| --- | --- | --- |
| `Supply(value)` | 已经创建的值，例如启动配置 | 用声明类型作键。默认由传入方管理资源 |
| `SingleProvide(ctor)` | 节点级受管组件 | 一个节点一份，由节点统一启停 |
| `ScopeProvide(ctor)` | 服务级受管组件 | 每个登记它的服务作用域一份，随作用域启停 |
| `Provide(ctor)` | 普通构造器，只注入不启停 | `Constructor` 接受固定形参或单个依赖结构体，返回 `(T, error)` |
| `Bind[I, T]()` | 接口 I 指向已登记类型 T | 要求 T 实现 I，共享 T 的实例、缓存和释放权 |
| `scope.Actor(kind, reg)` | 需要装配的 Actor 工厂入口 | 同一运行时内注册名唯一；每份入口携带依赖字段描述和装配函数 |

每个作用域用 Go 类型本身（`reflect.Type`）做本地键，保留模块名、构造函数名和声明位置用于报错。依赖图上的绑定由 **作用域 ID + 类型** 标识，缓存按最终提供者的身份区分。两个包的同名类型、指针和值、接口与具体实现分别处理。

登记 `*MongoPlayerStore` 后，容器不自动扫描它能实现哪些接口。需要 `PlayerStore` 时必须显式绑定，或让构造函数直接声明返回 `PlayerStore`。首版同作用域同类型只允许一个默认值。多个固定用途的实例参见[泛型标记类型方案](tagged.md)。

## 3. 隐式覆盖规则

| 服务登记次数 | 节点已登记同类型 | 处理 |
| --- | --- | --- |
| 0 | 是 | 继承节点实例 |
| 1 | 否 | 作为服务私有依赖 |
| 1 | 是 | 服务优先使用本地绑定，节点和其他服务不受影响 |
| 2 次及以上 | 任意 | 报重复绑定 |

覆盖按完整类型匹配，登记先后不影响结果。服务只缓存自己的绑定，查不到时再读取节点实例。

### 为什么要提供 Parent[T]

玩家覆盖 Logger 时，如果写成 `Constructor(log Logger) (Logger, error)`，普通查找会命中正在构造的玩家 Logger 自身，形成自环。`di.Parent[Logger]` 明确要求读取节点的 Logger。该包装可以用作单个形参、多个形参之一或依赖结构体字段，只在覆盖同一类型时有效，不写入容器缓存。

接口别名也在声明它的作用域内解析。例如节点把 `Logger` 绑定到 `*BaseLogger`，子作用域想改变 `Logger` 就要覆盖 `Logger` 这个键。单独覆盖具体类型不会悄悄改变继承来的接口绑定。

## 4. 依赖图如何生成

建议将校验与实际构造拆成两个阶段，保证缺少依赖时还没有产生外部副作用。

1. **收集与冻结**　按模式和服务清单登记模块。检查签名、同层重复绑定、无效的 `Parent[T]` 参数和重复 Actor 名称。
2. **确定入口**　入口包括节点运行时、显式启用的基础组件以及各服务的 Actor 工厂。只沿入口可达的依赖构图。未选中的 K8s 模块不会让单点启动依赖 MQ。
3. **定位提供者**　普通参数沿当前作用域向上查找，父级参数从父作用域开始查找。父级看不到子级，兄弟作用域彼此不可见。RPC 对端通过逻辑地址访问。
4. **展开构造参数**　命中一个提供者后，切换到**该提供者的声明作用域**，再解析它自身的参数。别名同样按声明作用域解析目标。遍历时记录请求入口、字段名、构造函数和参数序号。
5. **检测环并排序**　深度优先遍历，记录未访问、访问中、已完成三种状态。再次遇到访问中的同一绑定时，输出完整循环路径。依赖全部完成后将当前节点追加到构造计划。独立节点按稳定顺序遍历，避免依赖 Go map 的遍历顺序。

以下伪代码展示最容易出错的查找步骤。生产实现还需携带错误路径和处理别名。

```text
visit(scope, key):
    binding = lookup(scope, key)                # 当前层开始向上查找
    id = (binding.owner, binding.key)
    if state[id] == visiting: reportCycle()
    if state[id] == done: return id

    state[id] = visiting
    for param in binding.dependencies:
        start = binding.owner
        if param.requiresParent: start = start.parent
        dep = visit(start, param.key)
        recordEdge(id, dep)
    state[id] = done
    plan.append(id)
    return id
```

以玩家服务最先请求存储为例，解析得到以下关系。箭头表示“依赖于”。

```text
player/PlayerDeps
├── Log   → player/Logger → node/Logger → node/*NodeLogger → node/*Config
└── Store → player/PlayerStore → player/*MongoPlayerStore
                                  ├── player/Logger
                                  ├── player/*PlayerCache → player/Logger
                                  └── node/*MongoPool
                                      ├── node/*Config
                                      └── node/Logger
```

若始终按发起请求的玩家作用域查找，节点共享数据库客户端就可能永久绑定玩家 Logger。换个启动顺序又会得到不同结果。按声明作用域展开依赖可以消除这种顺序影响。

## 5. 构造、缓存与资源管理

- **执行计划**　首版建议启动时串行构造。参数从已完成的依赖槽位读取。构造函数返回错误或必需对象为空时终止装配并报告来源链。成功后才写入所属作用域的实例缓存。
- **复用**　同一绑定被多个入口引用时只构造一次。接口别名直接复用目标槽位。子作用域继承对象不取得释放权。覆盖产生的包装器只释放自己创建的资源。
- **启动**　构造函数只组装对象。正式连接、监听和订阅放在组件生命周期。组件自行清理初始化失败的半成品，Application 在每次初始化成功后立即登记清理责任。详见[启停编排草案](lifecycle.md)。
- **运行**　完成装配后冻结绑定和工厂表。Actor 按逻辑类型取工厂，工厂直接引用已装配的依赖。业务代码不保存容器，也无需在收消息时按类型解析。

## 6. 与泛型 Actor 工厂衔接

[泛型工厂示例](../../docs/server/actor-factory.md)中的 `Registration` 是闭包，只有执行它时才会调用 `Fill`。为了在构造前发现全部字段依赖，建议正式注册描述额外暴露 `D` 的类型信息。

```go
type Registration struct {
    DepsToken any // 保存 (*D)(nil)，只用于启动期读取类型
    Build func(Resolver) (Factory, error)
}
```

注册泛型工厂时自动写入类型标记，业务侧仍写 `Register[PlayerActor, PlayerDeps]()`。DI 在编排期读取依赖结构体的导出字段，按字段声明类型生成依赖边与字段写入计划。构造完共享依赖后，`Build` 里的 `Fill` 仅把已解析实例填入对应字段。此时不再临时发现新的依赖。

ActorSystem 只接收构造完成的工厂。它不依赖具体的 PlayerActor，PlayerActor 也不把其他 Actor 实例登记成构造参数。玩家与地图的双向消息不会形成 DI 循环。

## 7. 建议验收用例

| 场景 | 预期结果 |
| --- | --- |
| 调换玩家、世界两个模块的登记顺序 | 数据库客户端始终复用节点 Logger，玩家日志字段不外泄 |
| 节点和玩家服务各登记一次 Logger | 玩家使用本地 Logger，世界服务继承节点 Logger |
| 同层重复登记或请求不存在的 `Parent[T]` | 构图失败，不执行构造函数 |
| 覆盖 Logger 时请求普通 Logger | 报 `player/Logger → player/Logger`，提示 `Parent[Logger]` |
| 忘记绑定 PlayerStore | 报 `player → PlayerDeps.Store → PlayerStore 未绑定` |
| 节点组件依赖服务专属类型 | 报作用域不可见，拒绝向下查找 |
| 分别通过接口和具体类型请求同一对象 | 同一实例，构造和释放各一次 |
| 停止玩家服务后世界服务继续访问数据库 | 节点客户端仍可用，节点停服时才关闭 |
| 完成启动后多次激活玩家 | 每次实例状态独立，DI 解析和反射填充计数保持不变 |

## 8. 后续优化项

**集合注入（Group Injection）** 暂不纳入首版。首版按完整类型精确查找一个绑定，请求 `[]Handler` 时不会自动收集各模块的 Handler。将来若多个模块需要共同注册处理器或生命周期钩子，再评估集合声明、顺序和去重规则。
