# DI 容器的依赖注册与解析

[组件生命周期与启停编排](lifecycle.md) · [启动流程](../../docs/server/startup.md) · [泛型 Actor 工厂](../../docs/server/actor-factory.md) · [设计问答](../../docs/server/summary.md)

**已确认**　自研轻量级 DI 容器，允许显式覆盖，禁止隐式覆盖。同类型的多个固定用途实例通过[泛型标记类型](tagged.md)区分。

**设计草案**　下文的 API、两级作用域、冲突处理细则和装配算法是建议方案。代码片段用于讨论，尚未接入服务端。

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
    di.Override[Logger](func(base di.Parent[Logger]) Logger {
        return base.Value.With("service", "player")
    }),
    di.ScopeProvide(NewPlayerCache), // func(Logger) *PlayerCache
    di.Provide(NewPlayerStore), // func(*MongoPool, *PlayerCache, Logger) *MongoPlayerStore
    di.Bind[PlayerStore, *MongoPlayerStore](),
)
player.Actor("player", actor.Register[PlayerActor, PlayerDeps]())

world := node.Service("world")
world.Actor("map", actor.Register[MapActor, MapDeps]())
```

示例约定 `With` 返回新的日志视图，保留原 Logger 的字段。若在原对象上直接修改字段，其他服务仍会受影响。作用域隔离决定注入哪一个对象，不能隔离业务代码对共享对象的写入。

| 请求依赖的位置 | 最终使用的对象 | 原因 |
| --- | --- | --- |
| `PlayerDeps.Log` | 玩家 Logger | 玩家作用域有显式覆盖 |
| `NewPlayerStore` 的 Logger 参数 | 玩家 Logger | 构造函数登记在玩家作用域 |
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
| `Provide(ctor)` | 普通构造函数，只注入不启停 | 首版接受 `func(A, B) T` 或 `func(A, B) (T, error)`，允许零参数，拒绝可变参数 |
| `Bind[I, T]()` | 接口 I 指向已登记类型 T | 要求 T 实现 I，共享 T 的实例、缓存和释放权 |
| `Override[T](ctor)` | 在子作用域显式覆盖祖先的 T | 构造结果声明为 T。可完全替换，或用 `Parent[T]` 包装父实现 |
| `scope.Actor(kind, reg)` | 需要装配的 Actor 工厂入口 | 同一运行时内注册名唯一；每份入口携带依赖字段描述和装配函数 |

每个作用域用 Go 类型本身（`reflect.Type`）做本地键，保留模块名、构造函数名和声明位置用于报错。依赖图上的绑定由 **作用域 ID + 类型** 标识，缓存按最终提供者的身份区分。两个包的同名类型、指针和值、接口与具体实现分别处理。

登记 `*MongoPlayerStore` 后，容器不自动扫描它能实现哪些接口。需要 `PlayerStore` 时必须显式绑定，或让构造函数直接声明返回 `PlayerStore`。首版同作用域同类型只允许一个默认值。多个固定用途的实例参见[泛型标记类型方案](tagged.md)。

## 3. 明确覆盖的语义

| 本地已有同键 | 祖先已有同键 | 本次声明 | 处理 |
| --- | --- | --- | --- |
| 否 | 否 | 普通注册 | 登记本地提供者 |
| 否 | 是 | 无本地声明 | 直接继承祖先绑定 |
| 否 | 是 | 普通注册 | 拒绝隐式覆盖，提示改用 `Override` |
| 否 | 是 | `Override` | 只替换当前分支的可见绑定 |
| 否 | 否 | `Override` | 报错，找不到覆盖目标 |
| 是 | 任意 | 任意再次登记 | 报重复绑定，列出两个声明来源 |

这里的普通注册指未显式声明覆盖的所有注册，包含 `Supply`、`Provide`、`SingleProvide`、`ScopeProvide` 和 `Bind` 的输出键。首版不允许同级替换。即使先登记子模块再登记父模块，最终校验结果也应一致。父子作用域之间采用继承查找，不复制父作用域的全部实例。

### 为什么要提供 Parent[T]

玩家覆盖 Logger 时，如果写成 `func(log Logger) Logger`，普通查找会命中正在构造的玩家 Logger 自身，形成自环。建议用 `type Parent[T any] struct { Value T }` 明确要求从声明位置的父作用域开始查找 T。该包装只用作构造参数，不写入容器缓存。首版只在覆盖同一类型时开放此语法。

接口别名也在声明它的作用域内解析。例如节点把 `Logger` 绑定到 `*BaseLogger`，子作用域想改变 `Logger` 就要覆盖 `Logger` 这个键。单独覆盖具体类型不会悄悄改变继承来的接口绑定。

## 4. 依赖图如何生成

建议将校验与实际构造拆成两个阶段，保证缺少依赖时还没有产生外部副作用。

1. **收集与冻结**　按模式和服务清单登记模块，保留所有声明，避免后写入的值覆盖先前的声明。检查签名、重复绑定、非法覆盖和重复 Actor 名称。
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
| 玩家再次普通登记 Logger | 报隐式覆盖，指出父子两处声明 |
| 同层重复登记或覆盖缺失的键 | 构图失败，不执行构造函数 |
| 覆盖 Logger 时请求普通 Logger | 报 `player/Logger → player/Logger`，提示 `Parent[Logger]` |
| 忘记绑定 PlayerStore | 报 `player → PlayerDeps.Store → PlayerStore 未绑定` |
| 节点组件依赖服务专属类型 | 报作用域不可见，拒绝向下查找 |
| 分别通过接口和具体类型请求同一对象 | 同一实例，构造和释放各一次 |
| 停止玩家服务后世界服务继续访问数据库 | 节点客户端仍可用，节点停服时才关闭 |
| 完成启动后多次激活玩家 | 每次实例状态独立，DI 解析和反射填充计数保持不变 |

## 8. 后续优化项

**集合注入（Group Injection）** 暂不纳入首版。首版按完整类型精确查找一个绑定，请求 `[]Handler` 时不会自动收集各模块的 Handler。将来若多个模块需要共同注册处理器或生命周期钩子，再评估集合声明、顺序和去重规则。
