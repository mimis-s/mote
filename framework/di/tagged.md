# 同类型多实例的泛型标记方案

**已确认**　首版采用 `di.Tagged[K, T]` 区分编译时已知的资源用途，沿用[容器的类型查找和覆盖规则](README.md)。下文代码为设计示例。

## 1. 让用途成为类型的一部分

在 `framework/di` 中只定义通用包装。类型参数 K 表示用途，T 是资源类型。实例只保存 T。

```go
type Tagged[K, T any] struct {
    Value T
}
```

在游戏的存储装配包中集中定义用途，供构造方和消费方共同引用。

```go
type PlayerDBTag struct{}
type ReplayDBTag struct{}

type PlayerDB = di.Tagged[PlayerDBTag, *mongo.Database]
type ReplayDB = di.Tagged[ReplayDBTag, *mongo.Database]
```

标记用独立类型定义，包装类型的简写用别名。若写成 `type PlayerDBTag = struct{}` 和 `type ReplayDBTag = struct{}`，两者都会指向同一种空结构体，导致注册键相同。若写成 `type PlayerDB di.Tagged[...]`，又会定义一个与泛型实例不同的新类型，混用时无法命中同一注册键。

根据 [Go 类型同一性规则](https://go.dev/ref/spec#Type_identity)，泛型实例的类型同一性取决于泛型定义和所有类型实参。因此即使 K 没有对应的值字段，两个不同标记仍能产生两个不同类型。[reflect.Type](https://pkg.go.dev/reflect#Type) 可直接作为 map 键。

## 2. 从注册到消费

假设两个逻辑库使用同一 MongoDB 部署、凭据和客户端配置。节点提供一个 [MongoDB 客户端](https://pkg.go.dev/go.mongodb.org/mongo-driver/v2/mongo#Client)，再通过 [Database](https://pkg.go.dev/go.mongodb.org/mongo-driver/v2/mongo#Client.Database) 获取两个数据库句柄。

```go
type DBDeps struct {
    Client *mongo.Client
    Config *DBConfig
}

type PlayerDBConstructor struct{}
type ReplayDBConstructor struct{}

func (PlayerDBConstructor) Constructor(d DBDeps) (PlayerDB, error) {
    return PlayerDB{Value: d.Client.Database(d.Config.PlayerName)}, nil
}

func (ReplayDBConstructor) Constructor(d DBDeps) (ReplayDB, error) {
    return ReplayDB{Value: d.Client.Database(d.Config.ReplayName)}, nil
}
```

```go
node.Add(
    di.Supply(cfg), // *DBConfig
    di.Supply(client), // 此例借用外部已初始化的 *mongo.Client
    di.Provide(PlayerDBConstructor{}),
    di.Provide(ReplayDBConstructor{}),
)
```

建议在存储适配器的构造函数处取出实际句柄。Actor 只依赖职责明确的存储接口。

```go
type PlayerStoreConstructor struct{}
type ReplayStoreConstructor struct{}

func (PlayerStoreConstructor) Constructor(d struct{ DB PlayerDB }) (PlayerStore, error) {
    return &MongoPlayerStore{db: d.DB.Value}, nil
}

func (ReplayStoreConstructor) Constructor(d struct{ DB ReplayDB }) (ReplayStore, error) {
    return &MongoReplayStore{db: d.DB.Value}, nil
}
```

```go
player.Add(di.Provide(PlayerStoreConstructor{}))
arena.Add(di.Provide(ReplayStoreConstructor{}))
```

上面假定 `player` 和 `arena` 分别是玩家与赛场服务作用域。运行时的依赖路径如下。

```text
PlayerActor → PlayerDeps → PlayerStore → PlayerDB ─┐
                                                  ├→ *mongo.Client
ReplayActor → ReplayDeps → ReplayStore → ReplayDB ─┘
```

每个逻辑库有独立的绑定和缓存槽位。此例由提供客户端的外部调用方负责关闭客户端。若由框架托管连接池，可用 [SingleProvide](lifecycle.md) 登记实现组件接口的连接池包装，在初始化后再获取数据库句柄。标记类型本身不负责关闭共享客户端。

## 3. 容器如何处理

1. **注册**　记录构造函数声明的完整返回类型。示例中的 `PlayerDB`、`ReplayDB` 和裸 `*mongo.Database` 是三个不同的键。
2. **解析**　按参数的完整类型查找。禁止自动拆包、按字段名猜测、退回默认值或任选一个实例。要求裸类型时必须另行注册裸类型。
3. **缓存**　每个作用域按绑定身份缓存。标记不引入额外子容器，也不改变资源归属。
4. **校验**　包装值本身是结构体，即使 `Value` 为 nil 也能构造成功。需要非空资源时由构造函数校验，并通过 `(PlayerDB, error)` 报错。库名为空、两个用途误配到同一库等问题也需要配置校验。
5. **运行**　启服时装配存储适配器和 Actor 工厂。处理消息时直接调用已注入的接口，无需查询标记或 DI 容器。

服务用 `Provide` 登记同一标记类型即可覆盖节点绑定。例如给赛场服务单独切换回放库，同时继承节点的玩家库。

```go
type ArenaReplayConstructor struct{}

func (ArenaReplayConstructor) Constructor(c *mongo.Client, cfg *DBConfig) (ReplayDB, error) {
    return ReplayDB{Value: c.Database(cfg.ArenaReplayName)}, nil
}

// 在赛场服务登记时调用
arena.Add(di.Provide(ArenaReplayConstructor{}))
```

依赖它的 `ReplayStoreConstructor` 必须在赛场作用域登记才能使用此覆盖。若它在节点上登记，仍然解析节点的 `ReplayDB`。需要复用原句柄时，参数用 `di.Parent[ReplayDB]`。

## 4. 使用边界和验收

| 场景 | 结果 |
| --- | --- |
| 把 `ReplayDB` 直接传给要求 `PlayerDB` 的函数 | 编译期类型不匹配 |
| 漏注册 `PlayerDB`，只登记 `ReplayDB` | 需要玩家存储时，启服校验报依赖缺失 |
| 同层两次提供 `PlayerDB` | 报重复绑定 |
| 赛场服务登记自己的 `ReplayDB` | 赛场使用本地回放库，其他服务仍继承节点回放库 |
| 两个合法的标记被配置为相同库名 | 类型系统无法识别。若要求物理隔离，由配置校验拦截 |
| 需要按运行时的区服 ID 选择数据库 | 注入 `RealmDBRouter`，由路由器管理映射和资源回收 |

若两个消费方本来就在不同服务作用域，且都只需要一个本地实例，也可以分别登记同一个普通类型。仅当一个作用域需要同时区分多个固定用途，或需要编译器防止误传时，再引入标记。
