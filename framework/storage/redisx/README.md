# Redis 连接与注入

每个 `di.SingleProvide` 在节点构建时创建一个原生 `go-redis` 客户端。服务和 Actor 直接注入所需类型，复用该客户端管理的连接池。配置只在启动时读取，修改后重启节点生效。

## 单实例

在 `node.yaml` 中配置一个实例。单机可以省略 `mode`，地址必须显式提供。

```yaml
redis:
  default:
    mode: standalone
    addrs: ["127.0.0.1:6379"]
    db: 0
    pool_size: 32
    max_active_conns: 64
    ping_timeout: 5s
```

在 [App Builder](../../app/README.md) 上登记一次。下例使用 `github.com/mimis-s/mote/framework/storage/redisx` 和 `github.com/redis/go-redis/v9`。

```go
// 使用 --config 启动时，NewBuilderFromArgs 已经登记了 *config.Config。
builder.Add(di.SingleProvide(redisx.New("redis.default")))

// Actor 工厂会在服务装配时填充依赖。
type PlayerDeps struct {
    Redis redis.UniversalClient // 节点共享的客户端。
}
```

手工创建 Builder 时，先通过 `config.Load("node.yaml")` 加载配置，检查错误后调用 `builder.Add(di.Supply(file))`。配置路径也可直接指向顶层段，例如将 `addrs` 放在 `redis` 下并使用 `redisx.New("redis")`。

业务直接调用 `deps.Redis.Get(ctx, key).Result()`、`Set`、`Pipeline` 等原生方法。可以长期持有客户端，业务无需调用 `Close`。通过 `deps.Redis.PoolStats()` 读取连接池统计。

## 多实例

例如会话放在哨兵管理的主节点，缓存放在 Redis Cluster。

```yaml
redis:
  session:
    mode: sentinel
    addrs: ["sentinel-a:26379", "sentinel-b:26379", "sentinel-c:26379"]
    master_name: session-master
  cache:
    mode: cluster
    addrs: ["cache-a:6379", "cache-b:6379"]
    pool_size: 16
```

```go
type SessionRedis interface{ redis.UniversalClient }
type CacheRedis interface{ redis.UniversalClient }

type PlayerDeps struct {
    Session SessionRedis // 会话连接池。
    Cache   CacheRedis   // 缓存连接池。
}

func registerRedis(b *app.Builder) {
    b.Add(
        di.SingleProvide(redisx.NewAs[SessionRedis]("redis.session")),
        di.SingleProvide(redisx.NewAs[CacheRedis]("redis.cache")),
    )
}
```

[DI](../../di/README.md) 按声明类型区分依赖。两个接口都要使用 `type X interface{ ... }` 定义。若都写成 `type X = redis.UniversalClient`，两者是同一类型，构建时会报重复注册。

需要给一个已有客户端增加接口名时，使用 `di.Bind[SessionRedis, redis.UniversalClient]()` 复用默认实例。对同一路径调用两次 `NewAs` 会创建两个独立的客户端。

## 配置和生命周期

| 配置项 | 说明 |
| --- | --- |
| `mode`、`addrs` | 单机只允许一个地址。哨兵填写哨兵地址。集群即使只有一个种子地址也要设置 `mode: cluster` |
| `username`、`password`、`db` | 数据节点认证和数据库编号。集群只允许 DB 0 |
| `master_name`、`sentinel_username`、`sentinel_password` | 仅哨兵模式使用，必填主节点名称，哨兵认证与数据节点认证分开 |
| `pool_size`、`min_idle_conns`、`max_active_conns` | 每个数据节点的基础池大小、最少空闲连接、最大活动连接。计算总连接预算时要计入 Pod 数和数据节点数 |
| `pool_timeout`、`dial_timeout`、`read_timeout`、`write_timeout` | 等待连接、建连、读取和写入时限。例如 `500ms` 或 `2s`，零值沿用驱动默认设置 |
| `ping_timeout` | 启动探测超时，默认 5 秒。常规请求开启 `ContextTimeoutEnabled`，可传入带截止时间的上下文 |

1. `Build` 通过 [config.Read](../../config/README.md) 校验选中的段，创建客户端并执行一次 `PING`。探测只检查当前可用路径，不逐个检查所有副本。
2. 认证或探测失败时，工厂先关闭本次创建的客户端。DI 逆序回收此前已构造的实例，节点启动失败。
3. 服务单独停止时保留节点连接池。整个节点停服时，DI 在服务释放后关闭客户端。

Registry 继续使用独立的连接池，隔离租约续期和业务请求。[GameClock](../../clock/README.md) 的 `clock.NewRedisStore` 可以借用注入的客户端。

## 验证

```sh
go test -race ./framework/storage/redisx ./framework/config
```

[测试](redis_test.go) 使用本机 miniredis 验证读写、哨兵发现、单种子集群选型、超时、回滚和连接释放。多节点故障切换需在真实部署中验证。
