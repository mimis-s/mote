# UID 业务编号

一个进程共享一条 Snowflake 发号序列。单点固定使用机器编号 0，集群从注册中心读取授权。游戏区服、合服组和当前 Pod 的路由信息单独维护。转服、合服或 Actor 重新激活时，保留已有业务 ID。

## 单点接入

```go
node, err := app.NewBuilder().
    Add(di.SingleProvide(uid.Standalone{})).
    Build()
if err != nil {
    return err
}
if err := node.Start(ctx); err != nil {
    return err
}
defer node.Stop(context.Background())

id, err := uid.New()
if err != nil {
    return err
}
fmt.Println(int64(id), id.Timestamp(), id.MachineID(), id.Sequence())
```

在节点登记一次即可。需要在组件启动时发号的服务，构造器接收 `*uid.Generator`，由 [Application](../app/README.md) 保证 UID 先启动、后停止。`generator.Next()` 与 `uid.New()` 共用序列。应用启动前、停服后以及旧实例重新调用时返回 `uid.ErrNotReady`。同一进程同时只允许一个节点接管全局入口。

## 编码与时间

| 位段 | 位数 | 规则 |
| --- | ---: | --- |
| 63 | 1 | 符号位固定为 0，保留 ID 0 |
| 62～24 | 39 | 从 2026-01-01 00:00:00 UTC 起，每 4 ms 一个刻度，约 69.7 年 |
| 23～12 | 12 | MachineID，单点用 0，集群用 1～4095 |
| 11～0 | 12 | 同一机器每刻度最多 4096 个序列号 |

- 服务端使用底层为 `int64` 的 `uid.ID`。浏览器协议通过 `id.String()` 传十进制字符串，避免精度丢失。
- 启动时记录 UTC 时间，以单调时钟推进。进程内保留各机器编号最后发出的 ID，重建应用时也不会重用旧序列。系统校时不会改变正在运行的发号器的时间基准。
- 每次接管机器编号都跳过启动所在的 4 ms 刻度。即使本进程曾用过该编号，交接前也可能有另一个进程在同一刻度发过号。
- 发号只访问内存。等待交接刻度结束或序列耗尽时会释放锁，醒来后重新校验授权。不同机器的 ID 不能用于确定全局事件顺序，需要业务时间时应单独记录。
- 纪元、位宽和精度是存档格式的一部分。超过编码范围返回 `uid.ErrTime`，禁止回绕。

## 集群接入约定

[Registry](../registry/README.md) 负责分配编号、续租、撤销和可选的持久化时间窗口，并自动装配 [LeaseSource](generator.go) 和共享发号器。通过 YAML 配置时，应用只需登记一次。

```go
registry.RegisterFromConfig(builder)
```

各集群使用互不重叠的闭区间，例如 A 使用 1～511，B 使用 512～1023。各节点应和注册中心共用同一份范围配置。全局发号入口在启动时只接管一个机器编号，不随配置热更新换号。

| 注册中心发布的本地快照 | UID 的检查 |
| --- | --- |
| `MachineID`、`Generation` | 启动时验证范围和非零代次，运行期间任一变化均撤销当前发号权限 |
| `Deadline` | 使用保留单调时钟的本地安全截止时间。到期或收到撤销快照后返回 `uid.ErrLease`，当前实例不会因迟到的续租恢复发号 |
| `StartTick`、`EndTick` | 可选的半开区间，单位是相对纪元的 4 ms 刻度。启动时两端为零可不启用。启用后越界或撤掉窗口均返回 `uid.ErrWindow` |

每次发号都读取一次本地快照。`UIDLease()` 应当只读取并发安全的内存状态，禁止远程请求、阻塞等待或递归发号。注册中心须隔离迟到的旧租约响应，即使业务空闲期间没有调用 UID，也不能让过期租约恢复。

**跨进程唯一性的前提**是同一机器编号的不同进程不重复使用相同时间刻度。单点编号 0 只能由一个进程独占。进程重启后内存记录丢失，注册中心租约数据丢失、机器编号过快复用或系统时钟回拨都可能造成重号。需要严格保护时，由注册中心在可靠存储中预留互不重叠的时间窗口。UID 不负责分布式互斥和持久化。

## 验证

```sh
go test -race ./framework/uid
go test -run '^$' -bench BenchmarkNew -benchmem ./framework/uid
```

[编码与入口](uid.go) · [发号和授权](generator.go) · [并发、时间边界与启停测试](uid_test.go)
