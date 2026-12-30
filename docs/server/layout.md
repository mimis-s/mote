# 服务端文件规划与验收

[服务端架构](architecture.md) · [运行模式](deployment.md) · [共享协议](../protocol.md)

仓库根目录只设一个 Go 模块。通用框架放在 `framework/`，可选插件放在 `plugins/`，游戏业务放在 [server/](../../server/README.md)，Godot 客户端放在 [client/](../../client/README.md)。单点和集群共用[同一启动入口](startup.md)。下图列出包的职责和后续规划，具体用法见[已实现的组件](../../README.md#已实现的组件)。

```text
mote/
├── go.mod
├── go.sum
├── .env.example
├── cmd/
│   ├── protoc-gen-mote/             # 已实现，生成强类型 Actor 引用、接口与 gRPC Server 适配器
│   └── bot/main.go                  # 跨网关、地图与比赛压测
├── framework/                       # 通用框架，不导入本项目 internal 包
│   ├── app/                         # 已实现，启动参数、服务选择、应用启停与组件钩子
│   ├── di/                          # 已实现，对象注册、构建、注入与释放
│   ├── config/                      # 已实现，YAML 加载、按段注入与校验
│   ├── logger/                      # 已实现，启动日志、异步批量写入、热更新与队列统计
│   ├── clock/                       # 已实现，游戏调时、Redis 快照同步和断线校准
│   ├── uid/                         # 已实现，Snowflake 本地发号、解析与机器租约校验
│   ├── registry/                    # 已实现，节点身份、编号租约、服务发布与发现
│   ├── actor/                       # 运行时，不引用游戏业务包
│   │   ├── README.md                # 注册与调用示例、源码及测试导航
│   │   ├── docs/                    # 运行时架构图、执行组调度图与压测报告
│   │   ├── actor.go                 # 已实现，引用、请求、错误、根入口与组内调用
│   │   ├── context.go               # 已实现，调用身份、执行环境、调用栈与重入校验
│   │   ├── factory.go               # 已实现，泛型工厂、服务依赖与组成员装配
│   │   ├── runtime.go               # 已实现，节点与服务启停、维护、显式创建和销毁
│   │   ├── instance.go              # 已实现，Keyed 分片表和 Spread 实例池
│   │   ├── dispatch.go              # 已实现，本地与远程分发、选址和跨节点调用栈
│   │   ├── invoke.go                # 已实现，生成引用共用的强类型调用与接收入口
│   │   ├── grpc.go                  # 已实现，按本机启用的生成工厂注册服务端并管理监听
│   │   ├── group.go                 # 已实现，组员管理、跨组准入与排空
│   │   ├── mailbox.go               # 已实现，有界 FIFO、按需消费与控制消息预留
│   │   ├── limiter.go               # 已实现，服务级并发和积压额度、热更新
│   │   ├── timer.go                 # 定时投递和取消
│   │   └── transport.go             # 定向投递、请求响应和事件接口
│   ├── transport/
│   │   ├── local/                   # 本地执行组调用与进程内事件总线
│   │   ├── rpc/                     # 已实现，gRPC 拦截器、熔断、并发保护与自适应批推
│   │   │   └── wire/                # 框架内部调用元数据与网关流的生成代码
│   │   └── mq/                      # 发布、确认、重试和失败队列
│   ├── router/                      # 已实现，节点选择，支持 Affinity、Balanced、Direct
│   ├── cluster/
│   │   ├── lease.go                 # 分片分配、续租、代次检查
│   │   └── drain.go                 # 就绪状态、排空和接管
│   ├── tracing/                     # 已实现，追踪接口、粒度和采样标记
│   └── storage/                     # 通用连接管理，不含游戏集合定义
│       └── redisx/                  # 已实现，Redis 单机、哨兵和集群客户端的 DI 注入与启动检查
├── plugins/                         # 按节点显式注册，共用 Application 与 DI 生命周期
│   ├── management/                  # 已实现，节点管理端口、存活与就绪探针
│   ├── oteltracing/                 # 已实现，OTel SDK、采样、OTLP gRPC 与 JSONL 导出
│   ├── pprof/                       # 已实现，按需挂载 Go 性能诊断路由
│   └── prommetrics/                 # 已实现，Prometheus 观察接口、快照与 HTTP 导出
├── client/                          # Godot 原生客户端
├── proto/mote/public/v1/            # 两端共享的公开消息
├── server/main.go                   # 读取模式、进程角色、信号与停服
├── server/config/                   # 单点和同机三进程配置
├── server/proto/                    # 服务端内部 Actor 协议
├── server/internal/
│   ├── bootstrap/
│   │   ├── node.go                  # 服务装配和启动配置
│   │   └── rpc.go                   # 内部 RPC 凭证和调用链检查
│   ├── player/player.go             # 登录、玩家属性和挑战入口
│   ├── repo/
│   │   ├── repo.go                  # 登录和战斗仓储接口、服务级 DI 注册
│   │   ├── storage.go               # MongoDB 连接、字段投影与本地角色文件
│   │   └── repo_test.go             # 仓储权限、角色归属和作用域隔离
│   ├── battle/battle.go             # 无状态回合制战斗
│   ├── gateway/
│   │   ├── server.go                # WebSocket 接入与连接回收
│   │   ├── session.go               # 登录、登出和消息分发
│   │   ├── online.go                # 在线归属、顶号与断线清理
│   │   ├── httpapi/                 # 登录、大厅、回放、健康检查
│   │   ├── delivery/                # 玩家邮箱、事件寻址、离线认领与消费确认
│   │   └── ws/                      # 握手、心跳、信封校验、批量分发
│   ├── actors/
│   │   ├── session/actor.go         # 连接与身份绑定
│   │   ├── account/actor.go         # 账号与单点登录仲裁
│   │   ├── player/actor.go          # 角色、切图、存档
│   │   ├── realm/actor.go           # 区服状态与实例分配
│   │   ├── mapactor/
│   │   │   ├── actor.go             # 入图、离图、Tick 和广播
│   │   │   └── projection.go        # AOI 视野与回放全场状态
│   │   ├── match/actor.go           # 准备、赛果提交、返回原图
│   │   └── replay/actor.go          # 有序录制、分块、发布
│   ├── sim/                         # MapActor 使用的纯计算逻辑
│   │   ├── step.go
│   │   ├── movement.go
│   │   ├── aoi/grid.go
│   │   └── rules/finish.go          # 到达终点的示例规则
│   ├── replay/                      # 编码、切块、读取和完整性校验
│   ├── events/                      # 待发记录转发与幂等消费者
│   ├── storage/redis/               # 集群在线会话、条件续期与玩家锁
│   ├── storage/mongodb/
│   │   ├── indexes.go               # 唯一索引、查询索引、TTL
│   │   ├── accounts.go              # 账号与会话
│   │   ├── realms.go
│   │   ├── characters.go            # 版本条件更新
│   │   ├── matches.go               # 赛果与待发事件
│   │   ├── replays.go               # 回放清单和分块
│   │   └── leases.go                # 集群租约与受保护写入
│   └── gen/                         # Protobuf、gRPC、强类型 Actor 引用与服务端适配器
├── game/maps/spawn.json             # 两端共享的公开地图资源
├── deploy/
│   ├── standalone/compose.yaml      # 本地 MongoDB 和单点服务
│   └── k8s/
│       ├── base/                    # 各角色 Deployment、Service、Ingress
│       └── overlays/test/           # 多 Pod、MongoDB 副本集、MQ 联调
└── tests/
    ├── fixtures/proto/              # 双端共享二进制样例
    ├── integration/                 # 已覆盖双模式 Actor 调用、可靠事件与时钟广播，后续补充业务契约和回放
    └── cluster/                     # 跨节点、重投、租约和故障恢复
```

## 依赖与验证顺序

业务包依赖 `framework/actor` 的抽象和各自声明的存储接口。`server/internal/bootstrap` 登记实现，`framework/di` 装配组件和服务工厂，`framework/app` 协调启停。框架使用的内部 RPC 类型须放在 `framework/` 下或通过适配器接入，避免反向依赖 `server/internal/gen`。`sim` 不访问网络、数据库或系统时钟。单元测试紧邻源文件，游戏跨进程测试见 [server/game_test.go](../../server/game_test.go)，框架集成测试放在 `tests/`。

| 阶段 | 交付与验收 |
| --- | --- |
| S0 双模式骨架 | 完成协议生成、Actor 生命周期、邮箱、两套适配器和部署配置。相同测试 Actor 在单点本地收发，在 Kubernetes 跨 Pod 走 gRPC 和 MQ。两种模式的全局和定向消息统一通过 NATS 投递 |
| S1 身份与角色 | MongoDB 建索引，配置两个测试区，验证建角、角色归属、维护状态、跨网关顶号和旧代次拒绝 |
| S2 地图 | MapActor 完成移动、碰撞、视野、跨区隔离、掉线重连和存档。用固定输入比较两种模式的每步位置 |
| S3 比赛回放 | 双人完成一局，校验关键帧、随机跳转、分块幂等和唯一赛果。重启后仍可读取已发布回放 |
| S4 故障与容量 | 执行[双模式验收](deployment.md)和[回放异常用例](replay.md)，输出地图步耗时、邮箱积压、跨节点流量和录制成本 |
