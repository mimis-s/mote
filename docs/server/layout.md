# 服务端文件规划与验收

[服务端架构](architecture.md) · [运行模式](deployment.md) · [共享协议](../protocol.md)

以下目录为计划新增的 Go 工程文件。仓库根目录只设一个 Go 模块。通用框架放在 `framework/`，游戏业务放在 `internal/`。单点和集群共用[同一启动入口](startup.md)。

```text
mote/
├── go.mod
├── go.sum
├── .env.example
├── cmd/
│   ├── mote/main.go                 # 读取模式、进程角色、信号与停服
│   └── bot/main.go                  # 跨网关、地图与比赛压测
├── framework/                       # 通用框架，不导入本项目 internal 包
│   ├── app/
│   │   ├── application.go           # 进程生命周期和启动失败清理
│   │   ├── component.go             # 组件初始化、启动和停止
│   │   └── root.go                  # RootActor，按服务工厂创建子 Actor
│   ├── di/                          # 自研轻量级依赖注入容器
│   │   ├── container.go             # 登记构造函数、配置值与接口绑定
│   │   ├── scope.go                 # 父子作用域查找、显式覆盖和来源校验
│   │   ├── graph.go                 # 解析依赖、检查环与输出错误链
│   │   └── build.go                 # 按需构造并复用共享实例
│   ├── config/                      # 启动参数、配置加载与校验
│   ├── logger/                      # 启动日志与正式日志
│   ├── actor/                       # 运行时，不引用游戏业务包
│   │   ├── actor.go                 # Actor、Ref、Context、生命周期
│   │   ├── system.go                # 注册、激活、监督、卸载
│   │   ├── mailbox.go               # 有界队列、串行处理、背压
│   │   ├── timer.go                 # 定时投递和取消
│   │   └── transport.go             # 定向投递、请求响应和事件接口
│   ├── transport/
│   │   ├── local/                   # 本地邮箱调用与进程内事件总线
│   │   ├── rpc/                     # gRPC 客户端、接收端、流式批推
│   │   └── mq/                      # 发布、确认、重试和失败队列
│   ├── cluster/
│   │   ├── directory.go             # 路由缓存与节点地址
│   │   ├── lease.go                 # 分片分配、续租、代次检查
│   │   └── drain.go                 # 就绪状态、排空和接管
│   └── storage/                     # 通用连接管理，不含游戏集合定义
├── internal/
│   ├── bootstrap/
│   │   ├── services.go              # 注册服务 Actor 工厂与部署分组
│   │   ├── standalone.go            # 本地路由和进程内事件总线
│   │   └── cluster.go               # 集群路由、RPC、MQ、租约适配器
│   ├── services/                    # 服务 Actor，管理各类业务子 Actor
│   ├── gateway/
│   │   ├── httpapi/                 # 登录、大厅、回放、健康检查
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
│   ├── storage/mongodb/
│   │   ├── indexes.go               # 唯一索引、查询索引、TTL
│   │   ├── accounts.go              # 账号与会话
│   │   ├── realms.go
│   │   ├── characters.go            # 版本条件更新
│   │   ├── matches.go               # 赛果与待发事件
│   │   ├── replays.go               # 回放清单和分块
│   │   └── leases.go                # 集群租约与受保护写入
│   └── gen/                         # Go Protobuf 与 gRPC 生成代码
├── game/maps/spawn.json             # 两端共享的公开地图资源
├── deploy/
│   ├── standalone/compose.yaml      # 本地 MongoDB 和单点服务
│   └── k8s/
│       ├── base/                    # 各角色 Deployment、Service、Ingress
│       └── overlays/test/           # 多 Pod、MongoDB 副本集、MQ 联调
└── tests/
    ├── fixtures/proto/              # 双端共享二进制样例
    ├── integration/                 # 双模式业务契约、数据库、回放
    └── cluster/                     # 跨节点、重投、租约和故障恢复
```

## 依赖与验证顺序

业务包依赖 `framework/actor` 的抽象和各自声明的存储接口。`internal/bootstrap` 登记实现，`framework/di` 装配组件和服务工厂，`framework/app` 协调启停。框架使用的内部 RPC 类型须放在 `framework/` 下或通过适配器接入，避免反向依赖 `internal/gen`。`sim` 不访问网络、数据库或系统时钟。单元测试紧邻源文件，跨进程测试放在 `tests/`。

| 阶段 | 交付与验收 |
| --- | --- |
| S0 双模式骨架 | 完成协议生成、Actor 生命周期、邮箱、两套适配器和部署配置。相同测试 Actor 在单点本地收发，在 Kubernetes 跨 Pod 走 gRPC 和 MQ。单点不依赖 MQ |
| S1 身份与角色 | MongoDB 建索引，配置两个测试区，验证建角、角色归属、维护状态、跨网关顶号和旧代次拒绝 |
| S2 地图 | MapActor 完成移动、碰撞、视野、跨区隔离、掉线重连和存档。用固定输入比较两种模式的每步位置 |
| S3 比赛回放 | 双人完成一局，校验关键帧、随机跳转、分块幂等和唯一赛果。重启后仍可读取已发布回放 |
| S4 故障与容量 | 执行[双模式验收](deployment.md)和[回放异常用例](replay.md)，输出地图步耗时、邮箱积压、跨节点流量和录制成本 |
