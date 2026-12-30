# 游戏服务端

首版提供游客登录和单人闯关。三个服务使用同一个入口，服务间的调用由 Protobuf 生成。项目代码集中在 `server/`，与[Godot 客户端](../client/README.md)分开，复用仓库根目录的 Go 模块和框架。

## 启动

在仓库根目录执行以下命令。默认使用 [standalone.yaml](config/standalone.yaml)，无需外部数据库、Redis 或 NATS。

```sh
go run ./server
```

WebSocket 地址为 `ws://127.0.0.1:8080/ws/v1`。可以直接运行端到端测试验证完整流程，不需要先启动服务。

```sh
go test -v ./server -run '^TestGame$'
```

## 一次请求如何执行

```mermaid
sequenceDiagram
    participant C as WebSocket 客户端
    participant G as Gateway · Session
    participant P as Player · Keyed
    participant B as Battle · Spread
    C->>G: GuestLogin (seq=1)
    G->>P: Login()
    P-->>G: 玩家编号、攻击力
    G-->>C: GuestProfile (ack=1)
    C->>G: Challenge (seq=2, stage=1)
    G->>P: Challenge()
    P->>B: Fight(关卡, 攻击力)
    B-->>P: 胜负、每回合剩余血量
    P-->>G: BattleResult
    G-->>C: BattleResult (ack=2)
```

| 服务 | 生命周期与边界 |
| --- | --- |
| [Gateway](internal/gateway/session.go) | 一条连接创建一个 Session，断开即销毁。网关用 UID 分配游客编号，同一连接按序处理消息。重新连接会获得新身份 |
| [Player](internal/player/player.go) | 按玩家 ID 激活，优先访问上次成功的节点。缓存可重建的角色属性，空闲 5 分钟后进入回收范围 |
| [Battle](internal/battle/battle.go) | 8 个无状态实例分担请求。一次挑战对应一场战斗，用请求编号标识战斗。玩家先攻，敌方存活才反击 |

### 调试业务日志

VS Code 按 F5 后在「调试控制台」看服务端日志，命令行启动则看当前终端。Godot 在编辑器的「输出」面板显示客户端日志。服务端与客户端各自运行，改动代码后需分别重新启动。

| 查看位置 | 如何跟踪一次挑战 |
| --- | --- |
| Godot · 网络 | 找到发送的 `seq` 和返回的 `ack`，查看消息字节数和往返耗时 `rtt_ms` |
| Gateway | 按 `player_id` 和 `seq` 找到上行的 `request_id`，下行记录 `ack` 和从读取完成到写入完成的 `elapsed`。两端的 `bytes` 都包含 Protobuf 信封，不含 WebSocket 帧头、TLS 和 TCP 开销 |
| Player | 按 `request_id` 查看 `Challenge`、调用 Battle 的 `FightRequest` 和返回的 `BattleResult`，`data` 保存对应协议正文。空的 `GuestLogin` 显示为 `{}` |
| Battle | 同一请求记录战斗开始、逐回合血量和最终结果。本版本的 `battle_id` 等于该次挑战的 `request_id` |
| Godot · 战斗播放 | 用 `battle_id` 核对每回合。点击回看只产生本地播放日志 |

仓库的单点和同机集群开发示例均设置 `logger.level: debug`。改为 `info` 后约 5 秒生效，保留连接、登录、战斗结果与异常，停止输出逐包详情、协议正文和回合日志。调试级别会增加输出量，正式部署建议使用 `info`，涉及凭据的协议不要直接记录原文。

### 客户端协议

每条二进制帧传一个 [ClientEnvelope](../proto/mote/public/v1/game.proto)，上限 4 KiB。服务端返回同一文件定义的 `ServerEnvelope`。版本固定为 1，序号从 1 递增，`ack` 对应本次请求序号。下面用 Protobuf 文本格式展示两次请求，实际传输用二进制。

```protobuf
version: 1 seq: 1 guest_login {}
```

```protobuf
version: 1 seq: 2 challenge { stage: 1 }
```

- 玩家初始攻击力为 20，支持关卡 1、2、3。第 1 关胜利时共 3 回合，剩余 70 点生命。第 3 关会在第 4 回合落败。
- 业务编号在服务端用 `int64`，对客户端返回十进制字符串。客户端不能传入玩家编号、属性或内部 RPC 标头。
- 版本或序号错误返回 `BAD_VERSION`、`BAD_SEQUENCE`，不推进序号。未登录、重复登录和无效关卡分别返回 `LOGIN_REQUIRED`、`ALREADY_LOGGED_IN`、`INVALID_ARGUMENT`。文本帧或损坏的 Protobuf 会关闭连接。
- 当前只返回本局逐回合记录。正式账号、跨连接恢复、持久化存档和历史回放尚未接入。

## 同机三进程

本地先运行 Redis，地址为 `127.0.0.1:6379`。在三个终端中分别启动服务。Gateway 独占 WebSocket 端口，Player 和 Battle 分别监听内部端口 9102、9103。

```sh
go run ./server --mode cluster --services battle --config server/config/battle.yaml
go run ./server --mode cluster --services player --config server/config/player.yaml
go run ./server --mode cluster --services gateway --config server/config/gateway.yaml
```

[启动装配](internal/bootstrap/node.go)在所有节点登记完整声明，只启动所选服务。单点走进程内调用，跨进程由 Registry、Router 和 gRPC 处理。此版本只使用同步调用。

未设置 `MOTE_RPC_TLS_DIR` 时，内部 RPC 只允许可信开发机的回环连接。同机模式无法鉴别本机进程身份。跨主机时，每个进程用该变量指定独立目录，提供 `ca.crt`、`tls.crt` 和 `tls.key`，使用集群专用 CA。每个服务一个进程，证书 CN 分别为 `gateway`、`player`、`battle`，服务端证书的 SAN 必须覆盖 `registry.endpoint` 中的 IP 或域名。修改配置中的注册中心、节点地址和网关监听地址，外部 WSS 由反向代理终止 TLS。[RPC 身份和调用链检查](internal/bootstrap/rpc.go)

## 修改协议

公开消息放在 `proto/mote/public/v1/`，内部服务放在 [server/proto](proto/game.proto)。生成文件已入项目，正常构建不需要协议工具。安装[生成器](../docs/protocol.md#生成和验证)后，在仓库根目录执行以下命令。

```sh
protoc -I proto --go_out=. --go_opt=module=github.com/mimis-s/mote proto/mote/public/v1/game.proto
protoc -I proto -I server/proto --go_out=. --go_opt=module=github.com/mimis-s/mote --go-grpc_out=. --go-grpc_opt=module=github.com/mimis-s/mote --mote_out=. --mote_opt=module=github.com/mimis-s/mote server/proto/game.proto
```

[端到端测试](game_test.go)使用真实 WebSocket 和 gRPC，在本机验证单点、三进程和三进程双向 TLS。测试使用临时证书和内存 Redis 模拟服务。
