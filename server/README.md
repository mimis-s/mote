# 游戏服务端

提供登录、顶号、登出、单人闯关和[生存匹配与 KCP 同步](#生存匹配与-kcp-同步)。四个服务使用同一个入口，服务间的调用由 Protobuf 生成。项目代码集中在 `server/`，与[Godot 客户端](../client/README.md)分开，复用仓库根目录的 Go 模块和框架。

## 启动

在仓库根目录执行以下命令。默认使用 [standalone.yaml](config/standalone.yaml)，匹配需要先启动 Redis（默认 `127.0.0.1:6379`）。只调试登录和单人闯关时可将 `registry` 改为 `registry: {}`，跳过 Redis 和 KCP。

```sh
go run ./server
```

WebSocket 地址为 `ws://127.0.0.1:8080/ws/v1`。可以直接运行端到端测试验证完整流程，不需要先启动服务。

```sh
go test -v ./server -run '^TestGame$'
```

## 账号与存档

输入账号后点击「登录」或按回车。Player 按账号读取存档，首次登录自动创建角色。账号使用 3–24 个英文字母、数字或下划线，忽略大小写。并发首次登录依靠存储唯一性保证只创建一个角色。

当前仅按账号名识别玩家。知道账号名即可登录并接管该角色，适用于可信测试环境。

- 单点示例在 `server/data/players/` 保存角色文件，已由 Git 忽略。每个账号使用独立文件，临时文件写完后以硬链接发布，需要支持硬链接的本地文件系统。
- 集群示例在 MongoDB 的 `mote.players` 中保存账号、角色编号、攻击力和创建时间。账号作为主键，玩家编号建立唯一索引。所有 Player 节点必须连接同一数据库。
- 如需单点使用 MongoDB，将 `standalone.yaml` 中整个 `player` 段换成下方配置。可用 `MOTE_MONGO_URI` 注入含凭据的地址。切换存储需重启，已有文件不会自动迁移。

```yaml
player:
  mongo_uri: "mongodb://127.0.0.1:27017"
  database: mote
```

### Repo 的读写范围

[Player 服务](internal/player/player.go)在自己的 DI 作用域调用 [repo.RegisterPlayer](internal/repo/repo.go)。Actor 工厂按类型注入三个接口，所有 Player 实例共用一个存储连接池。Gateway、Match 和 Battle 的作用域都无法解析这些接口。

| 注入接口 | 读取范围 | 写入范围 |
| --- | --- | --- |
| `repo.Login.LoadOrCreate` | 按账号返回规范化账号、玩家编号、攻击力 | 仅当账号不存在时插入新角色。编号、初始攻击力、创建时间由服务端提供。已有存档不会被覆盖 |
| `repo.Login.Load` | 自动重连时读取原角色资料 | 仅读取，角色不存在时拒绝恢复 |
| `repo.Combat.Attack` | 账号和玩家编号同时匹配时，仅返回攻击力 | 只读。找不到匹配的角色时返回 `repo.ErrNotFound`，不会创号 |
| `repo.Inbox` | 写入时校验账号与玩家编号，按玩家读取待发通知、记录回执 | `Append`、`Next`、`Confirm` 仅供 Player 使用，原文不可覆盖 |

[存储实现](internal/repo/storage.go)统一管理 MongoDB 连接、索引和关闭流程。MongoDB 查询通过字段投影限制返回内容，本地文件模式遵循相同的接口约束。三个 Repo 使用独立实现，Actor 拿不到 MongoDB 客户端、集合或通用更新方法。

目前权限边界在 Go 接口层。三个接口都注入 Player Actor，共用同一个 MongoDB 身份。新增业务数据时，按用途定义查询或写入方法，只把需要的接口注入对应 Actor。

## 一次请求如何执行

```mermaid
sequenceDiagram
    participant C as WebSocket 客户端
    participant G as Gateway · Session
    participant P as Player · Keyed
    participant B as Battle · Spread
    C->>G: ReqLogin (seq=1)
    G->>P: Login(account)
    P-->>G: 玩家编号、账号和攻击力
    G->>G: 绑定会话，关闭同账号的旧连接
    G-->>C: RespLogin (ack=1)
    C->>G: ReqChallenge (seq=2, stage=1)
    G->>P: Challenge()
    P->>B: Fight(关卡, 攻击力)
    B-->>P: 胜负、每回合剩余血量
    P-->>G: RespChallenge
    G-->>C: RespChallenge (ack=2)
    C->>G: ReqLogout (seq=3)
    G-->>C: RespLogout (ack=3)
```

| 服务 | 生命周期与边界 |
| --- | --- |
| [Gateway](internal/gateway/session.go) | 协议序号跟随连接。登录后按玩家编号进入 Session，业务请求和定向事件共享邮箱。主动登出和断线都会释放本次登录的归属 |
| [Player](internal/player/player.go) | 按连接编号处理登录和自动创号。挑战按持久化玩家编号寻址，每场战斗从存档读取最新属性，空闲 5 分钟后进入回收范围 |
| [Battle](internal/battle/battle.go) | 8 个无状态实例分担单人挑战。实时房间按比赛编号管理，由 KCP 直接接入 |
| [Match](internal/match/match.go) | 独立的 Keyed MatchActor 管理排队、补位、选服与发布，不持有战斗帧 |

## 生存匹配与 KCP 同步

[Godot 客户端](../client/README.md#匹配与战斗) 已接入大厅、匹配和 KCP 战斗。也可用 [Go 联调客户端](match_test.go) 验证两条通道，测试会自行启动服务。

```sh
go test -v -count=1 ./server -run '^Test(FullMatch|ClusterMatch)$'
go test -v -count=1 ./server/internal/battle
```

```mermaid
sequenceDiagram
    participant C as 客户端
    participant G as Gateway
    participant P as Player
    participant M as Match
    participant R as Redis
    participant B as Battle
    B->>R: 登记本实例 KCP 地址并定期续期
    C->>G: WebSocket JOIN
    G->>P: 校验登录身份
    P->>M: 加入指定玩法队列
    M-->>P: QUEUED 和排队编号
    P-->>G: RespMatch
    G-->>C: 入队回执
    M->>M: 自主补位、锁定名单、选择战斗实例
    M->>R: 原子写入比赛和玩家索引，再发布成功通知
    R-->>G: 通知所有网关
    G-->>C: RespMatchReady，仅发给本机参赛玩家
    opt 首次入场或重新登录
        C->>G: WebSocket ReqGetMatch
        G->>P: 按当前登录玩家查询
        P->>R: 查比赛、核对地址、签发一次性凭证
        P-->>G: RespGetMatch
        G-->>C: 场次、玩法、种子、开局时间、地址、凭证
        C->>B: KCP 首帧兑换凭证
        B->>R: 核验本实例和玩家席位
        B-->>C: 原房间全量快照
    end
    loop 战斗期间
        C->>B: KCP 输入或保活
        B-->>C: KCP RespBattleSnapshot
    end
```

### 外围协议

[公共 Protobuf](../proto/mote/public/v1/) 使用 WebSocket 二进制信封。登录后调用，玩家身份取自当前连接。

| 操作 | 请求或推送 | 说明 |
| --- | --- | --- |
| 入队 | `match { action: JOIN mode: FIREARMS }` | 另一玩法为 `BLADES`。回执只含排队状态，无需轮询。重复入队返回当前状态 |
| 取消 | `match { action: CANCEL match_id: "…" }` | 仅锁定名单前有效 |
| 匹配成功 | `match_ready { match_id: "…" }` | 服务端主动推送，`ack=0`，无需回执 |
| 查询比赛 | `get_match {}` | 收到通知、重登或重连时调用。返回 `match_info`，没有已分配的对局则为 `IDLE` |
| 弃权 | `match { action: LEAVE match_id: "…" }` | 释放自己的席位，通知所属房间淘汰该角色 |

[Match](internal/match/match.go) 按玩法分队列。每局最多 60 人，前 2 秒只等真人，之后 8 秒逐步增加机器人名额，每 100 毫秒检查开局条件。满员锁定名单。当前每个注册域运行一个 Match，可部署多个 Gateway、Player 和 Battle。匹配进程重启会丢失未发布的队列。

[比赛存储](internal/contest/store.go) 使用同一个 `registry.redis` 和命名空间。Lua 原子检查全部席位，保存一份比赛元数据及每个真人到比赛的索引，最后通过 Redis Pub/Sub 通知各网关。通知只用于提醒，离线或错过推送时可直接查询，已经发布的比赛不依赖 Match 继续在线。地址按 Battle 实例登记，每 4 秒续期，15 秒失效。元数据保留 6 分钟，玩家首次入场和掉线恢复窗口约 30 秒，连接存活期间续期。弃权或收到结算后释放席位。

### 战斗通道

- WebSocket 使用 TCP 8080，[Battle 入口](internal/battle/kcp.go) 使用 UDP 8081。省略 `battle.kcp_listen` 时只绑定本机临时端口。跨主机部署时设置 `battle.kcp_endpoint` 为客户端可达的本实例地址，确保 UDP 流量始终到达指定实例。
- kcp-go 关闭 FEC，使用 `SetNoDelay(1, 10, 2, 1)`。每帧为 4 字节大端无符号长度加 Protobuf 正文。当前 KCP 为明文，仅用于可信环境联调。
- 连接后 3 秒内只发送 `ReqBattleInput.ticket`。32 字节随机凭证有效期 10 秒，仅能在指定 Battle 兑换一次。重复查询会替换待兑换凭证，新连接验证通过后接管旧战斗连接。
- 后续 `ReqBattleInput.seq` 从 1 递增，方向分量范围为 -100 到 100。建议每 100 毫秒发方向，松开时发零方向，空闲时每 2 秒发空正文保活，6 秒无包关闭。上行正文最多 128 字节。Battle 每 100 毫秒左右下发全量 `RespBattleSnapshot`。
- [房间](internal/battle/room.go) 按比赛编号串行处理。首位玩家入场时按元数据创建房间，从开局时间按 50 毫秒步长补齐模拟。联调地图为 160 × 160 米，60 个出生点均匀分布在中央半径 56 米的圆盘内。初始安全圈半径 80 米，后续各圈按地图尺寸等比缩小。移动上限 6 米/秒，250 毫秒无新输入停止。每轮等待 30 秒、收缩 30 秒，圈外每秒扣 20 点生命，最后一人胜出。
- Battle 不读写 MongoDB。战斗状态仅保存在所属实例内存，实例宕机无法恢复战斗帧。两个玩法当前按队列隔离，机器人只移动和跑圈，武器、载具、弹反、灵宠和回放尚未实现。

### 顶号与重连

[在线表](internal/gateway/online.go)在单点使用本地映射，集群使用 `registry.redis` 和注册域前缀。登录成功后原子替换登录令牌，向旧连接发送 WebSocket 关闭码 `4001`。旧连接清理时只删除与自身令牌匹配的记录。

主动登录省略 `ReqLogin.session_epoch`，Gateway 在成功响应的 `RespEnvelope.session_epoch` 下发新代次。自动重连沿用该代次，连接令牌仍会更换。重连响应丢失时客户端可以安全重试。单点通过原子比较替换，集群通过 Redis Lua 同时校验代次、更新归属并通知旧连接。校验失败不会替换归属或发送顶号通知。

断线清理立即释放在线归属，保留重连代次 180 秒，期间可按离线玩家处理 MQ。主动登出删除代次。在线时 Redis 代次随请求续期 300 秒，网关崩溃未执行清理时按剩余时间过期。单点重启或代次丢失后需手动登录。旧代次返回 `SESSION_REPLACED`，空值、过期或已撤销返回 `SESSION_EXPIRED`。

部署时同步升级网关和客户端。旧版客户端的自动重登请求与主动登录无法区分。代次用于防止误接管，当前按账号名主动登录仍限可信测试环境。

集群通过 Redis 发布订阅通知旧网关。即使漏掉通知，旧会话下一次请求或心跳也会因令牌不匹配被拒绝。被顶连接仅等待关闭握手，最多 1 秒。集群通过玩家锁串行化业务请求、交接和离线投递。单次处理上限 5 秒，锁有效期 15 秒，释放时校验持有者。

### 连接保活

Godot 每 30 秒发送 WebSocket Ping。[Gateway](internal/gateway/server.go) 在读取控制帧时校验当前连接，成功后将读超时刷新至 120 秒并原样回复 Pong。集群同时原子续期在线归属 180 秒、重连代次 300 秒。未登录的 Ping 只收到 Pong，不延长登录窗口。

心跳不经过业务邮箱，不调用 Player 或 Battle，也不消耗 Protobuf 序号。持续 120 秒未收到业务消息或有效心跳时，网关仍会断开连接。

### 玩家定向事件

默认不连接 NATS。启动前在消费或发布消息的节点设置 `MOTE_NATS_URL`，例如 PowerShell 的 `$env:MOTE_NATS_URL="nats://127.0.0.1:4222"`。使用开启 JetStream 的 NATS。各节点的 `mq.namespace` 和副本设置须一致，不同环境使用不同命名空间。集群默认 3 副本，同机单台 NATS 在参与消息收发的节点配置以下内容。

```yaml
mq:
  namespace: mote.dev
  replicas: 1
```

- 通过 `mq.PublishTargeted(ctx, playerID, player.PlayerNotice{Account: account, Text: text}, eventID)` 发布可靠通知。使用规范化账号，重试复用原始事件编号。
- [消费网关](internal/gateway/delivery.go)在玩家锁内查询 Redis。在线记录包括网关进程、租约代次、连接和登录代次。跨网关投递先释放锁，通过注册中心校验目标，再用 gRPC 转交。接收方在自己的玩家邮箱里复查完整归属。只有明确换代才立即重查一次。
- 确认离线时，消费网关在临时玩家邮箱内持锁调用 Player。空闲邮箱由运行时回收。归属不明或 RPC 结果未知时交由 JetStream 重投，默认 1 秒间隔、最多 210 次，耗尽后进入失败流。
- [PlayerNotice](internal/player/event.go) 按 `(PlayerID, EventID)` 幂等写入 MongoDB 的 `player_inbox` 或本地 `notice_*.json`。正文为 1–4096 字节的 UTF-8 文本。写入成功或确认内容相同后，原消费者即可确认 JetStream 消息。

### 在线推送与离线补发

1. 在线时，归属 Gateway 在通知入库后立即唤醒连接。离线时保留待发记录。登录和自动重连都先返回 `RespLogin`，再读取收件箱。已有的无回执通知也会补发。
2. [Gateway](internal/gateway/push.go) 通过 `Player.NextNotice` 读取当前待发记录中事件编号最小的一条。连接只保留一条在途通知，后续唤醒合并。等待回执期间照常处理挑战和心跳。
3. Godot 接收通知后发出 `ReqNoticeAck`。Gateway 只接受当前连接在途的编号，在玩家邮箱内复查归属。Player 保存确认标记并读取下一条。MongoDB 写入 `confirmed: true`，本地创建同名 `.json.ack` 文件。已确认记录保留用于去重。
4. 写失败或 30 秒没有回执时关闭连接。断线、顶号或登出时未确认的通知留给下一次登录。采用至少一次投递，回执丢失可能导致重发。回执表示客户端已接收，不代表玩家已阅读。

安装 `nats-server` 后运行 `go test -v ./server -run '^TestPlayerDelivery$'`，验证单点和双网关下的在线推送、顶号、断线补发、错误回执、离线积压和重复投递。

### 调试业务日志

VS Code 按 F5 后在「调试控制台」看服务端日志，命令行启动则看当前终端。Godot 在编辑器的「输出」面板显示客户端日志。服务端与客户端各自运行，改动代码后需分别重新启动。

| 查看位置 | 如何跟踪一次挑战 |
| --- | --- |
| Godot · 网络 | 找到发送的 `seq` 和返回的 `ack`，查看消息字节数和往返耗时 `rtt_ms` |
| Gateway | 按 `player_id` 和 `seq` 找到上行的 `request_id`，下行记录 `ack` 和从读取完成到写入完成的 `elapsed`。两端的 `bytes` 都包含 Protobuf 信封，不含 WebSocket 帧头、TLS 和 TCP 开销 |
| Player | 按 `request_id` 查看 `ReqChallenge`、调用 Battle 的 `ReqFight` 和返回的 `RespChallenge`。登录日志的 `created` 表示本次是否自动创建了角色 |
| Match | 按 `match_id` 查开局发布时间、真人数、机器人数量和选定的 Battle 实例 |
| Battle | 实时对局按 `match_id` 和 `player_id` 查 KCP 入场。单人挑战按 `request_id` 查逐回合血量和结果 |
| Godot · 战斗播放 | 用 `battle_id` 核对每回合。点击回看只产生本地播放日志 |

仓库的单点和同机集群开发示例均设置 `logger.level: debug`。改为 `info` 后约 5 秒生效，保留连接、登录、战斗结果与异常，停止输出逐包详情、协议正文和回合日志。调试级别会增加输出量，正式部署建议使用 `info`，涉及凭据的协议不要直接记录原文。

### 客户端协议

每条二进制帧传一个 [ReqEnvelope](../proto/mote/public/v1/req.proto)，上限 4 KiB。服务端返回 [RespEnvelope](../proto/mote/public/v1/resp.proto)。版本固定为 1，序号从 1 递增，`ack` 对应本次请求序号。下面用 Protobuf 文本格式展示两次请求，实际传输用二进制。

```protobuf
version: 1 seq: 1 login { account: "hero_1" }
```

```protobuf
version: 1 seq: 2 challenge { stage: 1 }
```

通知和回执独立于请求序号，分别使用 `ack = 0`、`seq = 0`，零值可以省略。回执没有独立响应。服务端推送与客户端回执示例如下。

```protobuf
version: 1 notice { event_id: "81" text: "活动已开启" }
version: 1 notice_ack { event_id: "81" }
```

- 玩家初始攻击力为 20，支持关卡 1、2、3。第 1 关胜利时共 3 回合，剩余 70 点生命。第 3 关会在第 4 回合落败。
- 业务编号在服务端用 `int64`，对客户端返回十进制字符串。客户端不能传入玩家编号、属性或内部 RPC 标头。
- 版本或序号错误返回 `BAD_VERSION`、`BAD_SEQUENCE`，不推进序号。未登录、重复登录和无效关卡分别返回 `LOGIN_REQUIRED`、`ALREADY_LOGGED_IN`、`INVALID_ARGUMENT`。文本帧或损坏的 Protobuf 会关闭连接。
- 登录只需传入账号，格式错误返回 `INVALID_ARGUMENT`。登出使用 `logout {}`。
- 重新登录可恢复角色资料。单人挑战记录只在本次连接内回看。实时对局通过 `get_match {}` 重新入场。

## 同机四进程

本地先运行 Redis 和 MongoDB，默认地址分别为 `127.0.0.1:6379` 和 `127.0.0.1:27017`。在四个终端中分别启动服务。Gateway 独占 WebSocket 端口。Gateway、Player、Battle 和 Match 分别监听内部端口 9101、9102、9103 和 9104。

```sh
go run ./server --mode cluster --services battle --config server/config/battle.yaml
go run ./server --mode cluster --services match --config server/config/match.yaml
go run ./server --mode cluster --services player --config server/config/player.yaml
go run ./server --mode cluster --services gateway --config server/config/gateway.yaml
```

[启动装配](internal/bootstrap/node.go)在所有节点登记完整声明，只启动所选服务。单点走进程内调用，跨进程由 Registry、Router 和 gRPC 处理。定向事件可按需启用 JetStream。

未设置 `MOTE_RPC_TLS_DIR` 时，内部 RPC 只允许可信开发机的回环连接。同机模式无法鉴别本机进程身份。跨主机时，每个进程用该变量指定独立目录，提供 `ca.crt`、`tls.crt` 和 `tls.key`，使用集群专用 CA。每个服务一个进程，证书 CN 分别为 `gateway`、`player`、`battle`、`match`，服务端证书的 SAN 必须覆盖 `registry.endpoint` 中的 IP 或域名。修改配置中的注册中心、节点地址和网关监听地址，外部 WSS 由反向代理终止 TLS。[RPC 身份和调用链检查](internal/bootstrap/rpc.go)

## 修改协议

公共协议按用途拆分。消息类型使用 `Req` 和 `Resp` 前缀，字段名继续使用小写蛇形命名，主动推送也使用 `Resp`。

| 文件 | 内容 | 示例 |
| --- | --- | --- |
| [req.proto](../proto/mote/public/v1/req.proto) | 上行信封、业务请求、KCP 输入 | `ReqLogin`、`ReqGetMatch`、`ReqBattleInput` |
| [resp.proto](../proto/mote/public/v1/resp.proto) | 下行信封、响应、推送、KCP 快照 | `RespLogin`、`RespMatchReady`、`RespBattleSnapshot` |
| [enum.proto](../proto/mote/public/v1/enum.proto) | 枚举 | `MatchMode`、`MatchPhase`、`MatchAction` |
| [error.proto](../proto/mote/public/v1/error.proto) | 公共错误响应，错误码保持字符串 | `RespError` |
| [struct.proto](../proto/mote/public/v1/struct.proto) | 嵌套数据结构 | `Round`、`Fighter` |

内部 RPC 在 [game.proto](proto/game.proto) 和 [relay.proto](proto/relay.proto) 声明服务。只在服务端使用的请求和响应分别放在 [req.proto](proto/req.proto) 和 [resp.proto](proto/resp.proto)，可以直接复用公共消息。
生成文件已入项目，正常构建不需要协议工具。安装[生成器](../docs/protocol.md#生成和验证)后，在仓库根目录执行以下命令。

```sh
protoc -I proto -I server/proto --go_out=. --go_opt=module=github.com/mimis-s/mote proto/mote/public/v1/req.proto proto/mote/public/v1/resp.proto proto/mote/public/v1/enum.proto proto/mote/public/v1/error.proto proto/mote/public/v1/struct.proto server/proto/req.proto server/proto/resp.proto
protoc -I proto -I server/proto --go_out=. --go_opt=module=github.com/mimis-s/mote --go-grpc_out=. --go-grpc_opt=module=github.com/mimis-s/mote --mote_out=. --mote_opt=module=github.com/mimis-s/mote server/proto/game.proto
protoc -I proto -I server/proto --go_out=. --go_opt=module=github.com/mimis-s/mote --go-grpc_out=. --go-grpc_opt=module=github.com/mimis-s/mote server/proto/relay.proto
```

[端到端测试](game_test.go)使用真实 WebSocket 和 gRPC，在本机验证单点、双 Gateway 跨进程顶号和双向 TLS。测试使用临时角色目录、临时证书和内存 Redis 模拟服务。
