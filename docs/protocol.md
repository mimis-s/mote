# Go 与浏览器共享协议

[服务端设计](server/architecture.md) · [客户端设计](client/architecture.md) · [比赛回放](server/replay.md)

从第一版开始使用 **Protobuf 二进制**。HTTP 业务请求和响应使用 `application/protobuf`，GET 参数放在路径或查询串。WebSocket 每条二进制消息承载一个信封。内部 RPC、MQ 和回放分块也使用 Protobuf，内部协议不发布到浏览器。

## 1. 文件与生成

```text
proto/
├── mote/public/v1/
│   ├── auth.proto       # 注册、登录、当前账号、退出
│   ├── lobby.proto      # 选区、建角
│   ├── envelope.proto   # 客户端与服务端信封、错误码
│   ├── world.proto      # 进图、移动、实体快照与增量
│   ├── match.proto      # 参赛、阶段切换、终局、历史列表
│   └── replay.proto     # 清单、关键帧、逐步增量、分块
└── mote/cluster/v1/
    ├── actor.proto      # 节点路由、投递请求、响应和流式推送
    └── events.proto     # 可靠事件 ID、业务键与载荷
```

根目录规划 `buf.yaml` 和 `buf.gen.yaml`。用 Buf 统一检查协议、生成 Go 与 TypeScript 代码。Go 输出到 `internal/gen/`，网页仅将 public 包生成到 `web/src/gen/`。CI 检查生成差异与向后兼容。删除字段时保留编号和名称，见 [Protobuf 字段兼容规则](https://protobuf.dev/programming-guides/proto3/)。

## 2. HTTPS 接口和实时消息

| 顺序 | 接口或消息 | 行为 |
| --- | --- | --- |
| 1 | `POST /api/v1/register`、`POST /api/v1/login` | 注册后登录，服务端创建会话并设置 Cookie |
| 2 | `GET /api/v1/me`、`GET /api/v1/realms` | 刷新时恢复身份，显示开放和维护中的区服 |
| 3 | `GET /api/v1/realms/{id}/characters` | 仅返回当前账号在该区的角色 |
| 4 | `POST /api/v1/realms/{id}/characters` | 校验区服状态与角色名，分配初始地图和坐标 |
| 5 | `WSS /ws/v1` → `EnterWorld` | 握手验证会话，首条消息带区服与角色 ID，再查归属和开放状态 |
| 6 | `WorldSnapshot` | 返回地图资源版本、自己和附近实体，客户端加载后开放输入 |
| 7 | `POST /api/v1/logout` | 撤销会话，关闭关联连接，触发离线存档 |

信封用 `oneof` 区分消息体。示意片段如下，引用类型在各业务文件中定义。

```proto
message ClientEnvelope {
  uint32 version = 1;
  uint32 seq = 2;
  oneof body {
    EnterWorld enter_world = 10;
    MoveInput move_input = 11;
    JoinMatch join_match = 12;
  }
}

message MoveInput {
  sint32 dx = 1;
  sint32 dy = 2;
}
```

- `seq` 在每条新连接从 1 递增。服务端从会话注入身份和连接代次，拒绝不合法的消息类型、阶段或方向值。`dx` 和 `dy` 各取 −1、0、1，斜向由服务端归一化。坐标按地图像素表示，原点在左上角。
- `ServerEnvelope` 携带版本、地图步号 `tick`、已处理输入序号 `ack` 和消息体。`WorldSnapshot` 包含地图资源版本、自己和可见实体。`WorldDelta` 包括新增、更新、移除列表。更新使用可判断字段是否存在的字段定义，允许显式归零。
- `JoinMatch` 请求参赛。`MatchStarted` 切换场景，随后以新地图快照初始化。`MatchFinished` 返回结果和比赛 ID。`SessionReplaced` 终止重连，`ErrorResponse` 提供错误码和可重试标志。所有业务 ID 用字符串表示。
- 两端用 `tests/fixtures/proto/` 的二进制样例双向解码，覆盖未知字段、空载荷、错误版本、零值和旧版回放。版本不支持时提示刷新或资源不兼容。

## 3. 回放读取

| HTTPS 路径 | 成功响应体 |
| --- | --- |
| `GET /api/v1/matches` | `ListMatchesResponse`，当前账号的比赛与回放状态 |
| `GET /api/v1/matches/{id}/replay` | `ReplayManifest`，含关键帧与分块映射 |
| `GET /api/v1/matches/{id}/replay/chunks/{no}` | `ReplayChunk` 或超大帧的分片信封 |

清单与分块接口均校验当前账号是参赛者且记录已发布。格式见[回放设计](server/replay.md)。
