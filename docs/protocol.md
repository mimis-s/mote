# Go 与 Godot 共享协议

[服务端设计](server/architecture.md) · [客户端设计](client/architecture.md) · [比赛回放](server/replay.md)

从第一版开始使用 **Protobuf 二进制**。HTTP 业务请求和响应使用 `application/protobuf`，GET 参数放在路径或查询串。WebSocket 每条二进制消息承载一个信封。内部 RPC 和回放分块使用 Protobuf。MQ 事件统一由 Go 结构体定义并使用 JSON，参见 [MQ 接入](../framework/transport/mq/README.md)。内部协议不发布到 Godot 客户端。

## 1. 文件与生成

```text
proto/mote/public/v1/
├── req.proto           # ReqEnvelope、业务上行和 KCP 输入
├── resp.proto          # RespEnvelope、业务响应、推送和 KCP 快照
├── enum.proto          # 比赛模式、阶段和操作枚举
├── error.proto         # 共用错误响应 RespError
└── struct.proto        # Round、Fighter 等嵌套结构

server/proto/
├── req.proto           # 内部 RPC 请求
├── resp.proto          # 内部 RPC 响应
├── game.proto          # Player、Match 和 Battle 的 Actor 服务
└── relay.proto         # Gateway 间的转交服务
```

已实现 [actor.proto](../proto/mote/cluster/v1/actor.proto) 和 [push.proto](../proto/mote/cluster/v1/push.proto)。框架自用的 Go 协议生成到 `framework/transport/rpc/wire/`，见[生成命令](../framework/transport/rpc/README.md#观测与验证)。

[公开协议](../proto/mote/public/v1/)使用大驼峰消息名。上行以 `Req` 开头，响应和主动推送以 `Resp` 开头。枚举与嵌套数据结构按业务含义命名。[业务内部 RPC](../server/proto/game.proto) 只在服务端使用，Go 代码输出到 `server/internal/gen/`。Godot 通过 [GDScript 编解码](../client/net/game_codec.gd) 读写公共消息。[项目生成命令](../server/README.md#修改协议)

后续计划用 Buf 统一检查协议和生成代码。CI 检查生成差异与向后兼容。删除字段时保留编号和名称，见 [Protobuf 字段兼容规则](https://protobuf.dev/programming-guides/proto3/)。

### Actor 调用接口生成

已实现 [protoc-gen-mote](../cmd/protoc-gen-mote/main.go)。每种 Actor 用一个 Protobuf `service` 声明同步方法。在背包示例中，服务全名 `example.v1.BagActor` 就是 Kind，gRPC 方法路径为 `/example.v1.BagActor/ConsumeItem`。实例由 `int64` 角色 ID 指定。无需分配 `KindID`、`MethodID` 或维护方法映射表。

| 生成器 | 职责 |
| --- | --- |
| `protoc-gen-go` | 生成请求、响应和内部元数据的 Go 消息类型 |
| `protoc-gen-go-grpc` | 生成标准 gRPC Client、Server 接口和服务注册函数 |
| `protoc-gen-mote` | 仅处理显式选中的 Actor 服务文件，生成 `BagKind`、`BagRef`、`BagHandler`、`BagFactory` 和 gRPC Server 适配器 |

生成的 `bag.ConsumeItem(ctx, req)` 使用 [actor.Invoke](../framework/actor/README.md#请求分发)。该 Go 泛型函数从当前执行组取得 Runtime，按[执行组和目标归属](server/deployment.md#actor-同步调用)选择本地方法或标准 gRPC Client。远端仍调用具体的 `BagActor.ConsumeItem`，服务端经鉴权后使用 `actor.Receive`。协议无需通用 RPC 方法、二次封包或反射查找方法。

跨 Pod 时，框架将目标实例 ID、调用者、入口身份、RequestID、CallID、当前活跃调用栈及适用的会话、执行、分片和节点代次编码到一份 Protobuf 元数据 `mote-call-bin` 中。目标类型和方法由 RPC 路径确定，截止时间由 gRPC 传递。只传白名单字段，不透传 Godot 客户端提供的内部标头、任意上下文值或本地执行权。接收端认证来源并校验权限、调用栈和代次后，由目标执行组分配执行权。

#### 生成和验证

安装 `protoc`，确保 Go 可执行文件目录在 PATH 中。以下命令在仓库根目录运行，使用与项目匹配的 Go 插件版本，重建 [背包示例](../cmd/protoc-gen-mote/testdata/bag.proto)。

```sh
go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.33.0
go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@v1.3.0
go install ./cmd/protoc-gen-mote
protoc -I cmd/protoc-gen-mote/testdata --go_out=. --go_opt=module=github.com/mimis-s/mote --go-grpc_out=. --go-grpc_opt=module=github.com/mimis-s/mote --mote_out=. --mote_opt=module=github.com/mimis-s/mote cmd/protoc-gen-mote/testdata/bag.proto
go test ./cmd/protoc-gen-mote
```

- 三个插件在同一 Go 包生成 `*.pb.go`、`*_grpc.pb.go` 和 [`*_mote.pb.go`](../cmd/protoc-gen-mote/testdata/bagpb/bag_mote.pb.go)。业务协议调整 `-I`、输入文件和 `go_package`。也可以给三个插件统一指定 `paths=source_relative`，此时去掉 `module`。
- 只把 Actor 文件传给带 `--mote_out` 的命令。文件内所有服务都按 Actor 处理，只支持一元 RPC。导入的协议和纯消息文件不会额外生成 Actor 代码。推送、公共协议另行生成。MQ 事件无需生成代码。
- `BagActor` 和 `Bag` 都会生成 `BagRef`，两者不能在同一 Go 包共用这个名字。引用保留 `Ref`、`TypedRef`。原始服务全名和 gRPC 路径保持不变。
- 每个 RPC 只生成一个业务调用方法，调用方不传节点，也不接收路由结果。服务名和实例策略在 Go 中声明，[节点选路](../framework/actor/README.md#请求分发)可在 `actor.routes` 中按服务调用方向配置，协议无需自定义 Option。
- 在 `Declare` 中使用 `pb.BagFactory(newBag)`，节点只需配置一次 [actor.RegisterGRPC](../framework/actor/README.md#grpc-服务自动注册)。生成工厂关联业务构造函数和 gRPC 服务描述，未启用的服务只参与选路。

生成包由应用装配，`framework/` 不依赖 `server/internal/gen/`。重命名包、服务或方法会影响寻址或 RPC 路径，滚动升级期间须保留旧入口及其身份映射。消息字段仍遵守 Protobuf 编号兼容规则。

### 批量查询与网关推送

- **批量查询**　由负责查询的公共服务显式定义批量方法，例如一次读取多名成员的公开资料。一次调用共享调用者、权限和截止时间。请求条目带原始序号和业务 ID，响应逐项回传序号及结果或错误。跨节点拆批后按原始序号还原，允许重复 ID。查询服务读取获授权的公开数据，禁止反向同步调用 Player。
- **视野推送**　`push.proto` 单独定义双向 gRPC 流。每批携带流内批次序号，条目携带会话 ID、连接代次、地图实例及代次、Tick 和快照或增量。增量注明基准版本，快照分块携带快照版本、块号和总块数。网关校验绑定并按会话顺序分发，缺少基准时请求补快照。流内可累计确认已处理批次，确认只表示网关处理进度，不代表 Godot 客户端已收到，也不能作为 MQ 确认。

**推送边界**　发送端按[自适应策略](server/deployment.md#自适应批量推送)组织 `PushBatch`。入队时间、刷新标记和发送预算只在本地使用。累计确认使用本流已连续处理的最高批次序号，重复确认不重复计数。重连后重新编号，旧流的迟到确认不得释放新流额度。

**调用失败**　若服务端在进入业务方法前拒绝请求，可通过 gRPC 状态详情返回明确的未执行标记和原因。客户端仅信任已认证目标返回的框架标记。单凭 `Unavailable` 或 `DeadlineExceeded` 无法判定请求未执行，处理规则见[投递结果](server/deployment.md#出站拦截器与投递结果)。

## 2. HTTPS 接口和实时消息

下表是后续 HTTPS 接口与地图功能的规划。当前版本使用 `/ws/v1` 完成账号登录，首次登录自动创号，见[已实现的消息顺序](../server/README.md#客户端协议)。

| 顺序 | 接口或消息 | 行为 |
| --- | --- | --- |
| 1 | `POST /api/v1/login` | 首次登录自动创号，服务端签发会话凭据 |
| 2 | `GET /api/v1/me`、`GET /api/v1/realms` | 刷新时恢复身份，显示开放和维护中的区服 |
| 3 | `GET /api/v1/realms/{id}/characters` | 仅返回当前账号在该区的角色 |
| 4 | `POST /api/v1/realms/{id}/characters` | 校验区服状态与角色名，分配初始地图和坐标 |
| 5 | `WSS /ws/v1` → `EnterWorld` | 握手验证会话，首条消息带区服与角色 ID，再查归属和开放状态 |
| 6 | `WorldSnapshot` | 返回地图资源版本、自己和附近实体，客户端加载后开放输入 |
| 7 | `POST /api/v1/logout` | 撤销会话，关闭关联连接，触发离线存档 |

当前 WebSocket 信封用 `oneof` 区分消息体。下面节选 [req.proto](../proto/mote/public/v1/req.proto) 中的登录和匹配字段，对应的下行信封见 [resp.proto](../proto/mote/public/v1/resp.proto)。

```proto
message ReqEnvelope {
  uint32 version = 1;
  uint32 seq = 2;
  reserved 20;
  oneof body {
    ReqLogin login = 22;
    ReqMatch match = 25;
    ReqGetMatch get_match = 26;
  }
}
```

- `seq` 在每条新连接从 1 递增，通知回执使用 0。`RespEnvelope.ack` 对应请求序号，主动推送使用 0。`RespError.code` 传递错误码字符串。
- `ReqMatch` 入队，`RespMatchReady` 通知匹配成功。首次入场和重登均使用 `ReqGetMatch` 查询，`RespGetMatch` 返回战斗服地址与一次性凭证。业务编号使用十进制字符串。
- `ReqBattleInput` 和 `RespBattleSnapshot` 通过 KCP 直连 Battle，使用 4 字节大端长度前缀。详见[生存匹配与 KCP 同步](../server/README.md#生存匹配与-kcp-同步)。
- 后续地图增量计划支持新增、更新和移除列表。更新使用可判断字段是否存在的字段定义，允许显式归零。
- 两端用 `tests/fixtures/proto/` 的二进制样例双向解码，覆盖未知字段、空载荷、错误版本、零值和旧版回放。版本不支持时提示刷新或资源不兼容。

## 3. 回放读取

| HTTPS 路径 | 成功响应体 |
| --- | --- |
| `GET /api/v1/matches` | `ListMatchesResponse`，当前账号的比赛与回放状态 |
| `GET /api/v1/matches/{id}/replay` | `ReplayManifest`，含关键帧与分块映射 |
| `GET /api/v1/matches/{id}/replay/chunks/{no}` | `ReplayChunk` 或超大帧的分片信封 |

清单与分块接口均校验当前账号是参赛者且记录已发布。格式见[回放设计](server/replay.md)。
