# 网页客户端

此目录预留给 Phaser 客户端，本阶段仅实现游戏服务端。

- [公共 Protobuf 协议](../proto/mote/public/v1/game.proto)
- [网关连接与消息顺序](../server/README.md)
- [客户端设计](../docs/client/architecture.md)

客户端仅使用公共协议。内部 Actor 调用协议和 Go 生成代码位于 `server/`。
