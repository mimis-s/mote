# Mote · Godot 客户端

使用 **Godot 4.8 标准版 + GDScript** 开发桌面客户端。导入 [project.godot](project.godot) 即可使用，项目没有额外的插件依赖。

![Godot 原生客户端主场景](../docs/client/preview.png)

## 本地运行

1. 在仓库根目录执行 `go run ./server`，或在 VS Code 中运行 **Mote 单点启动**。等日志显示三个服务已经发布。
2. 从 Godot 项目管理器导入 `client/project.godot`。打开项目，在 **Godot 编辑器** 中按 **F5**。
3. 点击 **游客登录**，选择关卡，再点 **发起挑战**。**回看本局** 会播放最近一次的回合记录，不会重复请求战斗。

默认网关是 `ws://127.0.0.1:8080/ws/v1`。连接其他环境时修改 [project.godot](project.godot) 的 `mote/gateway`，跨主机部署时可配置 `wss://` 地址。每次重新登录都会分配新身份，当前没有角色存档或历史回放。

## 查看日志

在 Godot 编辑器的「输出」面板查看调试日志。`[网络]` 显示登录、收发序号、消息字节数和往返耗时。`[战斗播放]` 与 `[本局回看]` 分别标识服务器返回后的首次播放和本地重播。用 `battle_id` 对照 [服务端调用链](../server/README.md#调试业务日志) 的 `request_id`。非调试构建不打印这些日志。

## 验证

先启动服务端，在仓库根目录运行以下命令。将 `godot` 替换为本机 Godot 可执行文件路径即可。

```sh
godot --headless --path client --script res://tests/game_test.gd
```

脚本会检查协议样例、登录、三关结算、回看、断线清理和重新登录。要临时指定测试服，可在命令末尾追加 `-- ws://127.0.0.1:8080/ws/v1`。

[客户端架构](../docs/client/architecture.md) · [目录与验收](../docs/client/layout.md) · [公共协议](../proto/mote/public/v1/game.proto) · [游戏服务端](../server/README.md)
