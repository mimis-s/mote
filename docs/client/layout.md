# 客户端文件规划与验收

[客户端架构](architecture.md) · [共享协议](../protocol.md)

网页工程预留在 [client/](../../client/README.md)，计划用 npm 独立管理依赖。公开协议和地图资源从仓库根目录引入。以下为目标结构。

```text
client/
├── package.json
├── package-lock.json
├── tsconfig.json
├── vite.config.ts                  # 开发时代理 /api 与 /ws
├── index.html
├── public/assets/                  # 版本化贴图、字体、音效
├── src/
│   ├── main.ts                     # 应用启动、恢复登录
│   ├── app/navigation.ts           # 页面切换与连接生命周期
│   ├── gen/                        # 公开 Protobuf 生成代码
│   ├── ui/
│   │   ├── login.ts                # 注册和登录
│   │   ├── lobby.ts                # 选区、建角和选角
│   │   ├── history.ts              # 比赛历史和回放入口
│   │   └── playbackControls.ts     # 播放、暂停、速度、进度条
│   ├── net/
│   │   ├── api.ts                  # HTTP Protobuf 与错误处理
│   │   ├── socket.ts               # WSS 连接、重连、顶号
│   │   └── codec.ts                # 二进制信封编解码
│   ├── state/
│   │   ├── session.ts              # 身份与所选角色
│   │   └── world.ts                # 可独立实例化的实体表与增量应用
│   ├── game/
│   │   ├── createGame.ts           # Phaser 挂载和销毁
│   │   ├── WorldScene.ts           # 普通地图和赛场
│   │   ├── ReplayScene.ts          # 只读回放场景
│   │   ├── renderer.ts             # 共用地图、精灵、相机与插值
│   │   └── input.ts                # 实战方向输入与失焦停步
│   └── replay/
│       ├── loader.ts               # 清单、分块、预取与取消
│       ├── clock.ts                # 播放时间、倍速和暂停
│       └── seek.ts                 # 关键帧定位、增量恢复和事件去重
└── tests/e2e/                      # 浏览器多会话和回放测试
```

## 实施顺序

| 阶段 | 交付与验收 |
| --- | --- |
| C0 协议 | 使用共享样例验证浏览器与 Go 互解，错误协议版本有明确提示 |
| C1 大厅 | 两个独立浏览器会话分别登录，刷新后恢复身份，区服角色列表隔离 |
| C2 地图 | 双方进入同图后可见，离开视野后消失。断网恢复后无重复实体，切场景无重复监听 |
| C3 比赛 | 双人参赛、返回原图、打开历史记录。验证回放暂停、倍速、连续拖动和终局与实战一致 |
| C4 联调 | 同一份网页产物分别连接单点和集群，验证网关重启后重连、回放权限和异常提示 |

单元测试跟随模块，例如 `world.test.ts`、`clock.test.ts` 和 `seek.test.ts`。播放器可使用预录分块独立测试，无需启动实时比赛。
