# Management · 节点管理端口

每个节点共用一个 HTTP 管理端口。单点和集群使用同一套注册方式，探针只读取本地状态，不访问 Redis、注册中心或 MQ。

## 注册

在 `Build()` 前按需登记。只需要探针时保留第一行即可。

```go
management.Register(builder, management.Config{})
prommetrics.Register(builder, prommetrics.Config{}) // 可选，增加 /metrics
pprof.Register(builder)                            // 可选，仅在可信环境启用诊断
```

包路径分别为 `github.com/mimis-s/mote/plugins/management`、`github.com/mimis-s/mote/plugins/prommetrics` 和 `github.com/mimis-s/mote/plugins/pprof`。DI 负责依赖排序。未注册的插件不会因 YAML 中存在对应配置而启用。

| GET 路径 | 启用条件 | 返回内容 |
| --- | --- | --- |
| `/healthz` | Management | HTTP 能响应时返回 200 和 `{"status":"ok"}` |
| `/readyz` | Management | 就绪时返回 200 和 `{"status":"ready"}`，否则返回 503 和 `{"status":"not_ready"}` |
| `/metrics` | [Prometheus](../prommetrics/README.md) | 组件全部启动后挂载节点指标 |
| `/debug/pprof/` | Management 和 PProf | Go 性能分析索引，支持 CPU、堆、协程和执行跟踪 |

管理端口在 Management 的 `Start` 阶段开始监听。所有组件启动成功、入口开放且服务目录发布成功后，`/readyz` 才返回 200。未配置目录时跳过发布。整节点停服先切换到 503，再撤下目录、排空请求、关闭端口。管理端口尚未监听或已关闭时，探针无法连接。

单独执行 `StopService` 不改变整节点就绪状态。注册中心报告节点身份丢失或节点入口异常退出时，Application 取消就绪并触发停服。代码中可注入 `app.Readiness` 查询当前状态，详见 [Application](../../framework/app/README.md)。

## 配置

默认地址是 `127.0.0.1:9091`。已加载的 YAML 优先于代码里的 `Config.Listen`，修改后重启生效。测试可用 `127.0.0.1:0`，启动后通过 `*management.Server` 的 `Addr()` 读取实际地址。

```yaml
management:
  listen: "0.0.0.0:9091"
```

同时注册 Prometheus 时只读取 `management.listen`，原有 `metrics.listen` 和 `prommetrics.Config.Listen` 都会忽略。单独使用 Prometheus 仍沿用原配置，只开放 `/metrics`。端口冲突会使启动失败并触发回滚。

## Kubernetes 探针

以下片段放在容器配置里，与上面的 Pod 监听地址配合使用。启动较慢时可用 `startupProbe` 等待就绪，时间预算按实际启动耗时调整。

```yaml
ports:
  - name: management
    containerPort: 9091
startupProbe:
  httpGet: {path: /readyz, port: management}
  periodSeconds: 2
  failureThreshold: 30
livenessProbe:
  httpGet: {path: /healthz, port: management}
  periodSeconds: 10
readinessProbe:
  httpGet: {path: /readyz, port: management}
  periodSeconds: 3
  failureThreshold: 1
```

**管理端口没有内置鉴权。** 跨 Pod 访问时应限制来源，避免暴露到公网。PProf 能读取进程参数和运行时信息，启用后所有能访问管理端口的客户端都能使用它。导入 PProf 插件会触发标准库 `net/http/pprof` 在 `http.DefaultServeMux` 上注册路由。管理端口使用独立的 `http.ServeMux`，业务 HTTP 服务也应显式指定自己的路由，避免通过默认路由暴露诊断接口。
