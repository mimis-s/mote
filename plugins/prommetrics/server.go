// Package prommetrics 为应用节点提供 Prometheus 指标端点。
package prommetrics

import (
	"context"

	"github.com/mimis-s/mote/framework/actor"
	"github.com/mimis-s/mote/framework/app"
	"github.com/mimis-s/mote/framework/config"
	"github.com/mimis-s/mote/framework/di"
	"github.com/mimis-s/mote/framework/logger"
	"github.com/mimis-s/mote/framework/registry"
	"github.com/mimis-s/mote/framework/transport/mq"
	"github.com/mimis-s/mote/framework/transport/rpc"
	"github.com/mimis-s/mote/plugins/management"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Config 只在启动时读取，指标路径固定为 /metrics。
type Config struct {
	Listen string `yaml:"listen"` // 仅独立模式使用，默认只监听 127.0.0.1:9091，端口 0 由系统分配。
}

// Register 在节点登记一次，未调用时不创建注册表、监听器或耗时统计。
func Register(b *app.Builder, cfg Config) {
	b.Add(
		di.Single[*instruments](),
		di.Bind[actor.DispatchObserver, *instruments](),
		di.Bind[rpc.ResultObserver, *instruments](),
		di.SingleProvide(factory{cfg}),
	)
}

type factory struct {
	cfg Config // 启动参数，文件中的同名项优先。
}

type inputs struct {
	Management di.Optional[*management.Server] // 有管理入口时复用其路由和端口。
	File       di.Optional[*config.Config]     // 节点配置。
	Meters     *instruments                    // 独立于采集服务创建，避免与 Actor 和 RPC 互相依赖。
	Logger     di.Optional[*logger.Logger]     // 节点日志输出。
	Registry   di.Optional[*registry.Registry] // 注册中心快照。
	MQ         di.Optional[mq.Snapshot]        // 消息处理快照。
	RPC        di.Optional[*rpc.ClientCache]   // 当前节点的远程调用连接与熔断状态。
	Runtime    di.Optional[*actor.Runtime]     // 服务级运行额度。
}

func (f factory) Constructor(in inputs) (*Server, error) {
	endpoint := in.Management.Value
	standalone := endpoint == nil
	if standalone {
		live, err := config.Section[Config]("metrics").WithDefaults(in.File.Value, func() Config {
			cfg := f.cfg
			if cfg.Listen == "" {
				cfg.Listen = "127.0.0.1:9091"
			}
			return cfg
		})
		if err != nil {
			return nil, err
		}
		addr := live.Get().Listen
		live.Close()
		endpoint, err = management.NewServer(addr, nil)
		if err != nil {
			return nil, err
		}
	}
	reg := prometheus.NewRegistry()
	reg.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
		in.Meters.actorTime, in.Meters.rpcTime, in.Meters.rpcResults)
	registerSnapshots(reg, in)
	return &Server{registry: reg, endpoint: endpoint, standalone: standalone}, nil
}

// Server 的注册表仅属于本节点，允许业务通过 Registry 添加自己的指标。
type Server struct {
	registry   *prometheus.Registry // 不使用进程级默认注册表。
	endpoint   *management.Server   // 共用管理入口或独立的采集入口。
	standalone bool                 // 只有独立模式才由本插件管理监听器的启停。
}

func (s *Server) Registry() *prometheus.Registry { return s.registry }
func (s *Server) Addr() string                   { return s.endpoint.Addr() }
func (s *Server) Init(context.Context) error     { return nil }
func (s *Server) Start(context.Context) error    { return nil }

// BeforePublish 等所有组件启动成功后再挂载采集端点，避免读取尚未初始化的快照。
func (s *Server) BeforePublish(ctx context.Context, fail func(error)) error {
	s.endpoint.Handle("GET /metrics", promhttp.HandlerFor(s.registry, promhttp.HandlerOpts{MaxRequestsInFlight: 4}))
	if !s.standalone {
		return nil
	}
	if err := s.endpoint.Start(ctx); err != nil {
		return err
	}
	return s.endpoint.BeforePublish(ctx, fail)
}

func (s *Server) Stop(ctx context.Context) error {
	if !s.standalone {
		return nil
	}
	return s.endpoint.Stop(ctx)
}
