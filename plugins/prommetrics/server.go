// Package prommetrics 为应用节点提供独立的 Prometheus 指标端点。
package prommetrics

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/mimis-s/mote/framework/actor"
	"github.com/mimis-s/mote/framework/app"
	"github.com/mimis-s/mote/framework/config"
	"github.com/mimis-s/mote/framework/di"
	"github.com/mimis-s/mote/framework/logger"
	"github.com/mimis-s/mote/framework/registry"
	"github.com/mimis-s/mote/framework/transport/mq"
	"github.com/mimis-s/mote/framework/transport/rpc"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Config 只在启动时读取，指标路径固定为 /metrics。
type Config struct {
	Listen string `yaml:"listen"` // 默认只监听 127.0.0.1:9091，端口 0 由系统分配。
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
	File     di.Optional[*config.Config]     // 节点配置。
	Meters   *instruments                    // 独立于采集服务创建，避免与 Actor 和 RPC 互相依赖。
	Logger   di.Optional[*logger.Logger]     // 节点日志输出。
	Registry di.Optional[*registry.Registry] // 注册中心快照。
	MQ       di.Optional[mq.Snapshot]        // 消息处理快照。
	RPC      di.Optional[*rpc.ClientCache]   // 当前节点的远程调用连接与熔断状态。
	Runtime  di.Optional[*actor.Runtime]     // 服务级运行额度。
}

func (f factory) Constructor(in inputs) (*Server, error) {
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
	if _, _, err := net.SplitHostPort(addr); err != nil {
		return nil, fmt.Errorf("metrics: listen: %w", err)
	}
	reg := prometheus.NewRegistry()
	reg.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
		in.Meters.actorTime, in.Meters.rpcTime, in.Meters.rpcResults)
	registerSnapshots(reg, in)
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{MaxRequestsInFlight: 4}))
	server := &http.Server{
		Addr:              addr,
		Handler:           mux,
		ReadHeaderTimeout: 3 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       30 * time.Second,
	}
	return &Server{registry: reg, http: server}, nil
}

// Server 的注册表仅属于本节点，允许业务通过 Registry 添加自己的指标。
type Server struct {
	registry *prometheus.Registry   // 不使用进程级默认注册表。
	http     *http.Server           // 只提供监控端点。
	address  atomic.Pointer[string] // 节点开放入口后才存在。
	done     chan struct{}          // 等待 Serve 退出。
}

func (s *Server) Registry() *prometheus.Registry { return s.registry }
func (s *Server) Addr() string {
	if addr := s.address.Load(); addr != nil {
		return *addr
	}
	return s.http.Addr
}
func (s *Server) Init(context.Context) error  { return nil }
func (s *Server) Start(context.Context) error { return nil }

// BeforePublish 等所有节点组件就绪后开放采集，绑定失败由应用执行启动回滚。
func (s *Server) BeforePublish(ctx context.Context, fail func(error)) error {
	var lc net.ListenConfig
	l, err := lc.Listen(ctx, "tcp", s.http.Addr)
	if err != nil {
		return fmt.Errorf("metrics: listen: %w", err)
	}
	addr := l.Addr().String()
	s.address.Store(&addr)
	s.done = make(chan struct{})
	go func() {
		defer close(s.done)
		if err := s.http.Serve(l); err != nil && !errors.Is(err, http.ErrServerClosed) {
			fail(fmt.Errorf("metrics: serve: %w", err))
		}
	}()
	return nil
}

func (s *Server) Stop(ctx context.Context) error {
	if s.done == nil {
		return nil
	}
	err := s.http.Shutdown(ctx)
	if err != nil {
		err = errors.Join(err, s.http.Close())
	}
	<-s.done
	return err
}
