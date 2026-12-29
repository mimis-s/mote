// Package management 为节点提供独立的运维 HTTP 入口和存活、就绪探针。
package management

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/mimis-s/mote/framework/app"
	"github.com/mimis-s/mote/framework/config"
	"github.com/mimis-s/mote/framework/di"
)

// Config 只在节点构建时读取。
type Config struct {
	Listen string `yaml:"listen"` // 默认仅监听本机 127.0.0.1:9091，端口 0 表示随机分配。
}

// Register 每个节点登记一次。其他插件通过 DI 获取同一个管理入口。
func Register(b *app.Builder, cfg Config) {
	b.Add(di.SingleProvide(factory{cfg}))
}

type factory struct {
	cfg Config // 代码指定的默认配置。
}

func (f factory) Constructor(ready app.Readiness, file di.Optional[*config.Config]) (*Server, error) {
	live, err := config.Section[Config]("management").WithDefaults(file.Value, func() Config {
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
	return NewServer(addr, ready)
}

// Server 按节点隔离路由和监听器，绝不回退到进程的 DefaultServeMux。
type Server struct {
	mux      *http.ServeMux // 只挂载当前节点显式注册的功能。
	http     *http.Server   // 所有管理端点共用一个 HTTP 服务。
	mu       sync.Mutex     // 保护监听地址和启动阶段的错误交接。
	addr     string         // 绑定后保存实际地址，便于使用随机端口。
	done     chan struct{}  // 监听协程退出后关闭，未启动时为 nil。
	fail     func(error)    // 节点完成组件启动后接收不可恢复的服务错误。
	serveErr error          // 在应用接管运行期错误之前发生的异常。
}

// NewServer 创建独立管理入口。仅兼容旧的独立 Metrics 入口时，传入 nil 跳过探针。
func NewServer(addr string, ready app.Readiness) (*Server, error) {
	if _, _, err := net.SplitHostPort(addr); err != nil {
		return nil, fmt.Errorf("management: listen: %w", err)
	}
	mux := http.NewServeMux()
	if ready != nil {
		mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
			writeStatus(w, http.StatusOK, "ok")
		})
		mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
			if !ready.IsReady() {
				writeStatus(w, http.StatusServiceUnavailable, "not_ready")
				return
			}
			writeStatus(w, http.StatusOK, "ready")
		})
	}
	return &Server{addr: addr, mux: mux, http: &http.Server{
		Addr: addr, Handler: mux,
		ReadHeaderTimeout: 3 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       30 * time.Second,
	}}, nil
}

func writeStatus(w http.ResponseWriter, code int, status string) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(code)
	_, _ = fmt.Fprintf(w, `{"status":%q}`+"\n", status)
}

// Handle 供插件在组件构造或启动阶段注册路由，冲突由应用构建或启动流程捕获。
func (s *Server) Handle(pattern string, handler http.Handler) {
	s.mux.Handle(pattern, handler)
}

// Addr 返回实际监听地址，启动之前返回配置地址。
func (s *Server) Addr() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.addr
}

func (s *Server) Init(context.Context) error { return nil }

// Start 在节点组件启动期间开放探针，此时应用尚未发布，readyz 返回 503。
func (s *Server) Start(ctx context.Context) error {
	var lc net.ListenConfig
	l, err := lc.Listen(ctx, "tcp", s.http.Addr)
	if err != nil {
		return fmt.Errorf("management: listen: %w", err)
	}
	s.mu.Lock()
	s.addr = l.Addr().String()
	s.done = make(chan struct{})
	s.mu.Unlock()
	go func() {
		defer close(s.done)
		err := s.http.Serve(l)
		if err == nil || errors.Is(err, http.ErrServerClosed) {
			return
		}
		s.mu.Lock()
		s.serveErr = fmt.Errorf("management: serve: %w", err)
		fail := s.fail
		s.mu.Unlock()
		if fail != nil {
			fail(s.serveErr)
		}
	}()
	return nil
}

// BeforePublish 将监听故障交给 Application。此前失败则直接回滚，避免发布无探针节点。
func (s *Server) BeforePublish(_ context.Context, fail func(error)) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.fail = fail
	return s.serveErr
}

// Stop 在节点排空后关闭管理端口，超时强制中断仍在执行的请求。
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
