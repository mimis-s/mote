// Package gateway 管理 WebSocket 连接和每条连接对应的 Session。
package gateway

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"github.com/mimis-s/mote/framework/actor"
	"github.com/mimis-s/mote/framework/app"
	"github.com/mimis-s/mote/framework/config"
	"github.com/mimis-s/mote/framework/logger"
	"github.com/mimis-s/mote/framework/uid"
	"github.com/mimis-s/mote/server/internal/gen/gamepb"
	"google.golang.org/protobuf/proto"
)

type Config struct {
	Listen string `yaml:"listen"` // 网关启动时绑定的 WebSocket 地址。
}

type Server struct {
	rt       *actor.Runtime     // 负责创建、调用和销毁 Session。
	ready    app.Readiness      // 节点发布前禁止升级连接。
	log      *slog.Logger       // 带服务名的节点日志。
	http     *http.Server       // 网关独立监听，与内部 RPC 隔离。
	ctx      context.Context    // 服务退出时中断空闲连接和正在等待的请求。
	cancel   context.CancelFunc // 取消本服务的连接上下文。
	mu       sync.Mutex         // 串行化准入和停服，防止等待期间注册新连接。
	handlers sync.WaitGroup     // 包含已升级、脱离 HTTP 管理的连接。
	done     chan struct{}      // 所有连接完成清理后关闭。
}

func (s *Server) Constructor(rt *actor.Runtime, ready app.Readiness, log *logger.Logger, file *config.Config) error {
	cfg, err := config.Read[Config](file, "gateway")
	if err != nil {
		return err
	}
	if cfg.Listen == "" {
		return errors.New("gateway: 缺少 listen 地址")
	}
	s.rt, s.ready, s.log = rt, ready, log.With("service", "gateway")
	mux := http.NewServeMux()
	mux.HandleFunc("GET /ws/v1", s.connect)
	s.http = &http.Server{Addr: cfg.Listen, Handler: mux, ReadHeaderTimeout: 5 * time.Second, IdleTimeout: time.Minute}
	return nil
}

func (s *Server) Init(context.Context) error {
	s.ctx, s.cancel = context.WithCancel(context.Background())
	s.done = make(chan struct{})
	return nil
}

func (s *Server) Start(ctx context.Context) error {
	ln, err := new(net.ListenConfig).Listen(ctx, "tcp", s.http.Addr)
	if err != nil {
		return err
	}
	s.log.Info("网关开始监听", "addr", ln.Addr(), "path", "/ws/v1")
	s.handlers.Add(1)
	go func() {
		defer s.handlers.Done()
		if err := s.http.Serve(ln); !errors.Is(err, http.ErrServerClosed) {
			s.log.Error("网关监听异常退出", "error", err)
		}
	}()
	return nil
}

func (s *Server) Seal() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ctx.Err() != nil {
		return
	}
	s.cancel()
	go func() {
		s.handlers.Wait()
		close(s.done)
	}()
}

func (s *Server) Quiesce(ctx context.Context) error {
	s.Seal()
	if err := s.http.Shutdown(ctx); err != nil {
		return err
	}
	select {
	case <-s.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *Server) Stop(context.Context) error { return s.http.Close() }

var upgrade = websocket.Upgrader{HandshakeTimeout: 5 * time.Second}

func (s *Server) connect(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	if s.ctx.Err() != nil || !s.ready.IsReady() {
		s.mu.Unlock()
		http.Error(w, "not ready", http.StatusServiceUnavailable)
		return
	}
	s.handlers.Add(1)
	s.mu.Unlock()
	defer s.handlers.Done()
	conn, err := upgrade.Upgrade(w, r, nil)
	if err != nil {
		s.log.Debug("WebSocket 握手失败", "error", err)
		return
	}
	defer conn.Close()
	// http.Server.Shutdown 不管理已升级的连接，停服时主动唤醒阻塞的读取。
	stop := context.AfterFunc(s.ctx, func() { _ = conn.Close() })
	defer stop()
	id, err := uid.New()
	if err != nil {
		s.log.Error("分配游客编号失败", "error", err)
		return
	}
	ref := actor.Ref{Kind: SessionKind, ID: int64(id)}
	log := s.log.With("player_id", ref.ID)
	if err := s.rt.Create(s.ctx, ref); err != nil {
		log.Warn("创建会话失败", "error", err)
		return
	}
	log.Info("客户端已连接")
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if err := s.rt.Destroy(ctx, ref); err != nil && !errors.Is(err, actor.ErrClosed) {
			log.Warn("会话释放失败", "error", err)
		}
		log.Info("客户端已断开")
	}()
	conn.SetReadLimit(4096)
	for {
		_ = conn.SetReadDeadline(time.Now().Add(2 * time.Minute))
		kind, data, err := conn.ReadMessage()
		if err != nil {
			log.Debug("WebSocket 读取结束", "error", err)
			return
		}
		// 统计 WebSocket 消息体的实际长度，包含信封，排除帧头和传输层开销。
		start := time.Now()
		if kind != websocket.BinaryMessage {
			log.Warn("拒绝非二进制上行消息", "bytes", len(data))
			_ = conn.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseUnsupportedData, "protobuf only"), time.Now().Add(time.Second))
			return
		}
		in := new(gamepb.ClientEnvelope)
		if err := proto.Unmarshal(data, in); err != nil {
			log.Warn("上行协议解码失败", "bytes", len(data), "error", err)
			_ = conn.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseInvalidFramePayloadData, "invalid protobuf"), time.Now().Add(time.Second))
			return
		}
		// 在入口分配整条调用链的编号，让进入邮箱之前的日志也能关联到 Player 和 Battle。
		requestID, err := uid.New()
		var out *gamepb.ServerEnvelope
		if err != nil {
			log.Warn("上行请求发号失败", "seq", in.Seq, "bytes", len(data), "error", err)
			out = failure(in.Seq, "UNAVAILABLE")
		} else {
			if log.Enabled(s.ctx, slog.LevelDebug) {
				log.Debug("收到上行", "seq", in.Seq, "request_id", int64(requestID), "protocol", bodyName(in), "bytes", len(data))
			}
			out = s.dispatch(actor.Request{Self: ref, Origin: ref, RequestID: int64(requestID)}, in)
		}
		data, err = proto.Marshal(out)
		if err != nil {
			log.Error("下行协议编码失败", "ack", out.Ack, "request_id", int64(requestID), "error", err)
			return
		}
		_ = conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
		if err := conn.WriteMessage(websocket.BinaryMessage, data); err != nil {
			log.Warn("下行发送失败", "ack", out.Ack, "request_id", int64(requestID), "bytes", len(data), "error", err)
			return
		}
		if failure := out.GetError(); failure != nil {
			log.Warn("下行错误响应", "ack", out.Ack, "request_id", int64(requestID), "protocol", "ErrorResponse",
				"bytes", len(data), "code", failure.Code, "elapsed", time.Since(start))
		} else if log.Enabled(s.ctx, slog.LevelDebug) {
			log.Debug("发送下行", "ack", out.Ack, "request_id", int64(requestID), "protocol", bodyName(out),
				"bytes", len(data), "elapsed", time.Since(start))
		}
	}
}

// 从两个信封的 body 字段读取实际消息名，新协议无需再维护名称映射。
func bodyName(envelope proto.Message) string {
	m := envelope.ProtoReflect()
	if field := m.WhichOneof(m.Descriptor().Oneofs().ByName("body")); field != nil {
		return string(field.Message().Name())
	}
	return "unknown"
}

func (s *Server) dispatch(req actor.Request, in *gamepb.ClientEnvelope) *gamepb.ServerEnvelope {
	ctx, cancel := context.WithTimeout(s.ctx, 5*time.Second)
	defer cancel()
	var out *gamepb.ServerEnvelope
	err := s.rt.Run(ctx, req, func(instance any, c actor.Context) error {
		var err error
		out, err = instance.(*Session).handle(c, in)
		return err
	})
	if err == nil {
		return out
	}
	if errors.Is(err, actor.ErrInvalidRequest) {
		return failure(in.Seq, "INVALID_ARGUMENT")
	}
	s.log.Warn("请求处理失败", "player_id", req.Self.ID, "seq", in.Seq, "request_id", req.RequestID, "error", err)
	return failure(in.Seq, "UNAVAILABLE")
}
