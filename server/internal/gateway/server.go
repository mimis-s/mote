// Package gateway 管理 WebSocket 连接和以玩家编号寻址的业务邮箱。
package gateway

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"strconv"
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
	rt       *actor.Runtime     // 按连接或玩家编号进入业务邮箱。
	owners   *online            // 负责会话归属与顶号。
	ready    app.Readiness      // 节点发布前禁止升级连接。
	log      *slog.Logger       // 带服务名的节点日志。
	http     *http.Server       // 网关独立监听，与内部 RPC 隔离。
	ctx      context.Context    // 服务退出时中断空闲连接和正在等待的请求。
	cancel   context.CancelFunc // 取消本服务的连接上下文。
	mu       sync.Mutex         // 串行化准入和停服，防止等待期间注册新连接。
	handlers sync.WaitGroup     // 包含已升级、脱离 HTTP 管理的连接。
	done     chan struct{}      // 所有连接完成清理后关闭。
}

func (s *Server) Constructor(rt *actor.Runtime, ready app.Readiness, log *logger.Logger, file *config.Config, owners *online) error {
	s.owners = owners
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

const readTimeout = 2 * time.Minute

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
		s.log.Error("分配会话编号失败", "error", err)
		return
	}
	ref := actor.Ref{Kind: SessionKind, ID: int64(id)}
	base := s.log.With("session_id", ref.ID)
	log := base
	var seq uint32
	var user *binding
	log.Info("客户端已连接")
	defer func() {
		if user != nil {
			// 停服时邮箱可能已封闭。集群通过同一玩家锁和完整令牌清理，不依赖再次进入邮箱。
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if err := s.owners.exclusive(ctx, user.id, func() error { return s.owners.disconnect(ctx, user) }); err != nil {
				s.owners.forget(user)
				log.Warn("释放会话归属失败", "error", err)
			}
			log.Info("玩家登出")
		}
		log.Info("客户端已断开")
	}()
	packets := make(chan packet)
	stopReader := make(chan struct{})
	go readPackets(conn, packets, stopReader, base)
	defer func() {
		close(stopReader)
		_ = conn.Close()
		for range packets {
		}
	}()
	idle := time.NewTimer(readTimeout)
	defer idle.Stop()
	var notices noticeStream
	defer notices.clear()
	for {
		frame, ok := s.nextPacket(conn, packets, idle, user, &notices, log)
		if !ok {
			return
		}
		kind, data := frame.kind, frame.data
		// 统计 WebSocket 消息体的实际长度，包含信封，排除帧头和传输层开销。
		start := time.Now()
		if kind != websocket.BinaryMessage {
			log.Warn("拒绝非二进制上行消息", "bytes", len(data))
			_ = conn.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseUnsupportedData, "protobuf only"), time.Now().Add(time.Second))
			return
		}
		in := new(gamepb.ReqEnvelope)
		if err := proto.Unmarshal(data, in); err != nil {
			log.Warn("上行协议解码失败", "bytes", len(data), "error", err)
			_ = conn.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseInvalidFramePayloadData, "invalid protobuf"), time.Now().Add(time.Second))
			return
		}
		if ack := in.GetNoticeAck(); ack != nil {
			// 回执不参与业务序号，也不能确认其他连接或尚未下发的通知。
			if in.Version != version || in.Seq != 0 || user == nil || notices.pending == 0 || ack.EventId != strconv.FormatInt(notices.pending, 10) {
				log.Debug("忽略无效通知回执", "bytes", len(data))
				continue
			}
			log.Debug("收到上行", "protocol", "ReqNoticeAck", "event_id", notices.pending, "bytes", len(data))
			if !notices.advance(s, user, log) {
				return
			}
			continue
		}
		// 在入口分配整条调用链的编号，让进入邮箱之前的日志也能关联到 Player 和 Battle。
		requestID, err := uid.New()
		var out *gamepb.RespEnvelope
		if err != nil {
			log.Warn("上行请求发号失败", "seq", in.Seq, "bytes", len(data), "error", err)
			out = failure(in.Seq, "UNAVAILABLE")
		} else if in.Version != version {
			out = failure(in.Seq, "BAD_VERSION")
		} else if in.Seq == 0 || in.Seq != seq+1 {
			out = failure(in.Seq, "BAD_SEQUENCE")
		} else {
			seq = in.Seq
			if log.Enabled(s.ctx, slog.LevelDebug) {
				log.Debug("收到上行", "seq", in.Seq, "request_id", int64(requestID), "protocol", bodyName(in), "bytes", len(data))
			}
			req := actor.Request{Self: ref, Origin: ref, RequestID: int64(requestID)}
			if user != nil {
				req.Self.ID = user.id
				req.Origin = req.Self
			}
			out = s.dispatch(req, in, user)
			if user != nil && user.replaced.Load() {
				continue
			}
			if profile := out.GetProfile(); profile != nil {
				playerID, err := strconv.ParseInt(profile.PlayerId, 10, 64)
				if err != nil || playerID <= 0 {
					return
				}
				next := &binding{id: playerID, account: profile.Account, conn: conn, wake: make(chan struct{}, 1), ready: make(chan string, 1)}
				ctx, cancel := context.WithTimeout(s.ctx, 5*time.Second)
				err = s.bind(ctx, next, ref.ID, req.RequestID, in.GetLogin().SessionEpoch)
				cancel()
				switch {
				case errors.Is(err, errSessionReplaced):
					out = failure(in.Seq, "SESSION_REPLACED")
				case errors.Is(err, errSessionExpired):
					out = failure(in.Seq, "SESSION_EXPIRED")
				case err != nil:
					s.owners.forget(next)
					log.Warn("登录绑定失败", "error", err)
					out = failure(in.Seq, "UNAVAILABLE")
				default:
					user = next
					user.notify() // 主循环先写完登录响应，再处理补发。
					out.SessionEpoch = user.epoch
					log = base.With("player_id", user.id)
					log.Info("玩家登录", "request_id", req.RequestID)
				}
			} else if out.GetLoggedOut() != nil {
				log.Info("玩家登出")
				notices.clear()
				user = nil
			}
		}
		data, err = proto.Marshal(out)
		if err != nil {
			log.Error("下行协议编码失败", "ack", out.Ack, "request_id", int64(requestID), "error", err)
			return
		}
		_ = conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
		if err := conn.WriteMessage(websocket.BinaryMessage, data); err != nil {
			if user != nil && user.replaced.Load() {
				continue
			}
			log.Warn("下行发送失败", "ack", out.Ack, "request_id", int64(requestID), "bytes", len(data), "error", err)
			return
		}
		if failure := out.GetError(); failure != nil {
			log.Warn("下行错误响应", "ack", out.Ack, "request_id", int64(requestID), "protocol", "RespError",
				"bytes", len(data), "code", failure.Code, "elapsed", time.Since(start))
		} else if log.Enabled(s.ctx, slog.LevelDebug) {
			log.Debug("发送下行", "ack", out.Ack, "request_id", int64(requestID), "protocol", bodyName(out),
				"bytes", len(data), "elapsed", time.Since(start))
		}
		if user == nil {
			log = base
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

// 请求、通知读取和回执都必须通过同一玩家邮箱与当前归属校验。
func (s *Server) runSession(req actor.Request, b *binding, handle func(*Session, actor.Context) error) error {
	ctx, cancel := context.WithTimeout(s.ctx, 5*time.Second)
	defer cancel()
	return s.rt.Run(ctx, req, func(instance any, c actor.Context) error {
		session := instance.(*Session)
		if b == nil {
			return handle(session, c)
		}
		return s.owners.exclusive(c, b.id, func() error {
			ok, err := s.owners.current(c, b)
			if err != nil {
				return err
			}
			if !ok {
				b.kick()
				return actor.ErrForbidden
			}
			return handle(session, c)
		})
	})
}

func (s *Server) dispatch(req actor.Request, in *gamepb.ReqEnvelope, b *binding) *gamepb.RespEnvelope {
	var out *gamepb.RespEnvelope
	err := s.runSession(req, b, func(session *Session, c actor.Context) error {
		var err error
		out, err = session.handle(c, in, b)
		if err == nil && out.GetLoggedOut() != nil {
			return s.owners.logout(c, b)
		}
		return err
	})
	if err == nil {
		return out
	}
	if errors.Is(err, actor.ErrInvalidRequest) {
		return failure(in.Seq, "INVALID_ARGUMENT")
	}
	if login := in.GetLogin(); login != nil && login.SessionEpoch != nil && errors.Is(err, actor.ErrNotFound) {
		return failure(in.Seq, "SESSION_EXPIRED")
	}
	s.log.Warn("请求处理失败", "session_id", req.Self.ID, "seq", in.Seq, "request_id", req.RequestID, "error", err)
	return failure(in.Seq, "UNAVAILABLE")
}

func (s *Server) bind(ctx context.Context, b *binding, connection, requestID int64, expected *string) error {
	ref := actor.Ref{Kind: SessionKind, ID: b.id}
	return s.rt.Run(ctx, actor.Request{Self: ref, Origin: ref}, func(_ any, c actor.Context) error {
		return s.owners.exclusive(c, b.id, func() error {
			return s.owners.login(c, b, connection, requestID, expected)
		})
	})
}
