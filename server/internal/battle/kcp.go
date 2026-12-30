package battle

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/mimis-s/mote/framework/actor"
	"github.com/mimis-s/mote/framework/config"
	"github.com/mimis-s/mote/framework/logger"
	"github.com/mimis-s/mote/framework/registry"
	"github.com/mimis-s/mote/server/internal/contest"
	"github.com/mimis-s/mote/server/internal/gen/gamepb"
	kcp "github.com/xtaci/kcp-go/v5"
	"google.golang.org/protobuf/proto"
)

const roomKind = "mote.game.v1.Room"

type Config struct {
	KCPListen   string `yaml:"kcp_listen"`   // 本机 UDP 监听地址。
	KCPEndpoint string `yaml:"kcp_endpoint"` // 客户端可达的本实例地址。
}

// Server 只在战斗服运行。凭证兑换、入口保活和连接回收均在房间模拟之外。
type Server struct {
	cfg       Config             // 启动时读取的监听配置。
	log       *slog.Logger       // 战斗服日志。
	rt        *actor.Runtime     // 本机房间入口。
	reg       *registry.Registry // 当前节点身份。
	store     *contest.Store     // 比赛元数据和入场校验。
	instance  string             // 仅允许进入分配给本实例的比赛。
	endpoint  string             // 对外公布的 KCP 地址。
	ctx       context.Context    // 监听和连接共用的退出信号。
	cancel    context.CancelFunc // 关闭监听和所有连接。
	handlers  sync.WaitGroup     // 等待连接退出。
	active    sync.Map           // 玩家编号到当前已验证连接。
	admission [64]sync.Mutex     // 按玩家分散换线锁，战斗帧不取锁。
}

func (s *Server) Constructor(rt *actor.Runtime, file *config.Config, reg *registry.Registry, store *contest.Store, log *logger.Logger) error {
	cfg, err := config.Section[Config]("battle").WithDefaults(file, func() Config { return Config{KCPListen: "127.0.0.1:0"} })
	if err != nil {
		return err
	}
	s.cfg = *cfg.Get()
	s.rt, s.reg, s.store, s.log = rt, reg, store, log.With("service", "battle")
	return cfg.Close()
}

func (s *Server) Init(context.Context) error {
	s.ctx, s.cancel = context.WithCancel(context.Background())
	return nil
}
func (s *Server) Seal() { s.cancel() }

func (s *Server) Stop(ctx context.Context) error {
	s.Seal()
	s.handlers.Wait()
	if s.instance != "" {
		if err := s.store.Withdraw(ctx, s.instance); err != nil {
			s.log.Warn("撤销战斗地址失败，等待租约过期", "error", err)
		}
	}
	return nil
}

func (s *Server) Start(ctx context.Context) error {
	if !s.store.Enabled() {
		return nil
	}
	self, err := s.reg.Self()
	if err != nil {
		return err
	}
	s.instance, s.endpoint = self.InstanceID, s.cfg.KCPEndpoint
	listener, err := kcp.ListenWithOptions(s.cfg.KCPListen, nil, 0, 0)
	if err != nil {
		return err
	}
	if s.endpoint == "" {
		if listener.Addr().(*net.UDPAddr).IP.IsUnspecified() {
			_ = listener.Close()
			return errors.New("battle: 监听所有网卡时必须指定 kcp_endpoint")
		}
		s.endpoint = listener.Addr().String()
	}
	if host, port, err := net.SplitHostPort(s.endpoint); err != nil || host == "" || port == "" || port == "0" {
		_ = listener.Close()
		return errors.New("battle: 无效的 kcp_endpoint")
	}
	sub, err := s.store.Subscribe(ctx, "leave")
	if err != nil {
		_ = listener.Close()
		return err
	}
	if err = s.store.Advertise(ctx, s.instance, s.endpoint); err != nil {
		_ = listener.Close()
		_ = sub.Close()
		return err
	}
	s.log.Info("战斗服开始监听", "kcp", s.endpoint)
	s.handlers.Add(2)
	go func() {
		defer s.handlers.Done()
		defer sub.Close()
		ticker := time.NewTicker(4 * time.Second)
		defer ticker.Stop()
		events := sub.Channel()
		for {
			select {
			case <-s.ctx.Done():
				return
			case <-ticker.C:
				if _, err := s.reg.Self(); err == nil {
					if err := s.store.Advertise(s.ctx, s.instance, s.endpoint); err != nil {
						s.log.Warn("更新战斗地址失败", "error", err)
					}
				}
			case msg, ok := <-events:
				if !ok {
					return
				}
				var d contest.Departure
				if json.Unmarshal([]byte(msg.Payload), &d) != nil || d.Instance != s.instance {
					continue
				}
				if v, ok := s.active.Load(d.Player); ok && v.(*contest.Access).Meta.ID == d.Room {
					s.active.CompareAndDelete(d.Player, v)
				}
				_ = s.run(d.Room, d.Player, func(r *room) error { r.leave(d.Player); return nil })
			}
		}
	}()

	go func() {
		defer s.handlers.Done()
		stop := context.AfterFunc(s.ctx, func() { _ = listener.Close() })
		defer stop()
		defer listener.Close()
		// 限制并发握手。未取得凭证的连接不能进入房间邮箱。
		slots := make(chan struct{}, 256)
		for {
			conn, err := listener.AcceptKCP()
			if err != nil {
				if s.ctx.Err() == nil {
					s.log.Error("战斗监听异常退出", "error", err)
				}
				return
			}
			select {
			case slots <- struct{}{}:
				s.handlers.Add(1)
				go func() {
					defer s.handlers.Done()
					defer conn.Close()
					stop := context.AfterFunc(s.ctx, func() { _ = conn.Close() })
					defer stop()
					conn.SetNoDelay(1, 10, 2, 1)
					conn.SetWindowSize(64, 64)
					link := s.authenticate(conn)
					<-slots
					if link != nil {
						s.stream(conn, link)
					}
				}()
			default:
				_ = conn.Close()
			}
		}
	}()
	return nil
}

// KCP 读写可能拆帧。先限制长度，再读取完整的 Protobuf。
func readInput(c net.Conn, timeout time.Duration) (*gamepb.ReqBattleInput, error) {
	_ = c.SetReadDeadline(time.Now().Add(timeout))
	var buf [128]byte
	if _, err := io.ReadFull(c, buf[:4]); err != nil {
		return nil, err
	}
	size := binary.BigEndian.Uint32(buf[:4])
	if size > uint32(len(buf)) {
		return nil, actor.ErrInvalidRequest
	}
	if _, err := io.ReadFull(c, buf[:size]); err != nil {
		return nil, err
	}
	in := new(gamepb.ReqBattleInput)
	return in, proto.Unmarshal(buf[:size], in)
}

func (s *Server) run(mid, id int64, fn func(*room) error) error {
	req := actor.Request{Self: actor.Ref{Kind: roomKind, ID: mid}, Origin: actor.Ref{Kind: "mote.game.v1.Participant", ID: id}}
	return s.rt.Run(s.ctx, req, func(a any, _ actor.Context) error { return fn(a.(*room)) })
}

func (s *Server) authenticate(c net.Conn) *contest.Access {
	in, err := readInput(c, 3*time.Second)
	if err != nil || len(in.Ticket) != 32 || in.Seq != 0 || in.MoveX != 0 || in.MoveY != 0 {
		return nil
	}
	a, err := s.store.Redeem(s.ctx, s.instance, in.Ticket)
	if err != nil {
		return nil
	}
	// 只串行化同一玩家的换线确认。Redis 延迟不会阻塞整场比赛的邮箱。
	lock := &s.admission[a.Player%int64(len(s.admission))]
	lock.Lock()
	defer lock.Unlock()
	if !s.store.Refresh(s.ctx, a) {
		return nil
	}
	err = s.run(a.Meta.ID, a.Player, func(r *room) error {
		if err := r.enter(time.Now(), a.Meta, a.Player); err != nil {
			return err
		}
		s.active.Store(a.Player, a)
		return nil
	})
	if err != nil {
		return nil
	}
	s.log.Info("战斗连接已验证", "player_id", a.Player, "match_id", a.Meta.ID)
	return a
}

// 只保留最新方向。客户端发送频率不决定模拟步数，旧输入不能覆盖新输入。
func readMoves(c net.Conn, latest *atomic.Pointer[gamepb.ReqBattleInput]) {
	var seq uint32
	for {
		in, err := readInput(c, 6*time.Second)
		if err != nil || len(in.Ticket) > 0 || in.MoveX < -100 || in.MoveX > 100 || in.MoveY < -100 || in.MoveY > 100 {
			return
		}
		if in.Seq > seq {
			seq = in.Seq
			latest.Store(in)
		}
	}
}

func (s *Server) stream(c net.Conn, a *contest.Access) {
	defer s.active.CompareAndDelete(a.Player, a)
	var latest atomic.Pointer[gamepb.ReqBattleInput]
	done := make(chan struct{})
	go func() { defer close(done); readMoves(c, &latest) }()
	defer func() { _ = c.Close(); <-done }()
	var ack uint32
	timer := time.NewTimer(0)
	defer timer.Stop()
	renew := time.NewTicker(time.Second)
	defer renew.Stop()
	buf := make([]byte, 4, 4096)
	for {
		select {
		case <-s.ctx.Done():
			return
		case <-done:
			return
		case <-renew.C:
			if !s.store.Refresh(s.ctx, a) {
				return
			}
			continue
		case <-timer.C:
		}
		in := latest.Swap(nil)
		if in == nil {
			in = &gamepb.ReqBattleInput{}
		}
		var snap *gamepb.RespBattleSnapshot
		err := s.run(a.Meta.ID, a.Player, func(r *room) error {
			if v, _ := s.active.Load(a.Player); v != a {
				return actor.ErrForbidden
			}
			var err error
			snap, err = r.sync(time.Now(), a.Player, in)
			return err
		})
		if err != nil {
			return
		}
		ack = max(ack, in.Seq)
		snap.InputAck = ack
		buf, err = proto.MarshalOptions{}.MarshalAppend(buf[:4], snap)
		if err != nil {
			return
		}
		binary.BigEndian.PutUint32(buf[:4], uint32(len(buf)-4))
		_ = c.SetWriteDeadline(time.Now().Add(time.Second))
		if _, err := c.Write(buf); err != nil {
			return
		}

		if snap.Status.Phase == gamepb.MatchPhase_FINISHED {
			_, _ = s.store.Leave(s.ctx, a.Player, a.Meta.ID)
			return
		}
		timer.Reset(100 * time.Millisecond)
	}
}
