package gateway

import (
	"context"

	"github.com/mimis-s/mote/framework/actor"
	"github.com/mimis-s/mote/framework/app"
	"github.com/mimis-s/mote/framework/di"
	"github.com/mimis-s/mote/framework/router"
	"github.com/mimis-s/mote/server/internal/gen/actorpb"
	"github.com/mimis-s/mote/server/internal/gen/gamepb"
)

const SessionKind = "Session"
const version = 1

type Service struct{}

func (Service) Name() string { return "gateway" }

func (Service) Register(scope *di.Container) error {
	return scope.Add(di.ScopeProvide(actor.LimitSection("gateway_limits")), di.Scoped[*Server]())
}

func (Service) Declare() (app.Declaration, error) {
	return actor.Declare(router.Balanced, actor.Definition{
		Role: actor.Gateway, Strategy: actor.Keyed, Explicit: true, Capacity: 16,
		Members: []actor.Member{actor.Factory(SessionKind, newSession)},
	})
}

// Session 只在当前连接存活期间存在。所有操作在同一个网关邮箱中串行执行。
type Session struct {
	player actorpb.PlayerRef // 网关分配的游客身份，不能由客户端覆盖。
	online bool              // Player 确认登录后才允许发起挑战。
	seq    uint32            // 最后处理的客户端序号。
}

func newSession(_ context.Context, id int64, _ *struct{}) (*Session, error) {
	return &Session{player: actorpb.NewPlayerRef(id)}, nil
}

func failure(seq uint32, code string) *gamepb.ServerEnvelope {
	return &gamepb.ServerEnvelope{Version: version, Ack: seq, Body: &gamepb.ServerEnvelope_Error{
		Error: &gamepb.ErrorResponse{Code: code},
	}}
}

func (s *Session) handle(ctx actor.Context, msg *gamepb.ClientEnvelope) (*gamepb.ServerEnvelope, error) {
	if msg.Version != version {
		return failure(msg.Seq, "BAD_VERSION"), nil
	}
	if msg.Seq == 0 || msg.Seq != s.seq+1 {
		return failure(msg.Seq, "BAD_SEQUENCE"), nil
	}
	s.seq = msg.Seq
	out := &gamepb.ServerEnvelope{Version: version, Ack: msg.Seq}
	switch body := msg.Body.(type) {
	case *gamepb.ClientEnvelope_GuestLogin:
		if s.online {
			return failure(msg.Seq, "ALREADY_LOGGED_IN"), nil
		}
		profile, err := s.player.Login(ctx, body.GuestLogin)
		if err != nil {
			return nil, err
		}
		s.online = true
		out.Body = &gamepb.ServerEnvelope_Profile{Profile: profile}
	case *gamepb.ClientEnvelope_Challenge:
		if !s.online {
			return failure(msg.Seq, "LOGIN_REQUIRED"), nil
		}
		result, err := s.player.Challenge(ctx, body.Challenge)
		if err != nil {
			return nil, err
		}
		out.Body = &gamepb.ServerEnvelope_Result{Result: result}
	default:
		return failure(msg.Seq, "BAD_MESSAGE"), nil
	}
	return out, nil
}
