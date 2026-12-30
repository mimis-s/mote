package gateway

import (
	"context"
	"time"

	"github.com/mimis-s/mote/framework/actor"
	"github.com/mimis-s/mote/framework/app"
	"github.com/mimis-s/mote/framework/di"
	"github.com/mimis-s/mote/framework/router"
	"github.com/mimis-s/mote/server/internal/gen/actorpb"
	"github.com/mimis-s/mote/server/internal/gen/gamepb"
)

const SessionKind = "mote.game.v1.Session"
const version = 1

type Service struct{}

func (Service) Name() string { return "gateway" }

func (Service) Register(scope *di.Container) error {
	return scope.Add(di.ScopeProvide(actor.LimitSection("gateway_limits")), di.Scoped[*online](), di.Scoped[*Server]())
}

func (Service) Declare() (app.Declaration, error) {
	return actor.Declare(router.Balanced, actor.Definition{
		Role: actor.Gateway, Strategy: actor.Keyed, IdleTimeout: time.Minute, Capacity: 16,
		Members: []actor.Member{actor.GRPCFactory(newSession, &actorpb.Session_ServiceDesc, newRelay)},
	})
}

// Session 是玩家业务邮箱，连接序号由各自的 WebSocket 读循环维护。
// 登录前暂用连接编号，登录后和定向事件共用玩家编号。离线临时邮箱空闲后自动回收。
type Session struct {
	owners *online // 本节点会话表。
}
type sessionDeps struct {
	Owners *online // 当前 Gateway 作用域内的在线归属。
}

func newSession(_ context.Context, _ int64, deps *sessionDeps) (*Session, error) {
	return &Session{owners: deps.Owners}, nil
}

func failure(seq uint32, code string) *gamepb.ServerEnvelope {
	return &gamepb.ServerEnvelope{Version: version, Ack: seq, Body: &gamepb.ServerEnvelope_Error{
		Error: &gamepb.ErrorResponse{Code: code},
	}}
}

func (s *Session) handle(ctx actor.Context, msg *gamepb.ClientEnvelope, b *binding) (*gamepb.ServerEnvelope, error) {
	out := &gamepb.ServerEnvelope{Version: version, Ack: msg.Seq}
	switch body := msg.Body.(type) {
	case *gamepb.ClientEnvelope_Login:
		if b != nil {
			return failure(msg.Seq, "ALREADY_LOGGED_IN"), nil
		}
		login := body.Login
		if login.SessionEpoch != nil {
			if len(login.GetSessionEpoch()) != 32 {
				return failure(msg.Seq, "SESSION_EXPIRED"), nil
			}
			// Player 只需要区分只读重连和首次登录，代次留在 Gateway 校验。
			login = &gamepb.AccountLogin{Account: login.Account, SessionEpoch: new(string)}
		}
		profile, err := actorpb.NewPlayerRef(ctx.Self().ID).Login(ctx, login)
		if err != nil {
			return nil, err
		}
		out.Body = &gamepb.ServerEnvelope_Profile{Profile: profile}
	case *gamepb.ClientEnvelope_Logout:
		if b == nil {
			return failure(msg.Seq, "LOGIN_REQUIRED"), nil
		}
		out.Body = &gamepb.ServerEnvelope_LoggedOut{LoggedOut: &gamepb.LoggedOut{}}
	case *gamepb.ClientEnvelope_Challenge:
		if b == nil {
			return failure(msg.Seq, "LOGIN_REQUIRED"), nil
		}
		result, err := actorpb.NewPlayerRef(b.id).Challenge(ctx, &actorpb.PlayRequest{Account: b.account, Challenge: body.Challenge})
		if err != nil {
			return nil, err
		}
		out.Body = &gamepb.ServerEnvelope_Result{Result: result}
	default:
		return failure(msg.Seq, "BAD_MESSAGE"), nil
	}
	return out, nil
}
