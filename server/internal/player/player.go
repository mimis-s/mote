// Package player 按玩家编号管理可重建的角色属性。
package player

import (
	"context"
	"errors"
	"log/slog"
	"strconv"
	"time"

	"github.com/mimis-s/mote/framework/actor"
	"github.com/mimis-s/mote/framework/app"
	"github.com/mimis-s/mote/framework/di"
	"github.com/mimis-s/mote/framework/logger"
	"github.com/mimis-s/mote/framework/router"
	"github.com/mimis-s/mote/server/internal/contest"
	"github.com/mimis-s/mote/server/internal/gen/actorpb"
	"github.com/mimis-s/mote/server/internal/gen/gamepb"
	"github.com/mimis-s/mote/server/internal/repo"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

type Service struct{}

func (Service) Name() string { return "player" }

func (Service) Register(scope *di.Container) error {
	if err := repo.RegisterPlayer(scope, initialAttack); err != nil {
		return err
	}
	return scope.Add(di.ScopeProvide(actor.LimitSection("player_limits")))
}

func (Service) Declare() (app.Declaration, error) {
	return actor.Declare(router.Affinity, actor.Definition{
		Role: actor.Player, Strategy: actor.Keyed, IdleTimeout: 5 * time.Minute,
		Members: []actor.Member{actorpb.PlayerFactory(newPlayer, actor.On((*Player).onNotice))},
	})
}

type dependencies struct {
	Store   *contest.Store // 按登录身份查询当前对局。
	Log     *logger.Logger // 由服务作用域注入的节点日志。
	Login   repo.Login     // 账号登录与首次创号。
	Combat  repo.Combat    // 按角色归属读取战斗属性。
	Inbox   repo.Inbox     // 按玩家编号存取通知与回执。
	Runtime *actor.Runtime // 校验定向事件的目标并调用订阅方法。
}

type Player struct {
	store  *contest.Store // 比赛归属和入场凭证。
	log    *slog.Logger   // 绑定服务名和玩家编号。
	login  repo.Login     // 只能读取登录资料和首次创建角色。
	combat repo.Combat    // 只读攻击力。
	inbox  repo.Inbox     // 可靠通知的幂等存储。
	rt     *actor.Runtime // 本机事件分发入口。
}

func newPlayer(_ context.Context, id int64, deps *dependencies) (*Player, error) {
	return &Player{store: deps.Store, login: deps.Login, combat: deps.Combat, inbox: deps.Inbox, rt: deps.Runtime, log: deps.Log.With("service", "player", "actor_id", id)}, nil
}

// 仅在调试时格式化明确允许输出的业务消息。保留战败标记和归零的血量。
type protocolData struct {
	msg proto.Message // 只在当前日志调用中读取，不持有外部信封和连接凭据。
}

func (d protocolData) MarshalJSON() ([]byte, error) {
	return protojson.MarshalOptions{UseProtoNames: true, EmitDefaultValues: true}.Marshal(d.msg)
}

func (d protocolData) String() string {
	data, err := d.MarshalJSON()
	if err != nil {
		return "协议格式化失败"
	}
	return string(data)
}

func (p *Player) protocol(ctx actor.Context, direction string, msg proto.Message) {
	if p.log.Enabled(ctx, slog.LevelDebug) {
		p.log.DebugContext(ctx, direction, "request_id", ctx.RequestID(), "player_id", ctx.Self().ID,
			"protocol", string(msg.ProtoReflect().Descriptor().Name()), "data", protocolData{msg})
	}
}

const initialAttack = 20

// Match 只传递大厅请求和匹配进度。
func (p *Player) Match(ctx actor.Context, req *gamepb.ReqMatch) (*gamepb.RespMatch, error) {
	if ctx.Origin().ID != ctx.Self().ID || ctx.Caller() != ctx.Origin() {
		return nil, actor.ErrForbidden
	}
	if req.GetAction() == gamepb.MatchAction_LEAVE {
		mid, err := strconv.ParseInt(req.MatchId, 10, 64)
		if err != nil || mid <= 0 || req.Mode != 0 {
			return nil, actor.ErrInvalidRequest
		}
		ok, err := p.store.Leave(ctx, ctx.Self().ID, mid)
		if err != nil {
			return nil, err
		}
		if !ok {
			return nil, actor.ErrInvalidRequest
		}
		return &gamepb.RespMatch{}, nil
	}
	return actorpb.NewMatchRef(1).Update(ctx, req)
}

// GetMatch 首次入场和重新登录共用查询入口，不依赖匹配服内存。
func (p *Player) GetMatch(ctx actor.Context, _ *gamepb.ReqGetMatch) (*gamepb.RespGetMatch, error) {
	if ctx.Origin().ID != ctx.Self().ID || ctx.Caller() != ctx.Origin() {
		return nil, actor.ErrForbidden
	}
	return p.store.Query(ctx, ctx.Self().ID)
}

// 登录时按连接编号寻址，成功后网关绑定存档中的玩家编号。
func (p *Player) Login(ctx actor.Context, req *gamepb.ReqLogin) (*gamepb.RespLogin, error) {
	if ctx.Origin().ID != ctx.Self().ID || ctx.Caller() != ctx.Origin() {
		return nil, actor.ErrForbidden
	}
	var r repo.Profile
	var err error
	created := false
	if req.SessionEpoch != nil {
		r, err = p.login.Load(ctx, req.GetAccount())
		if errors.Is(err, repo.ErrNotFound) {
			return nil, actor.ErrNotFound
		}
	} else {
		r, created, err = p.login.LoadOrCreate(ctx, req.GetAccount())
	}
	if errors.Is(err, repo.ErrInvalidAccount) {
		return nil, actor.ErrInvalidRequest
	}
	if err != nil {
		return nil, err
	}
	p.log.DebugContext(ctx, "协议上行", "request_id", ctx.RequestID(), "protocol", "ReqLogin", "data", protocolData{&gamepb.ReqLogin{Account: req.Account}})
	out := &gamepb.RespLogin{PlayerId: strconv.FormatInt(r.PlayerID, 10), Account: r.Account, Attack: r.Attack}
	// 只有 Gateway 校验代次并绑定成功后，才算完成登录。
	p.log.InfoContext(ctx, "角色资料已加载", "request_id", ctx.RequestID(), "player_id", r.PlayerID, "created", created)
	p.log.DebugContext(ctx, "协议下行", "request_id", ctx.RequestID(), "player_id", r.PlayerID, "protocol", "RespLogin", "data", protocolData{out})
	return out, nil
}

func (p *Player) Challenge(ctx actor.Context, in *actorpb.ReqPlay) (*gamepb.RespChallenge, error) {
	if ctx.Origin().ID != ctx.Self().ID {
		p.log.WarnContext(ctx, "拒绝跨玩家挑战", "request_id", ctx.RequestID(), "origin_id", ctx.Origin().ID)
		return nil, actor.ErrForbidden
	}
	req := in.GetChallenge()
	p.protocol(ctx, "协议上行", req)
	if req.GetStage() < 1 || req.Stage > 3 {
		p.log.WarnContext(ctx, "挑战关卡无效", "request_id", ctx.RequestID(), "stage", req.GetStage())
		return nil, actor.ErrInvalidRequest
	}
	if in.Account == "" {
		return nil, actor.ErrForbidden
	}
	// Player 可跨连接复用，每场战斗重新校验归属并取当前属性。
	attack, err := p.combat.Attack(ctx, in.Account, ctx.Self().ID)
	if errors.Is(err, repo.ErrNotFound) {
		return nil, actor.ErrForbidden
	}
	if err != nil {
		return nil, err
	}
	fight := &actorpb.ReqFight{Stage: req.Stage, Attack: attack}
	p.protocol(ctx, "调用 Battle.Fight", fight)
	out, err := actorpb.NewBattleRef(ctx.RequestID()).Fight(ctx, fight)
	if err != nil {
		p.log.WarnContext(ctx, "战斗调用失败", "request_id", ctx.RequestID(), "stage", req.Stage, "error", err)
		return nil, err
	}
	p.protocol(ctx, "协议下行", out)
	return out, nil
}
