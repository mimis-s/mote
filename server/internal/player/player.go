// Package player 按玩家编号管理可重建的角色属性。
package player

import (
	"context"
	"log/slog"
	"strconv"
	"time"

	"github.com/mimis-s/mote/framework/actor"
	"github.com/mimis-s/mote/framework/app"
	"github.com/mimis-s/mote/framework/di"
	"github.com/mimis-s/mote/framework/logger"
	"github.com/mimis-s/mote/framework/router"
	"github.com/mimis-s/mote/server/internal/gen/actorpb"
	"github.com/mimis-s/mote/server/internal/gen/gamepb"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

type Service struct{}

func (Service) Name() string { return "player" }

func (Service) Register(scope *di.Container) error {
	return scope.Add(di.ScopeProvide(actor.LimitSection("player_limits")))
}

func (Service) Declare() (app.Declaration, error) {
	return actor.Declare(router.Affinity, actor.Definition{
		Role: actor.Player, Strategy: actor.Keyed, IdleTimeout: 5 * time.Minute,
		Members: []actor.Member{actorpb.PlayerFactory(newPlayer)},
	})
}

type dependencies struct {
	Log *logger.Logger // 由服务作用域注入的节点日志。
}

type Player struct {
	log    *slog.Logger // 绑定服务名和玩家编号。
	attack int32        // 游客的初始攻击力，切换节点时可重新构造。
}

func newPlayer(_ context.Context, id int64, deps *dependencies) (*Player, error) {
	return &Player{attack: 20, log: deps.Log.With("service", "player", "player_id", id)}, nil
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
		p.log.DebugContext(ctx, direction, "request_id", ctx.RequestID(),
			"protocol", string(msg.ProtoReflect().Descriptor().Name()), "data", protocolData{msg})
	}
}

func (p *Player) Login(ctx actor.Context, req *gamepb.GuestLogin) (*gamepb.GuestProfile, error) {
	if ctx.Origin().ID != ctx.Self().ID {
		p.log.WarnContext(ctx, "拒绝跨玩家登录", "request_id", ctx.RequestID(), "origin_id", ctx.Origin().ID)
		return nil, actor.ErrForbidden
	}
	p.protocol(ctx, "协议上行", req)
	out := &gamepb.GuestProfile{PlayerId: strconv.FormatInt(ctx.Self().ID, 10), Attack: p.attack}
	p.log.InfoContext(ctx, "游客登录成功", "request_id", ctx.RequestID())
	p.protocol(ctx, "协议下行", out)
	return out, nil
}

func (p *Player) Challenge(ctx actor.Context, req *gamepb.Challenge) (*gamepb.BattleResult, error) {
	if ctx.Origin().ID != ctx.Self().ID {
		p.log.WarnContext(ctx, "拒绝跨玩家挑战", "request_id", ctx.RequestID(), "origin_id", ctx.Origin().ID)
		return nil, actor.ErrForbidden
	}
	p.protocol(ctx, "协议上行", req)
	if req.GetStage() < 1 || req.Stage > 3 {
		p.log.WarnContext(ctx, "挑战关卡无效", "request_id", ctx.RequestID(), "stage", req.GetStage())
		return nil, actor.ErrInvalidRequest
	}
	fight := &actorpb.FightRequest{Stage: req.Stage, Attack: p.attack}
	p.protocol(ctx, "调用 Battle.Fight", fight)
	out, err := actorpb.NewBattleRef(ctx.RequestID()).Fight(ctx, fight)
	if err != nil {
		p.log.WarnContext(ctx, "战斗调用失败", "request_id", ctx.RequestID(), "stage", req.Stage, "error", err)
		return nil, err
	}
	p.protocol(ctx, "协议下行", out)
	return out, nil
}
