// Package player 按玩家编号管理可重建的角色属性。
package player

import (
	"context"
	"strconv"
	"time"

	"github.com/mimis-s/mote/framework/actor"
	"github.com/mimis-s/mote/framework/app"
	"github.com/mimis-s/mote/framework/di"
	"github.com/mimis-s/mote/framework/router"
	"github.com/mimis-s/mote/server/internal/gen/actorpb"
	"github.com/mimis-s/mote/server/internal/gen/gamepb"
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

type Player struct {
	attack int32 // 游客的初始攻击力，切换节点时可重新构造。
}

func newPlayer(context.Context, int64, *struct{}) (*Player, error) {
	return &Player{attack: 20}, nil
}

func (p *Player) Login(ctx actor.Context, _ *gamepb.GuestLogin) (*gamepb.GuestProfile, error) {
	if ctx.Origin().ID != ctx.Self().ID {
		return nil, actor.ErrForbidden
	}
	return &gamepb.GuestProfile{PlayerId: strconv.FormatInt(ctx.Self().ID, 10), Attack: p.attack}, nil
}

func (p *Player) Challenge(ctx actor.Context, req *gamepb.Challenge) (*gamepb.BattleResult, error) {
	if ctx.Origin().ID != ctx.Self().ID {
		return nil, actor.ErrForbidden
	}
	if req.GetStage() < 1 || req.Stage > 3 {
		return nil, actor.ErrInvalidRequest
	}
	return actorpb.NewBattleRef(ctx.RequestID()).Fight(ctx, &actorpb.FightRequest{
		Stage: req.Stage, Attack: p.attack,
	})
}
