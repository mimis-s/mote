// Package battle 提供无状态的回合制战斗计算。
package battle

import (
	"context"
	"strconv"

	"github.com/mimis-s/mote/framework/actor"
	"github.com/mimis-s/mote/framework/app"
	"github.com/mimis-s/mote/framework/di"
	"github.com/mimis-s/mote/framework/router"
	"github.com/mimis-s/mote/server/internal/gen/actorpb"
	"github.com/mimis-s/mote/server/internal/gen/gamepb"
)

type Service struct{}

func (Service) Name() string { return "battle" }

func (Service) Register(scope *di.Container) error {
	return scope.Add(di.ScopeProvide(actor.LimitSection("battle_limits")))
}

func (Service) Declare() (app.Declaration, error) {
	return actor.Declare(router.Balanced, actor.Definition{
		Role: actor.Public, Strategy: actor.Spread, PoolSize: 8, Capacity: 32,
		Members: []actor.Member{actorpb.BattleFactory(newBattle)},
	})
}

type Battle struct{}

func newBattle(context.Context, int64, *struct{}) (*Battle, error) {
	return &Battle{}, nil
}

func (*Battle) Fight(ctx actor.Context, req *actorpb.FightRequest) (*gamepb.BattleResult, error) {
	if ctx.Caller().Kind != actorpb.PlayerKind || ctx.Caller().ID != ctx.Origin().ID {
		return nil, actor.ErrForbidden
	}
	if req.GetStage() < 1 || req.Stage > 3 || req.Attack <= 0 {
		return nil, actor.ErrInvalidRequest
	}
	// 每个挑战请求只生成一场战斗。池槽编号不能用作战斗编号。
	result := &gamepb.BattleResult{BattleId: strconv.FormatInt(ctx.RequestID(), 10), Stage: req.Stage}
	hp, enemy := int32(100), 40+20*int32(req.Stage)
	damage := 10 + 5*int32(req.Stage)
	for hp > 0 && enemy > 0 {
		enemy = max(0, enemy-req.Attack)
		if enemy > 0 {
			hp = max(0, hp-damage)
		}
		result.Rounds = append(result.Rounds, &gamepb.Round{PlayerHp: hp, EnemyHp: enemy})
	}
	result.Won = hp > 0
	return result, nil
}
