// Package battle 提供回合挑战和实时生存对局。
package battle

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
)

type Service struct{}

func (Service) Name() string { return "battle" }

func (Service) Register(scope *di.Container) error {
	return scope.Add(di.ScopeProvide(actor.LimitSection("battle_limits")), di.Scoped[*Server]())
}

func (Service) Declare() (app.Declaration, error) {
	return actor.Declare(router.Balanced, actor.Definition{
		Role: actor.Public, Strategy: actor.Spread, PoolSize: 8, Capacity: 32,
		Members: []actor.Member{actorpb.BattleFactory(newBattle)},
	}, actor.Definition{
		// Gateway 角色允许本机 KCP 作为调用入口，房间不注册 RPC。
		Role: actor.Gateway, Strategy: actor.Keyed, Capacity: 128, IdleTimeout: time.Minute,
		Members: []actor.Member{actor.Factory(roomKind, newRoom)},
	})
}

type dependencies struct {
	Log *logger.Logger // 节点共享的日志输出。
}

type Battle struct {
	log *slog.Logger // 池实例只绑定服务信息，不缓存玩家身份。
}

func newBattle(_ context.Context, _ int64, deps *dependencies) (*Battle, error) {
	return &Battle{log: deps.Log.With("service", "battle")}, nil
}

func (b *Battle) Fight(ctx actor.Context, req *actorpb.ReqFight) (*gamepb.RespChallenge, error) {
	playerID, requestID := ctx.Origin().ID, ctx.RequestID()
	if ctx.Caller().Kind != actorpb.PlayerKind || ctx.Caller().ID != ctx.Origin().ID {
		b.log.WarnContext(ctx, "拒绝战斗调用", "player_id", playerID, "request_id", requestID, "caller", ctx.Caller().Kind)
		return nil, actor.ErrForbidden
	}
	if req.GetStage() < 1 || req.Stage > 3 || req.Attack <= 0 {
		b.log.WarnContext(ctx, "战斗参数无效", "player_id", playerID, "request_id", requestID, "stage", req.GetStage(), "attack", req.GetAttack())
		return nil, actor.ErrInvalidRequest
	}
	// 每个挑战请求只生成一场战斗。池槽编号不能用作战斗编号。
	result := &gamepb.RespChallenge{BattleId: strconv.FormatInt(requestID, 10), Stage: req.Stage}
	debug := b.log.Enabled(ctx, slog.LevelDebug)
	if debug {
		b.log.DebugContext(ctx, "战斗开始", "player_id", playerID, "request_id", requestID, "stage", req.Stage, "attack", req.Attack)
	}
	hp, enemy := int32(100), 40+20*int32(req.Stage)
	damage := 10 + 5*int32(req.Stage)
	for hp > 0 && enemy > 0 {
		enemy = max(0, enemy-req.Attack)
		if enemy > 0 {
			hp = max(0, hp-damage)
		}
		result.Rounds = append(result.Rounds, &gamepb.Round{PlayerHp: hp, EnemyHp: enemy})
		if debug {
			b.log.DebugContext(ctx, "回合结算", "player_id", playerID, "request_id", requestID,
				"round", len(result.Rounds), "player_hp", hp, "enemy_hp", enemy)
		}
	}
	result.Won = hp > 0
	b.log.InfoContext(ctx, "战斗结束", "player_id", playerID, "request_id", requestID,
		"battle_id", result.BattleId, "stage", req.Stage, "won", result.Won, "rounds", len(result.Rounds))
	return result, nil
}
