package player

import (
	"github.com/mimis-s/mote/framework/actor"
	"github.com/mimis-s/mote/framework/event"
	"github.com/mimis-s/mote/server/internal/gen/actorpb"
)

// PlayerNotice 是可靠定向通知。收到后按玩家和事件编号写入收件箱，离线时执行相同操作。
type PlayerNotice struct {
	event.TargetedEvent        // 由 Gateway 投递给指定玩家。
	event.Reliable             // 业务完成后才确认。
	Account             string `json:"account"` // 通知接收账号，必须与角色匹配。
	Text                string `json:"text"`    // 通知正文。
}

func (p *Player) Deliver(ctx actor.Context, in *actorpb.PlayerEvent) (*actorpb.DeliveryResult, error) {
	if in.GetPlayerId() != ctx.Self().ID || ctx.Origin().ID != ctx.Self().ID || in.GetEventId() != ctx.RequestID() {
		return nil, actor.ErrForbidden
	}
	m := event.Message{ID: in.EventId, PlayerID: in.PlayerId, Name: in.Name, Data: in.Data}
	if err := p.rt.HandleTargeted(p, ctx, m); err != nil {
		return nil, err
	}
	return &actorpb.DeliveryResult{Completed: true}, nil
}

func (p *Player) onNotice(ctx actor.Context, n PlayerNotice) error {
	id := event.ID(ctx)
	if err := p.inbox.Append(ctx, n.Account, ctx.Self().ID, id, n.Text); err != nil {
		return err
	}
	p.log.InfoContext(ctx, "玩家通知已确认", "event_id", id)
	return nil
}
