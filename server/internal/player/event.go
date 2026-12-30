package player

import (
	"strconv"

	"github.com/mimis-s/mote/framework/actor"
	"github.com/mimis-s/mote/framework/event"
	"github.com/mimis-s/mote/server/internal/gen/actorpb"
	"github.com/mimis-s/mote/server/internal/gen/gamepb"
)

// PlayerNotice 是可靠定向通知。收到后按玩家和事件编号写入收件箱，离线时执行相同操作。
type PlayerNotice struct {
	event.TargetedEvent        // 由 Gateway 投递给指定玩家。
	event.Reliable             // 业务完成后才确认。
	Account             string `json:"account"` // 通知接收账号，必须与角色匹配。
	Text                string `json:"text"`    // 通知正文。
}

func (p *Player) Deliver(ctx actor.Context, in *actorpb.ReqDeliver) (*actorpb.RespDeliver, error) {
	if in.GetPlayerId() != ctx.Self().ID || ctx.Origin().ID != ctx.Self().ID || in.GetEventId() != ctx.RequestID() {
		return nil, actor.ErrForbidden
	}
	m := event.Message{ID: in.EventId, PlayerID: in.PlayerId, Name: in.Name, Data: in.Data}
	if err := p.rt.HandleTargeted(p, ctx, m); err != nil {
		return nil, err
	}
	return &actorpb.RespDeliver{Completed: true}, nil
}

func (p *Player) onNotice(ctx actor.Context, n PlayerNotice) error {
	id := event.ID(ctx)
	if err := p.inbox.Append(ctx, n.Account, ctx.Self().ID, id, n.Text); err != nil {
		return err
	}
	p.log.InfoContext(ctx, "玩家通知已入库", "event_id", id)
	return nil
}

// NextNotice 只处理当前会话所属玩家的收件箱。回执重试不会删除原文或跳过其他通知。
func (p *Player) NextNotice(ctx actor.Context, req *actorpb.ReqNextNotice) (*actorpb.RespNextNotice, error) {
	id := ctx.Self().ID
	if id <= 0 || ctx.Origin().ID != id || ctx.Caller() != ctx.Origin() {
		return nil, actor.ErrForbidden
	}
	if confirmed := req.GetConfirmedId(); confirmed != 0 {
		if err := p.inbox.Confirm(ctx, id, confirmed); err != nil {
			return nil, err
		}
		p.log.DebugContext(ctx, "玩家已接收通知", "event_id", confirmed)
	}
	n, err := p.inbox.Next(ctx, id)
	if err != nil {
		return nil, err
	}
	out := new(actorpb.RespNextNotice)
	if n != nil {
		out.Notice = &gamepb.RespNotice{EventId: strconv.FormatInt(n.EventID, 10), Text: n.Text}
	}
	return out, nil
}
