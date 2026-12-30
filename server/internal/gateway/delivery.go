package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"time"

	"github.com/mimis-s/mote/framework/actor"
	"github.com/mimis-s/mote/framework/event"
	"github.com/mimis-s/mote/framework/registry"
	"github.com/mimis-s/mote/framework/transport/mq"
	"github.com/mimis-s/mote/framework/transport/rpc"
	"github.com/mimis-s/mote/framework/transport/rpc/wire"
	"github.com/mimis-s/mote/server/internal/gen/actorpb"
	"github.com/redis/go-redis/v9"
)

// DispatchProvider 只在原消费者上决定是否转发。转发等待发生在邮箱之外，避免两台网关相互等待。
type DispatchProvider struct{}

func (DispatchProvider) Constructor(rt *actor.Runtime, clients *rpc.ClientCache) (mq.GatewayDispatch, error) {
	return func(ctx context.Context, route actor.EventRoute, m event.Message) error {
		if err := m.Validate(route.Type); err != nil {
			return err
		}
		if route.Kind != actorpb.PlayerKind {
			return actor.ErrNotFound
		}
		msg := &actorpb.PlayerEvent{PlayerId: m.PlayerID, EventId: m.ID, Name: m.Name, Data: m.Data}
		for range 2 {
			result, err := deliver(ctx, rt, msg, "", route.Type.Reliable)
			if err != nil {
				return err
			}
			if result.target.InstanceID == "" {
				return nil
			}
			client, err := clients.Get(ctx, result.target)
			if err != nil {
				return err
			}
			ref := &wire.Reference{Kind: SessionKind, Id: m.PlayerID}
			call := &wire.Call{TargetId: m.PlayerID, Origin: ref, Caller: ref, Stack: []*wire.Reference{ref}, RequestId: m.ID}
			out, err := actorpb.NewSessionClient(client.Conn()).Forward(rpc.WithCall(ctx, call), &actorpb.ForwardRequest{Owner: result.token, Message: msg})
			if err != nil {
				return err
			}
			if out.GetCompleted() {
				return nil
			}
			// 仅接收方明确未执行且归属已变更时，才允许本次重查。
		}
		return actor.ErrBusy
	}, nil
}

type destination struct {
	target registry.Target // 非空时由原消费者向当前归属节点转发。
	token  string          // 转发时携带完整身份，由接收方重新比对。
	moved  bool            // 接收方发现归属变更，尚未进入 Player。
}

func deliver(ctx context.Context, rt *actor.Runtime, msg *actorpb.PlayerEvent, expected string, reliable bool) (dest destination, err error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	ref := actor.Ref{Kind: SessionKind, ID: msg.PlayerId}
	err = rt.Run(ctx, actor.Request{Self: ref, Origin: ref, RequestID: msg.EventId}, func(a any, c actor.Context) error {
		owners := a.(*Session).owners
		return owners.exclusive(c, ref.ID, func() error {
			// 登录、登出和消费都在玩家锁内确认归属。未命中时无需相信锁外的旧快照。
			token, err := owners.lookup(c, ref.ID)
			if err != nil {
				return err
			}
			if expected != "" && expected != token {
				dest.moved = true
				return nil
			}
			var recipient *binding
			if token == "" {
				if !reliable {
					return nil
				}
			} else if owners.db != nil {
				v, local := owners.tokens.Load(token)
				if !local {
					if expected != "" {
						return actor.ErrBusy
					}
					dest.token = token
					dest.target, err = owners.resolve(token)
					return err
				}
				recipient = v.(*binding)
				if recipient.id != ref.ID || recipient.replaced.Load() {
					return actor.ErrBusy
				}
			} else {
				value, _ := owners.local.Load(ref.ID)
				recipient, _ = value.(*binding)
			}
			out, err := actorpb.NewPlayerRef(ref.ID).Deliver(c, msg)
			if err != nil {
				return err
			}
			if !out.GetCompleted() {
				return actor.ErrBusy
			}
			if recipient != nil {
				recipient.notify()
			}
			return nil
		})
	})
	return dest, err
}

func (o *online) lookup(ctx context.Context, id int64) (string, error) {
	if o.db == nil {
		value, _ := o.local.Load(id)
		if _, ok := value.(*binding); ok {
			return "local", nil
		}
		return "", nil
	}
	token, err := o.db.Get(ctx, o.prefix+strconv.FormatInt(id, 10)).Result()
	if errors.Is(err, redis.Nil) {
		return "", nil
	}
	if err == nil && token == "" {
		return "", actor.ErrBusy
	}
	return token, err
}

func (o *online) resolve(token string) (registry.Target, error) {
	var who owner
	if json.Unmarshal([]byte(token), &who) != nil || who.Connection <= 0 || who.Epoch <= 0 || who.Instance == "" {
		return registry.Target{}, actor.ErrBusy
	}
	view, err := o.reg.Snapshot()
	if err != nil {
		return registry.Target{}, err
	}
	node, ok := view.Match("gateway", registry.Target{MachineID: who.Machine, Generation: who.Generation, InstanceID: who.Instance})
	if !ok || view.LocalID() == who.Machine {
		return registry.Target{}, registry.ErrUnavailable
	}
	return node, nil
}

// 转交是受鉴权的网关入口。只允许在本机重新进入玩家邮箱，不产生 Gateway 间的嵌套调用树。
type relay struct {
	actorpb.UnimplementedSessionServer                                  // 内部网关协议。
	rt                                 *actor.Runtime                   // 本机玩家邮箱入口。
	role                               func(context.Context) actor.Role // 从已鉴权的对端读取角色。
}

func newRelay(rt *actor.Runtime, role func(context.Context) actor.Role) actorpb.SessionServer {
	return &relay{rt: rt, role: role}
}

func (s *relay) Forward(ctx context.Context, in *actorpb.ForwardRequest) (*actorpb.DeliveryResult, error) {
	call := rpc.CallFrom(ctx)
	msg := in.GetMessage()
	if s.role(ctx) != actor.Gateway || in.GetOwner() == "" || msg.GetPlayerId() <= 0 || msg.PlayerId != call.GetTargetId() || msg.EventId <= 0 || msg.EventId != call.GetRequestId() {
		return nil, actor.ErrForbidden
	}
	result, err := deliver(ctx, s.rt, msg, in.Owner, false)
	if err != nil {
		return nil, rpc.AfterDispatch(err)
	}
	return &actorpb.DeliveryResult{Completed: !result.moved}, nil
}
