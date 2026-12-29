package actor

import (
	"context"
	"fmt"

	"github.com/mimis-s/mote/framework/event"
)

// EventRoute 只携带静态订阅信息。未启用的 Player 服务仅向 Gateway 提供定向路由。
type EventRoute struct {
	Service string     // 稳定的逻辑服务名。
	Kind    string     // 订阅者所属 Actor 的类型。
	Type    event.Type // 作用域、可靠性及事件名称。
}

type decoder func(event.Message) (Handler, int64, error)

// 事件只在真正执行它的节点解码。可选的 EventActorID 用于选取全局事件的逻辑实例。
func decodeEvent[T any, E event.Value](handler func(*T, Context, E) error) decoder {
	return func(m event.Message) (Handler, int64, error) {
		v, err := event.Decode[E](m.Data)
		if err != nil {
			return nil, 0, err
		}
		id := m.PlayerID
		if id == 0 {
			id = 1
			if key, ok := any(v).(interface{ EventActorID() int64 }); ok {
				id = key.EventActorID()
			}
		}
		if id <= 0 {
			return nil, 0, event.ErrInvalid
		}
		return func(instance any, c Context) error {
			a, ok := instance.(*T)
			if !ok {
				return ErrActorType
			}
			return handler(a, c, v)
		}, id, nil
	}
}

func (r *Runtime) registerEvents(service string, routes []EventRoute) error {
	for _, route := range routes {
		if r.eventTypes == nil {
			r.eventTypes = make(map[string]event.Type)
			r.targets = make(map[string]EventRoute)
		}
		name := route.Type.Name
		if prev, ok := r.eventTypes[name]; ok && prev != route.Type {
			return fmt.Errorf("actor: conflicting event %s", name)
		}
		r.eventTypes[name] = route.Type
		route.Service = service
		if route.Type.Scope == event.TargetedScope {
			if prev, ok := r.targets[name]; ok && prev != route {
				return fmt.Errorf("actor: ambiguous player event %s", name)
			}
			r.targets[name] = route
		}
	}
	return nil
}

// EventServiceDone 允许节点级订阅者在所属服务单独停服时退出。
func (r *Runtime) EventServiceDone(kind string) <-chan struct{} {
	if t := r.kinds[kind]; t != nil {
		return t.service.maintenance.Done()
	}
	return nil
}

// EventRoutes 在服务装配后调用。全局事件只返回本机启用的服务，定向事件仅在网关节点订阅。
func (r *Runtime) EventRoutes() (globals, targets []EventRoute, gateways []string) {
	for _, s := range r.services {
		for _, t := range s.tables {
			if t.Role == Gateway {
				gateways = append(gateways, t.Members[0].kind)
			}
			globals = append(globals, t.globals...)
		}
	}
	if len(gateways) > 0 {
		for _, route := range r.targets {
			targets = append(targets, route)
		}
	}
	return
}

// DeliverGlobal 供 MQ 在公共服务建立受限事件入口，仍经过组准入、邮箱和停服屏障。
func (r *Runtime) DeliverGlobal(ctx context.Context, kind string, m event.Message) error {
	t := r.kinds[kind]
	if ctx == nil || ctx.Value(actorContextKey{}) != nil || t == nil || t.Role != Public || m.ID <= 0 || m.PlayerID != 0 {
		return ErrForbidden
	}
	decode := t.handlers[remoteKey{kind, m.Name}]
	if decode == nil {
		return ErrNotFound
	}
	h, id, err := decode(m)
	if err != nil {
		return err
	}
	ref := Ref{Kind: kind, ID: id}
	req := Request{Self: ref, Origin: ref, RequestID: m.ID}
	return t.dispatch(message{ctx: event.WithID(ctx, m.ID), req: req, invoke: h}, 0)
}

// DeliverTargeted 只允许持有对应玩家邮箱执行权的 Gateway 进入本机 Player 组。
func (r *Runtime) DeliverTargeted(c Context, m event.Message) error {
	if !c.claim() {
		return ErrInactive
	}
	g := c.exec.group
	allowed := g != nil && g.role == Gateway && g.service != nil && g.service.runtime == r &&
		c.exec.current().self.ID == m.PlayerID && m.ID > 0
	c.release()
	if !allowed {
		return ErrForbidden
	}
	route, ok := r.targets[m.Name]
	if !ok {
		return ErrNotFound
	}
	ref := Ref{Kind: route.Kind, ID: m.PlayerID}
	return r.Call(c, ref, func(a any, player Context) error {
		return r.HandleTargeted(a, player, m)
	})
}

// HandleTargeted 可由已鉴权的玩家 RPC 适配器复用，拒绝非网关来源和错误的落点。
func (r *Runtime) HandleTargeted(a any, c Context, m event.Message) error {
	route, ok := r.targets[m.Name]
	if !ok {
		return ErrNotFound
	}
	ref := Ref{Kind: route.Kind, ID: m.PlayerID}
	t := r.kinds[ref.Kind]
	if !c.claim() {
		return ErrInactive
	}
	g := c.exec.group
	caller := c.exec.caller()
	allowed := t != nil && t.Role == Player && g != nil && g.service == t.service &&
		c.exec.depth == 1 && c.exec.current().self == ref && caller.ID == ref.ID &&
		m.ID > 0 && g.members[ref] == a
	c.release()
	if !allowed {
		return ErrForbidden
	}
	decode := t.handlers[remoteKey{ref.Kind, m.Name}]
	if decode == nil {
		return ErrNotFound
	}
	h, _, err := decode(m)
	if err != nil {
		return err
	}
	c.parent = event.WithID(c.parent, m.ID)
	return h(a, c)
}

// EventPublisher 只返回当前节点的发布能力，不暴露连接和消费者。
func (c Context) EventPublisher() event.Publisher {
	if !c.claim() {
		return nil
	}
	defer c.release()
	if g := c.exec.group; g != nil && g.service != nil {
		return g.service.publisher
	}
	return nil
}

type remoteKey struct {
	kind string // 成员类型。
	name string // 事件名称。
}
