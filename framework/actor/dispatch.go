package actor

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/mimis-s/mote/framework/registry"
	"github.com/mimis-s/mote/framework/router"
	"github.com/mimis-s/mote/framework/tracing"
	"github.com/mimis-s/mote/framework/transport/rpc"
	"github.com/mimis-s/mote/framework/transport/rpc/wire"
	"github.com/mimis-s/mote/framework/uid"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

// Run 只允许受信网关建立新的调用树。上游为远端 Actor 时使用 Receive。
func (r *Runtime) Run(ctx context.Context, req Request, handle Handler) error {
	if ctx == nil || handle == nil {
		return ErrInvalidRequest
	}
	if ctx.Value(actorContextKey{}) != nil {
		return ErrForbidden
	}
	if err := req.prepare(ctx); err != nil {
		return err
	}
	return r.dispatch(message{ctx: ctx, req: req, invoke: handle}, 0)
}

// Call 用于同进程跨组同步调用。同组成员仍用泛型 Call 直接操作当前帧。
func (r *Runtime) Call(c Context, target Ref, handle Handler) error {
	if !c.claim() {
		return ErrInactive
	}
	defer c.release()
	if !target.Valid() || handle == nil {
		return ErrInvalidRequest
	}
	if err := c.exec.checkTarget(target); err != nil {
		return err
	}
	if c.exec.group == nil || c.exec.eventAt != 0 {
		return ErrForbidden
	}
	return r.local(c, target, handle, 0)
}

// Route 供强类型适配器发起跨组调用。省略 Service 时按 Kind 补全服务及默认策略。
// 远程回调使用传入的上下文调用标准 gRPC 客户端。
func (r *Runtime) Route(c Context, target Ref, req router.Request, local Handler, remote func(context.Context, registry.Target) error) (router.Route, error) {
	if !c.claim() {
		return router.Route{}, ErrInactive
	}
	defer c.release()
	e := c.exec
	if r.router == nil || local == nil || remote == nil || !target.Valid() {
		return router.Route{}, ErrInvalidRequest
	}
	if e.group == nil || e.eventAt != 0 {
		return router.Route{}, ErrForbidden
	}
	if err := e.checkTarget(target); err != nil {
		return router.Route{}, err
	}
	if err := c.Err(); err != nil {
		return router.Route{}, err
	}
	return r.route(c, target, req, local, remote)
}

// 同一会话内，Player、Bag 等同服务成员按玩家编号共享亲和记录。
// 仅保存最后一次亲和调用成功的目标，避免在长生命周期的组内累积历史玩家。
type affinityRecord struct {
	service string          // 目标逻辑服务。
	id      int64           // 目标业务编号。
	node    registry.Target // 上次成功命中的节点，复用前由 Router 校验身份和代次。
}

// route 只接受已持有当前帧且通过调用栈检查的请求，整个同步调用期间保持父帧挂起。
func (r *Runtime) route(c Context, target Ref, req router.Request, local Handler, remote func(context.Context, registry.Target) error) (router.Route, error) {
	e := c.exec
	g := e.group
	if info, ok := r.LookupRoute(target.Kind); ok {
		if req.Service != "" && req.Service != info.Service {
			return router.Route{}, ErrInvalidRequest
		}
		policy := r.policy(g, info)
		if req.Policy == router.Balanced {
			req.Policy = policy
		}
		if policy == router.Direct && req.Policy != router.Direct {
			return router.Route{}, ErrInvalidRequest
		}
		req.Service = info.Service
	} else if req.Service == "" {
		return router.Route{}, ErrNotFound
	}
	if req.Policy == router.Affinity && req.Node.InstanceID == "" {
		if last := g.preferred; last != nil && last.service == req.Service && last.id == target.ID {
			req.Node = last.node
		}
	}
	if req.Policy == router.Direct && req.Node == (registry.Target{}) && r.owner != nil {
		node, err := r.owner(c.parent, target)
		if err != nil {
			return router.Route{}, err
		}
		req.Node = node
	}
	id, err := uid.New()
	if err != nil {
		return router.Route{}, err
	}
	var outbound context.Context
	picked, err := r.router.Do(c.parent, req, func(ctx context.Context, route router.Route) error {
		if route.Local {
			t := r.kinds[target.Kind]
			if t == nil || t.service.name != req.Service {
				return ErrNotFound
			}
			return r.local(c, target, local, int64(id))
		}
		if outbound == nil {
			// 栈顶一定是直接调用者。入口通常也是栈底，只有外部指定的入口需要独立引用。
			stack := e.appendStack(make([]*wire.Reference, 0, e.base+e.depth))
			origin := stack[0]
			if readRef(origin) != e.request.Origin {
				origin = reference(e.request.Origin)
			}
			info := &wire.Call{TargetId: target.ID, RequestId: e.request.RequestID, CallId: int64(id),
				Origin: origin, Caller: stack[len(stack)-1], Stack: stack}
			if parent := rpc.CallFrom(ctx); parent != nil {
				info.SessionEpoch, info.ExecutionEpoch, info.ShardEpoch = parent.SessionEpoch, parent.ExecutionEpoch, parent.ShardEpoch
			}
			outbound = rpc.WithCall(ctx, info)
		}
		return remote(outbound, route.Target)
	})
	if err == nil && req.Policy == router.Affinity {
		if g.preferred == nil {
			g.preferred = new(affinityRecord)
		}
		*g.preferred = affinityRecord{service: req.Service, id: target.ID, node: picked.Target}
	} else if err == nil && g.preferred != nil && g.preferred.service == req.Service {
		// 切换到其他策略后，不再沿用此服务之前的亲和记录。
		g.preferred = nil
	}
	return picked, err
}

// Receive 只供已认证的 RPC 适配器调用。from 由服务端鉴权结果提供，kind 来自方法定义。
// 保留远端祖先，不继承远端的组执行权；公共组互调即使跨节点也禁止排队。
func (r *Runtime) Receive(ctx context.Context, from Role, kind string, handle Handler) error {
	if ctx == nil || handle == nil || from < Gateway || from > Public {
		return ErrInvalidRequest
	}
	if ctx.Value(actorContextKey{}) != nil {
		return ErrForbidden
	}
	call := rpc.CallFrom(ctx)
	if call == nil || len(call.Stack) == 0 || call.RequestId <= 0 || call.CallId <= 0 {
		return ErrInvalidRequest
	}
	if len(call.Stack) >= MaxDepth {
		return ErrDepth
	}
	req := Request{Self: Ref{Kind: kind, ID: call.TargetId}, Origin: readRef(call.Origin), Caller: readRef(call.Caller),
		RequestID: call.RequestId, CallID: call.CallId, stack: make([]Ref, 0, len(call.Stack))}
	for _, v := range call.Stack {
		ref := readRef(v)
		if !ref.Valid() {
			return ErrInvalidRequest
		}
		if req.Self == ref || slices.Contains(req.stack, ref) {
			return ErrReentrant
		}
		req.stack = append(req.stack, ref)
	}
	if req.stack[len(req.stack)-1] != req.Caller {
		return ErrInvalidRequest
	}
	if err := req.prepare(ctx); err != nil {
		return err
	}
	return r.dispatch(message{ctx: ctx, req: req, invoke: handle}, from)
}

func (r *Runtime) local(c Context, target Ref, handle Handler, callID int64) error {
	e := c.exec
	req := Request{Self: target, Caller: e.current().self, Origin: e.request.Origin, RequestID: e.request.RequestID, CallID: callID}
	return r.dispatch(message{ctx: c.parent, req: req, invoke: handle, previous: e}, e.group.role)
}

func (r *Runtime) dispatch(m message, from Role) error {
	if err := m.ctx.Err(); err != nil {
		return err
	}
	t := r.kinds[m.req.Self.Kind]
	if t == nil {
		return ErrNotFound
	}
	if from == 0 && t.Role != Gateway || from != 0 && !allowed(from, t.Role) {
		return ErrForbidden
	}
	return t.dispatch(m, from)
}

func (t *table) dispatch(m message, from Role) (err error) {
	// RPC、MQ 和根请求没有上游执行帧。已准入的本地调用链可继续向下排空。
	if m.previous == nil && t.service.sealed.Load() {
		return ErrClosed
	}
	r := t.service.runtime
	if r.observer != nil {
		start := time.Now()
		defer func() { r.observer.ObserveDispatch(t.service.name, m.req.Self.Kind, time.Since(start), err) }()
	}
	if t.service.spans != nil && tracing.ShouldStart(m.ctx) {
		d := t.service.spans[m.req.Self.Kind]
		var span trace.Span
		m.ctx, span = d.start(m.ctx, r.tracer, d.dispatch)
		defer func() { tracing.Finish(span, err) }()
	}

	if !t.service.gate.TryRLock() {
		return ErrClosed
	}
	defer t.service.gate.RUnlock()
	if t.Strategy == Spread {
		return t.spreadCall(m, from == Public)
	}
	key := t.config(m.req.Self.ID).Key
	stack := m.req.stack
	for p := m.previous; p != nil; p = p.previous {
		stack = p.request.stack
		if p.group.key == key && p.group.spread == nil {
			return ErrReentrant
		}
	}
	for _, ref := range stack {
		if ref.ID == key.ID && t.service.runtime.kinds[ref.Kind] == t {
			return ErrReentrant
		}
	}
	g, err := t.get(m.ctx, key.ID, false, from == Player || from == 0)
	if err != nil {
		return err
	}
	accepted, err := g.submit(m, false, t.Role == Player || from == Public)
	if accepted && errors.Is(err, ErrPanic) && g.Stats().Panics > 0 {
		if closeErr := t.remove(g); closeErr != nil {
			return errors.Join(err, fmt.Errorf("actor: cleanup: %w", closeErr))
		}
	}
	return err
}

// 同种成员的所有实例共享描述，不在请求路径拼接名称或构造属性。
type actorSpans struct {
	dispatch string               // 进入执行组。
	call     string               // 组内直接调用。
	event    string               // 本地事件订阅者。
	attrs    []attribute.KeyValue // 只读服务名和成员类型。
}

// 与成员注册共用一次遍历，关闭追踪时不分配描述表。
func (s *serviceRuntime) registerSpans(kind string) {
	r := s.runtime
	if !r.traceGroups {
		return
	}
	if s.spans == nil {
		s.spans = make(map[string]*actorSpans)
	}
	d := &actorSpans{
		dispatch: "actor.dispatch " + kind,
		attrs: []attribute.KeyValue{
			attribute.String("mote.service", s.name),
			attribute.String("mote.actor.kind", kind),
		},
	}
	if r.traceCalls {
		d.call = "actor.call " + kind
	}
	if r.traceEvents {
		d.event = "actor.event " + kind
	}
	s.spans[kind] = d
}

// 底层 Run 可以不带服务。未开启对应粒度时跳过上下文检查和成员查表。
func (g *ExecutionGroup) traceMember(event bool) bool {
	if g == nil || g.service == nil {
		return false
	}
	if event {
		return g.service.runtime.traceEvents
	}
	return g.service.runtime.traceCalls
}

func (d *actorSpans) start(ctx context.Context, tr tracing.Provider, name string) (context.Context, trace.Span) {
	ctx, span := tr.Start(ctx, name)
	if span.IsRecording() {
		span.SetAttributes(d.attrs...)
	}
	return ctx, span
}

func reference(ref Ref) *wire.Reference { return &wire.Reference{Kind: ref.Kind, Id: ref.ID} }

func (e *execution) appendStack(stack []*wire.Reference) []*wire.Reference {
	if e.previous != nil {
		stack = e.previous.appendStack(stack)
	}
	for _, ref := range e.request.stack {
		stack = append(stack, reference(ref))
	}
	for i := 0; i < e.depth; i++ {
		stack = append(stack, reference(e.frames[i].self))
	}
	return stack
}

func readRef(ref *wire.Reference) Ref { return Ref{Kind: ref.GetKind(), ID: ref.GetId()} }
