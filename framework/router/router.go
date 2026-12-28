// Package router 从注册中心的同一份快照中选择服务节点，不保存玩家归属。
package router

import (
	"context"
	"errors"
	"math/rand/v2"

	"github.com/mimis-s/mote/framework/app"
	"github.com/mimis-s/mote/framework/di"
	"github.com/mimis-s/mote/framework/registry"
	"github.com/mimis-s/mote/framework/transport/rpc"
)

var (
	ErrInvalid     = errors.New("router: invalid request")
	ErrUnavailable = errors.New("router: no available node")
)

type Policy uint8

const (
	Balanced Policy = iota // 随机选两个不同的候选，优先在途请求少的节点。
	Affinity               // 优先复用会话中记录的节点，失效时回退到均衡选择。
	Direct                 // 严格指定节点，失效时由业务恢复。
)

type Request struct {
	Service string          // 目标服务名，不能为空。
	Method  string          // RPC 方法全名，供负载查询按方法检查熔断状态。
	Policy  Policy          // 默认使用 Balanced。
	Node    registry.Target // Affinity 的首选节点或 Direct 的指定节点，忽略旧地址。
	Retry   bool            // 允许 Do 在发送前被 RPC 拒绝时换一次节点，默认关闭。
}

type Route struct {
	Target registry.Target // 当前快照中的节点身份和地址。
	Local  bool            // 为真时直接交给本进程分发。
}

// LoadFunc 返回在途请求数和是否可尝试调用。实现应并发安全，只读本地状态。
type LoadFunc func(route Route, method string) (inFlight int64, available bool)

type Router struct {
	reg  *registry.Registry // 节点共享的服务目录。
	load LoadFunc           // 可选的调用方负载观测。
}

func New(reg *registry.Registry, load LoadFunc) *Router {
	return &Router{reg: reg, load: load}
}

type factory struct{}

func (factory) Constructor(reg *registry.Registry, load di.Optional[LoadFunc], cache di.Optional[*rpc.ClientCache]) (*Router, error) {
	if load.Value != nil || cache.Value == nil {
		return New(reg, load.Value), nil
	}
	return New(reg, func(route Route, method string) (int64, bool) {
		if route.Local {
			return 0, true
		}
		return cache.Value.Load(route.Target, method)
	}), nil
}

// Register 自动读取已有远端连接负载。显式注入的 LoadFunc 优先。
func Register(b *app.Builder) { b.Add(di.Provide(factory{})) }

// Select 每次选址只读一次快照，不预占调用额度。
func (r *Router) Select(req Request) (Route, error) {
	return r.selectNode(&req, nil)
}

func (r *Router) selectNode(req *Request, exclude *registry.Target) (Route, error) {
	if req.Service == "" || req.Policy > Direct ||
		req.Policy == Direct && (req.Node.InstanceID == "" || req.Node.Generation == 0) {
		return Route{}, ErrInvalid
	}
	s, err := r.reg.Snapshot()
	if err != nil {
		return Route{}, err
	}
	if req.Policy != Balanced && req.Node.InstanceID != "" {
		if t, ok := s.Match(req.Service, req.Node); ok {
			if route, _, ready := r.candidate(s, t, req.Method, exclude); ready {
				return route, nil
			}
			// 已检查过的首选节点不再参与本轮抽样。
			exclude = &t
		}
		if req.Policy == Direct {
			return Route{}, ErrUnavailable
		}
	}
	return r.balanced(s, req, exclude)
}

func (r *Router) candidate(s registry.Snapshot, t registry.Target, method string, exclude *registry.Target) (Route, int64, bool) {
	if exclude != nil && t.MachineID == exclude.MachineID {
		return Route{}, 0, false
	}
	route := Route{Target: t, Local: t.MachineID == s.LocalID()}
	if r.load == nil {
		return route, 0, true
	}
	n, ok := r.load(route, method)
	return route, n, ok
}

func (r *Router) balanced(s registry.Snapshot, req *Request, exclude *registry.Target) (Route, error) {
	n := s.Count(req.Service)
	if n == 0 {
		return Route{}, ErrUnavailable
	}
	// 从随机起点循环遍历，把随机一个非零偏移换到第二位。
	// 常态只读两项，即使大量节点不可用也不会重复探测。
	start, swap := 0, 0
	if n > 1 {
		start, swap = rand.IntN(n), 1+rand.IntN(n-1)
	}
	var best Route
	var load int64
	found := false
	for i := 0; i < n; i++ {
		offset := i
		if i == 1 {
			offset = swap
		} else if i == swap && i != 0 {
			offset = 1
		}
		index := start + offset
		if index >= n {
			index -= n
		}
		t, _ := s.At(req.Service, index)
		route, active, ok := r.candidate(s, t, req.Method, exclude)
		if !ok {
			continue
		}
		// 本地少计一个在途请求，同分时仍优先本地。
		if route.Local {
			active--
		}
		if !found {
			best, load, found = route, active, true
			continue
		}
		if active < load || active == load && route.Local {
			return route, nil
		}
		return best, nil
	}
	if !found {
		return Route{}, ErrUnavailable
	}
	return best, nil
}

// Do 用原上下文执行一次分发。回调应直接返回本次 RPC 的错误。
// 只有业务明确允许且可以确认尚未发送时，才重新读取快照并换一次节点。
func (r *Router) Do(ctx context.Context, req Request, invoke func(context.Context, Route) error) (Route, error) {
	if err := ctx.Err(); err != nil {
		return Route{}, err
	}
	route, err := r.Select(req)
	if err != nil {
		return Route{}, err
	}
	if cause := ctx.Err(); cause != nil {
		return Route{}, cause
	}
	err = invoke(ctx, route)
	if err == nil || !req.Retry || req.Policy == Direct || route.Local || !rpc.CanReroute(err) {
		return route, err
	}
	if cause := ctx.Err(); cause != nil {
		return route, cause
	}
	req.Policy = Balanced
	next, pickErr := r.selectNode(&req, &route.Target)
	if cause := ctx.Err(); cause != nil {
		return route, cause
	}
	if pickErr != nil {
		return route, err
	}
	return next, invoke(ctx, next)
}
