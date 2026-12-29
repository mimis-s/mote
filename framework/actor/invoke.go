package actor

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/mimis-s/mote/framework/registry"
	"github.com/mimis-s/mote/framework/router"
	"github.com/mimis-s/mote/framework/transport/rpc"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// Invoke 供强类型引用调用。local 是业务方法表达式，remote 使用标准 gRPC 客户端。
// 同组直接压栈，跨组由 Runtime 管理亲和记录。路由结果只供框架内部观测。
// 请求只读，调用方和目标均不得在调用结束后继续使用其他执行组持有的可变数据。
func Invoke[T, In, Out any](c Context, target Ref, req router.Request, in In,
	local func(T, Context, In) (Out, error),
	remote func(context.Context, grpc.ClientConnInterface, In) (Out, error),
) (out Out, route router.Route, err error) {
	// 同组分支不构造可能进入邮箱的回调，保留原有的零分配路径。
	route.Local = true
	out, err = call(c, target, local, in, func() (Out, error) {
		result, picked, cause := invokeGroup(c, target, req, in, local, remote)
		route = picked
		return result, cause
	}, false)
	// 与一元 gRPC 保持一致，错误时不向调用方交付部分结果。
	if err != nil {
		var zero Out
		return zero, route, err
	}
	return out, route, nil
}

func invokeGroup[T, In, Out any](c Context, target Ref, req router.Request, in In,
	local func(T, Context, In) (Out, error),
	remote func(context.Context, grpc.ClientConnInterface, In) (Out, error),
) (out Out, route router.Route, err error) {
	g := c.exec.group
	if g == nil || g.service == nil || c.exec.eventAt != 0 {
		return out, route, ErrForbidden
	}
	r := g.service.runtime
	if r.router == nil || (req.Method != "" && !validMethod(target.Kind, req.Method)) {
		return out, route, ErrInvalidRequest
	}
	// 生成代码只提供方法路径，服务归属以本节点声明为准。
	if req.Service != "" {
		info, ok := r.LookupRoute(target.Kind)
		if !ok || info.Service != req.Service {
			return out, route, ErrInvalidRequest
		}
	}
	route, err = r.route(c, target, req, func(instance any, child Context) error {
		dst, ok := instance.(T)
		if !ok {
			return ErrActorType
		}
		result, cause := local(dst, child, in)
		out = result
		return cause
	}, func(ctx context.Context, node registry.Target) error {
		if r.clients == nil || remote == nil || req.Method == "" {
			return ErrInvalidRequest
		}
		client, cause := r.clients.Get(ctx, node)
		if cause != nil {
			return cause
		}
		result, cause := remote(ctx, client.Conn(), in)
		if cause == nil {
			out = result
		}
		// Router 需要检查这次投递的原始错误，不能提前包装或转换。
		return cause
	})
	if err != nil && !route.Local {
		err = actorError(err)
	}
	return out, route, err
}

// Method 必须属于目标 Kind，否则本地类型和远端服务会出现歧义。
func validMethod(kind, method string) bool {
	path, absolute := strings.CutPrefix(method, "/")
	service, name, ok := strings.Cut(path, "/")
	return absolute && ok && service == kind && protoreflect.Name(name).IsValid()
}

// Receive 将已经鉴权的一元 RPC 交给本地运行时。from 必须来自受信身份，kind 由服务端固定。
// 仅在尚未进入业务方法时标记未执行，业务返回的同名错误不允许触发重放。
func Receive[T, In, Out any](r *Runtime, ctx context.Context, from Role, kind string, in In,
	method func(T, Context, In) (Out, error),
) (out Out, err error) {
	if r == nil || method == nil {
		return out, rpcError(ErrInvalidRequest, false)
	}
	entered := false
	err = r.Receive(ctx, from, kind, func(instance any, c Context) error {
		dst, ok := instance.(T)
		if !ok {
			return ErrActorType
		}
		entered = true
		result, cause := method(dst, c, in)
		out = result
		return cause
	})
	if err != nil {
		err = rpcError(err, entered)
	}
	return out, err
}

// 仅转换带有 Actor 标记的状态，普通业务错误可使用相同的 gRPC 状态码。
const actorDomain = "actor.mote"

var actorErrors = [...]struct {
	err    error      // 可供 errors.Is 判断的框架错误。
	code   codes.Code // 传输层状态码。
	reason string     // 跨版本稳定的错误名称。
}{
	{ErrMailboxFull, codes.ResourceExhausted, "MAILBOX_FULL"},
	{ErrBusy, codes.ResourceExhausted, "BUSY"},
	{ErrNotFound, codes.NotFound, "NOT_FOUND"},
	{ErrForbidden, codes.PermissionDenied, "FORBIDDEN"},
	{ErrReentrant, codes.FailedPrecondition, "REENTRANT"},
	{ErrDepth, codes.FailedPrecondition, "DEPTH"},
	{ErrClosed, codes.Unavailable, "CLOSED"},
	{ErrInvalidRequest, codes.InvalidArgument, "INVALID_REQUEST"},
	{ErrInactive, codes.FailedPrecondition, "INACTIVE"},
	{ErrNotMember, codes.FailedPrecondition, "NOT_MEMBER"},
	{ErrActorType, codes.Internal, "ACTOR_TYPE"},
	{ErrExists, codes.AlreadyExists, "EXISTS"},
	{ErrPanic, codes.Internal, "PANIC"},
}

func rpcError(err error, entered bool) error {
	for _, item := range actorErrors {
		if !errors.Is(err, item.err) {
			continue
		}
		// 只发稳定的框架消息，避免泄露 panic 栈和内部依赖信息。
		st := status.New(item.code, item.err.Error())
		if !entered {
			st = status.Convert(rpc.Reject(item.code, item.err.Error()))
		}
		marked, cause := st.WithDetails(&errdetails.ErrorInfo{Domain: actorDomain, Reason: item.reason})
		if cause != nil {
			return st.Err()
		}
		return marked.Err()
	}
	if entered {
		return rpc.AfterDispatch(err)
	}
	return err
}

func actorError(err error) error {
	st, ok := status.FromError(err)
	if !ok || st == nil {
		return err
	}
	for _, detail := range st.Details() {
		info, ok := detail.(*errdetails.ErrorInfo)
		if !ok || info.Domain != actorDomain {
			continue
		}
		for _, item := range actorErrors {
			if info.Reason == item.reason && st.Code() == item.code {
				return fmt.Errorf("%w: %w", item.err, err)
			}
		}
	}
	return err
}
