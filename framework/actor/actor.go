// Package actor 管理节点内的 Actor 实例、执行组和同步调用，支持本地与跨节点分发。
package actor

import (
	"context"
	"errors"
	"fmt"

	"github.com/mimis-s/mote/framework/tracing"
	"github.com/mimis-s/mote/framework/uid"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// MaxDepth 包含根调用，和 RPC 元数据的调用栈上限一致。
const MaxDepth = 16

// 调用、准入和生命周期错误。ErrMailboxFull 也可以通过 errors.Is(err, ErrBusy) 判断。
var (
	ErrInvalidRequest = errors.New("actor: invalid request")
	ErrInactive       = errors.New("actor: context is inactive or in use")
	ErrReentrant      = errors.New("actor: target is already on the active stack")
	ErrDepth          = errors.New("actor: call depth exceeded")
	ErrNotMember      = errors.New("actor: target is not an active group member")
	ErrActorType      = errors.New("actor: unexpected actor type")

	ErrBusy        = errors.New("actor: group or service busy")
	ErrMailboxFull = fmt.Errorf("%w: mailbox full", ErrBusy)
	ErrClosed      = errors.New("actor: group draining or closed")
	ErrForbidden   = errors.New("actor: forbidden group call")
	ErrPanic       = errors.New("actor: handler panicked")

	ErrNotFound = errors.New("actor: unknown kind or inactive instance")
	ErrExists   = errors.New("actor: group already exists")
)

// Ref 按值标识一个 Actor，创建引用不激活实例，也不绑定节点或连接。
type Ref struct {
	Kind string // Protobuf 服务全名。
	ID   int64  // 业务实例编号，同一角色的不同 Actor 可以共用编号。
}

// Valid 在入口校验逻辑身份。是否有权调用该实例由执行组决定。
func (r Ref) Valid() bool {
	return r.ID > 0 && protoreflect.FullName(r.Kind).IsValid()
}

// TypedRef 供强类型引用嵌入。K 的零值提供固定的服务全名，实例只保存编号。
type TypedRef[K interface{ ActorKind() string }] int64

// Ref 展开为可比较的通用引用。
func (r TypedRef[K]) Ref() Ref {
	var kind K
	return Ref{Kind: kind.ActorKind(), ID: int64(r)}
}

// Handler 仅在执行组持有执行权时同步调用，不得保存实例或上下文。
type Handler func(instance any, ctx Context) error

// Request 由已经取得执行权的入口提供。Members 只包含同组已激活实例，执行期间只读。
// Run 不负责组间调度，调用方必须保证同一组不会并发进入两个根请求。
type Request struct {
	Self      Ref         // 入口方法所属的 Actor。
	Caller    Ref         // 直接调用者，省略时使用 Origin。
	Origin    Ref         // 经过验证的入口身份。
	RequestID int64       // 调用树共享编号，零值由 UID 组件分配。
	CallID    int64       // 上游传入的本次调用编号，零值表示按需生成。
	Members   map[Ref]any // 由执行组持有的实例表，成员身份按完整 Ref 匹配。
	stack     []Ref       // 已校验的远端祖先，仅跨进程入口设置。
}

// Run 执行一次根请求。退出时清理执行环境，业务错误和 panic 交由调用方处理。
func Run(parent context.Context, req Request, handle func(Context) error) (err error) {
	if parent == nil || handle == nil {
		return ErrInvalidRequest
	}
	if err := req.prepare(parent); err != nil {
		return err
	}
	return run(parent, &req, handle, nil, nil)
}

func run(parent context.Context, req *Request, handle func(Context) error, group *ExecutionGroup, previous *execution) (err error) {
	root := begin(parent, req, group, previous)
	defer func() {
		if !root.finish() {
			err = ErrInactive
		}
	}()
	return handle(root)
}

// prepare 在借用执行环境前校验入口、补全调用者并按需分配请求编号。
func (r *Request) prepare(parent context.Context) error {
	if !r.Self.Valid() || !r.Origin.Valid() || r.RequestID < 0 || r.CallID < 0 {
		return ErrInvalidRequest
	}
	if r.Caller == (Ref{}) {
		r.Caller = r.Origin
	} else if !r.Caller.Valid() {
		return ErrInvalidRequest
	}
	if err := parent.Err(); err != nil {
		return err
	}
	if r.RequestID == 0 {
		id, err := uid.New()
		if err != nil {
			return err
		}
		r.RequestID = int64(id)
	}
	return nil
}

// Call 在当前协程调用同组成员的方法表达式，T 为实例类型，In 和 Out 为业务参数和结果。
// 只有当前帧可以发起调用。目标返回、报错或 panic 时都恢复父帧。
func Call[T, In, Out any](c Context, target Ref, method func(T, Context, In) (Out, error), in In) (out Out, err error) {
	return call(c, target, method, in, nil, false)
}

// 只有成员查找未命中才允许跨组，业务方法返回的任何错误都直接交给调用者。
func call[T, In, Out any](c Context, target Ref, method func(T, Context, In) (Out, error), in In, missing func() (Out, error), event bool) (out Out, err error) {
	if !c.claim() {
		return out, ErrInactive
	}
	var child Context
	defer func() {
		if child.exec == nil {
			// 准入失败，没有子帧，只需归还当前帧的执行权。
			c.release()
		} else if !child.pop(c.token) {
			err = ErrInactive
		}
	}()

	if err = c.Err(); err != nil {
		return out, err
	}
	if method == nil || !target.Valid() {
		return out, ErrInvalidRequest
	}
	member, err := c.exec.lookup(target)
	if err == ErrNotMember && missing != nil {
		return missing()
	}
	if err != nil {
		return out, err
	}
	dst, ok := member.(T)
	if !ok {
		return out, ErrActorType
	}

	child = c.exec.push(c.parent, target, 0, event)
	if child.exec == nil {
		return out, ErrInactive
	}
	if g := child.exec.group; g.traceMember(event) && tracing.ShouldStart(child.parent) {
		d := g.service.spans[target.Kind]
		name := d.call
		if event {
			name = d.event
		}
		parent, span := d.start(child.parent, g.service.runtime.tracer, name)
		child.parent = parent
		defer func() {
			if p := recover(); p != nil {
				tracing.Finish(span, ErrPanic)
				panic(p)
			}
			tracing.Finish(span, err)
		}()
	}
	return method(dst, child, in)
}
