package actor

import (
	"context"
	"errors"

	"github.com/mimis-s/mote/framework/uid"
)

// MaxDepth 包含根调用，和 RPC 元数据的调用栈上限一致。
const MaxDepth = 16

var (
	ErrInvalidRequest = errors.New("actor: invalid request")
	ErrInactive       = errors.New("actor: context is inactive or in use")
	ErrReentrant      = errors.New("actor: target is already on the active stack")
	ErrDepth          = errors.New("actor: call depth exceeded")
	ErrNotMember      = errors.New("actor: target is not an active group member")
	ErrActorType      = errors.New("actor: unexpected actor type")
)

// Request 由已经取得执行权的入口提供。Members 只包含同组已激活实例，执行期间只读。
// Run 不负责组间调度，调用方必须保证同一组不会并发进入两个根请求。
type Request struct {
	Self      Ref         // 入口方法所属的 Actor。
	Caller    Ref         // 直接调用者，省略时使用 Origin。
	Origin    Ref         // 经过验证的入口身份。
	RequestID int64       // 调用树共享编号，零值由 UID 组件分配。
	CallID    int64       // 上游传入的本次调用编号，零值表示按需生成。
	Members   map[Ref]any // 由执行组持有的实例表，成员身份按完整 Ref 匹配。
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
	if err != nil {
		return out, err
	}
	dst, ok := member.(T)
	if !ok {
		return out, ErrActorType
	}

	child = c.exec.push(c.parent, target, 0)
	if child.exec == nil {
		return out, ErrInactive
	}
	return method(dst, child, in)
}
