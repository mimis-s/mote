package actor

import (
	"context"
	"time"

	"github.com/mimis-s/mote/framework/uid"
)

// ActorContext 供通用工具使用。业务方法直接接收 Context 值，避免逐层转成接口。
type ActorContext interface {
	context.Context
	Self() Ref
	Caller() Ref
	Origin() Ref
	RequestID() int64
	CallID() (int64, error)
}

var _ ActorContext = Context{}

// Context 是当前调用帧的值凭证。只允许在本次方法内同步操作 Actor。
// 标准上下文方法独立转发给请求上下文，不读取可能已经回收的调用帧。
type Context struct {
	parent context.Context // 入口传入的真实时间预算、取消信号和上下文值。
	exec   *execution      // 当前请求借用的执行环境。
	token  uint64          // 进入该帧时取得的令牌副本，出栈后永不复用。
}

func (c Context) Deadline() (time.Time, bool) { return c.parent.Deadline() }
func (c Context) Done() <-chan struct{}       { return c.parent.Done() }
func (c Context) Err() error                  { return c.parent.Err() }

type actorContextKey struct{}

func (c Context) Value(key any) any {
	// 即使业务用 WithTimeout 包装当前帧，也不能通过组入口重新排队。
	if key == (actorContextKey{}) {
		return true
	}
	return c.parent.Value(key)
}

// Self 返回当前 Actor。身份读取在调用帧失效或被占用时返回零值。
func (c Context) Self() Ref {
	if !c.claim() {
		return Ref{}
	}
	self := c.exec.current().self
	c.release()
	return self
}

// Caller 返回直接调用者，根帧返回入口提供的调用者。
func (c Context) Caller() Ref {
	if !c.claim() {
		return Ref{}
	}
	caller := c.exec.caller()
	c.release()
	return caller
}

// Origin 返回整棵调用树的入口身份。
func (c Context) Origin() Ref {
	if !c.claim() {
		return Ref{}
	}
	origin := c.exec.request.Origin
	c.release()
	return origin
}

// RequestID 返回整棵调用树共享的请求编号。
func (c Context) RequestID() int64 {
	if !c.claim() {
		return 0
	}
	id := c.exec.request.RequestID
	c.release()
	return id
}

// CallID 首次读取时发号，同一帧的所有值副本共享结果。失败时不缓存无效编号。
func (c Context) CallID() (int64, error) {
	if !c.claim() {
		return 0, ErrInactive
	}
	defer c.release()
	f := c.exec.current()
	if f.callID == 0 {
		id, err := uid.New()
		if err != nil {
			return 0, err
		}
		f.callID = int64(id)
	}
	return f.callID, nil
}
