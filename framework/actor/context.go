package actor

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/mimis-s/mote/framework/event"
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
	// 标准上下文包装后仍需校验当前帧，不能提前捕获发布函数。
	if key == (event.PublisherKey{}) {
		return c.EventPublisher()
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

const (
	busy      uint64 = 0           // 操作调用栈期间独占，池中空闲对象也保持此状态。
	retired   uint64 = ^uint64(0)  // 异常退出后永久隔离，禁止恢复执行权。
	lastToken        = retired - 1 // 耗尽后淘汰整个对象，令牌不能回绕。
)

type frame struct {
	self   Ref   // 压栈时写入的目标身份。
	callID int64 // 当前调用已取得的全局编号。
}

// execution 的令牌序列与对象同寿命。其余数据只在一次根请求内有效。
type execution struct {
	active   atomic.Uint64   // 当前有效令牌，只有取得执行权才能访问其余字段。
	sequence uint64          // 归还对象池时保留，防止旧 Context 在新请求中重新生效。
	request  Request         // 只读的入口信息，退出时解除对成员表的引用。
	group    *ExecutionGroup // 所属执行组，底层 Run 不绑定组。
	previous *execution      // 跨组同步调用期间挂起的上游，返回前保持独占。
	base     int             // 上游尚未退出的帧数，跨组共用深度预算。
	frames   [MaxDepth]frame // 兄弟调用复用同一槽位。
	depth    int             // 当前活跃路径的长度，包含根帧。
	eventAt  int             // 最外层订阅者的深度，非零时整条子调用链只能在组内执行。
}

var executions = sync.Pool{New: func() any { return new(execution) }}

// begin 和 finish 配对管理根请求。只有已清理且仍有可用令牌的环境才能入池。
func begin(parent context.Context, req *Request, group *ExecutionGroup, previous *execution) Context {
	e := executions.Get().(*execution)
	e.request = *req
	e.group, e.previous = group, previous
	e.base = len(req.stack)
	if previous != nil {
		e.base = previous.base + previous.depth
	}
	return e.push(parent, req.Self, req.CallID, false)
}

func (c Context) finish() bool {
	if !c.pop(busy) {
		return false
	}
	e := c.exec
	e.request = Request{}
	e.group, e.previous, e.base = nil, nil, 0
	if e.sequence < lastToken {
		executions.Put(e)
	}
	return true
}

// claim 必须先于所有可复用字段的读取。挂起的父帧和过期凭证都无法取得执行权。
func (c Context) claim() bool {
	return c.exec != nil && c.exec.active.CompareAndSwap(c.token, busy)
}

// release 只从独占状态恢复令牌，不覆盖异常退出时的隔离标记。
func (c Context) release() bool { return c.exec.active.CompareAndSwap(busy, c.token) }

// checkTarget 在挂起父帧后检查逻辑身份，祖先执行环境在子调用结束前保持独占。
func (e *execution) checkTarget(target Ref) error {
	if e.base+e.depth >= MaxDepth {
		return ErrDepth
	}
	for p := e; p != nil; p = p.previous {
		for i := 0; i < p.depth; i++ {
			ref := p.frames[i].self
			if ref.ID == target.ID && ref.Kind == target.Kind {
				return ErrReentrant
			}
		}
		for _, ref := range p.request.stack {
			if ref == target {
				return ErrReentrant
			}
		}
	}
	return nil
}

// lookup 只检查活跃路径。已返回的兄弟调用不会阻止同一个 Actor 再次进入。
func (e *execution) lookup(target Ref) (any, error) {
	if err := e.checkTarget(target); err != nil {
		return nil, err
	}
	member, ok := e.request.Members[target]
	if !ok {
		return nil, ErrNotMember
	}
	return member, nil
}

func (e *execution) current() *frame { return &e.frames[e.depth-1] }

func (e *execution) caller() Ref {
	if e.depth == 1 {
		return e.request.Caller
	}
	return e.frames[e.depth-2].self
}

func (e *execution) push(parent context.Context, target Ref, callID int64, event bool) Context {
	if e.sequence == lastToken {
		return Context{}
	}
	e.frames[e.depth] = frame{self: target, callID: callID}
	e.depth++
	if event && e.eventAt == 0 {
		e.eventAt = e.depth
	}
	e.sequence++
	child := Context{parent: parent, exec: e, token: e.sequence}
	// 异常退出的父调用可能已经隔离该环境，不能再次激活。
	if !child.release() {
		return Context{}
	}
	return child
}

func (c Context) pop(previous uint64) bool {
	if !c.claim() {
		// 父方法在子调用未返回时退出。不能等待或重置仍被使用的栈，也不能归还对象池。
		c.exec.active.Store(retired)
		return false
	}
	e := c.exec
	if e.depth == e.eventAt {
		e.eventAt = 0
	}
	e.depth--
	e.frames[e.depth] = frame{}
	return e.active.CompareAndSwap(busy, previous)
}
