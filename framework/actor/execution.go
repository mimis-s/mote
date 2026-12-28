package actor

import (
	"context"
	"sync"
	"sync/atomic"
)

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
}

var executions = sync.Pool{New: func() any { return new(execution) }}

// begin 和 finish 配对管理根请求。只有已清理且仍有可用令牌的环境才能入池。
func begin(parent context.Context, req *Request, group *ExecutionGroup, previous *execution) Context {
	e := executions.Get().(*execution)
	e.request = *req
	e.group, e.previous = group, previous
	if previous != nil {
		e.base = previous.base + previous.depth
	}
	return e.push(parent, req.Self, req.CallID)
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

// lookup 只检查活跃路径。已返回的兄弟调用不会阻止同一个 Actor 再次进入。
func (e *execution) lookup(target Ref) (any, error) {
	if e.base+e.depth == MaxDepth {
		return nil, ErrDepth
	}
	for i := 0; i < e.depth; i++ {
		ref := e.frames[i].self
		if ref.ID == target.ID && ref.Kind == target.Kind {
			return nil, ErrReentrant
		}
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

func (e *execution) push(parent context.Context, target Ref, callID int64) Context {
	if e.sequence == lastToken {
		return Context{}
	}
	e.frames[e.depth] = frame{self: target, callID: callID}
	e.depth++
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
	e.depth--
	e.frames[e.depth] = frame{}
	return e.active.CompareAndSwap(busy, previous)
}
