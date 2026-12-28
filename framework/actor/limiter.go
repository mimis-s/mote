package actor

import (
	"errors"
	"sync/atomic"

	"github.com/mimis-s/mote/framework/config"
	"github.com/mimis-s/mote/framework/di"
)

// Limits 只约束一个服务作用域。控制任务还可以使用独立的保留额度。
type Limits struct {
	Concurrency int `yaml:"concurrency"` // 普通执行名额，包含正在等待下游返回的组。
	Control     int `yaml:"control"`     // 额外预留的控制执行名额和控制等待位置。
	Pending     int `yaml:"pending"`     // 全部邮箱合计的普通等待上限，不含执行中的请求。
}

func DefaultLimits() Limits {
	return Limits{Concurrency: 256, Control: 8, Pending: 4096}
}

func (v Limits) Validate() error {
	if v.Concurrency < 1 || v.Control < 1 || v.Pending < 1 || v.Pending > int(^uint(0)>>1)-v.Control {
		return errors.New("actor: invalid service limits")
	}
	return nil
}

// Limiter 在同一服务的所有执行组间共享。只尝试准入，绝不挂起协程等额度。
type Limiter struct {
	limits   atomic.Pointer[Limits] // 手动构造时的只读快照。
	live     *config.Live[Limits]   // 服务配置订阅，关闭后停止准入。
	active   atomic.Int64           // 已占用的普通名额。
	reserved atomic.Int64           // 正在使用控制预留的消费者或直接调用。
	pending  atomic.Int64           // 所有环形队列中的消息总数。
	rejected atomic.Uint64          // 并发或总积压超限次数。
}

func NewLimiter(v Limits) (*Limiter, error) {
	l := new(Limiter)
	if err := l.SetLimits(v); err != nil {
		return nil, err
	}
	return l, nil
}

// LimitSection 用 di.ScopeProvide 登记。不同服务可以选择不同的顶层 YAML 段。
type LimitSection string

func (s LimitSection) Constructor(file di.Optional[*config.Config]) (*Limiter, error) {
	live, err := config.Section[Limits](s).WithDefaults(file.Value, DefaultLimits)
	if err != nil {
		return nil, err
	}
	return &Limiter{live: live}, nil
}

func (l *Limiter) current() *Limits {
	if l.live != nil {
		return l.live.Get()
	}
	return l.limits.Load()
}

// SetLimits 用于手动构造的限制器。缩容只阻止新申请，不撤销在途名额。
func (l *Limiter) SetLimits(v Limits) error {
	if l.live != nil {
		return errors.New("actor: update service limits through configuration")
	}
	if err := v.Validate(); err != nil {
		return err
	}
	l.limits.Store(&v)
	return nil
}

// Close 随服务作用域释放配置订阅。执行组应先完成排空。
func (l *Limiter) Close() error {
	if l.live != nil {
		return l.live.Close()
	}
	l.limits.Store(nil)
	return nil
}

func tryTake(counter *atomic.Int64, max int) bool {
	for {
		n := counter.Load()
		if n >= int64(max) {
			return false
		}
		if counter.CompareAndSwap(n, n+1) {
			return true
		}
	}
}

// acquire 返回占用的计数器，交还时无需重新读取配置。
func (l *Limiter) acquire(control bool) *atomic.Int64 {
	if v := l.current(); v != nil {
		if tryTake(&l.active, v.Concurrency) {
			return &l.active
		}
		if control && tryTake(&l.reserved, v.Control) {
			return &l.reserved
		}
	}
	l.rejected.Add(1)
	return nil
}

func (l *Limiter) enqueue(control bool) bool {
	if v := l.current(); v != nil {
		max := v.Pending
		if control {
			max += v.Control
		}
		if tryTake(&l.pending, max) {
			return true
		}
	}
	l.rejected.Add(1)
	return false
}

// LimiterStats 是服务级监控快照，各计数独立读取。
type LimiterStats struct {
	Limits   Limits // 本次读取的上限，已关闭时为零。
	Active   int64  // 普通执行名额占用量。
	Reserved int64  // 控制执行名额占用量。
	Pending  int64  // 等待出队的消息数。
	Rejected uint64 // 因服务额度不足而拒绝的次数。
}

func (l *Limiter) Stats() LimiterStats {
	s := LimiterStats{Active: l.active.Load(), Reserved: l.reserved.Load(), Pending: l.pending.Load(), Rejected: l.rejected.Load()}
	if v := l.current(); v != nil {
		s.Limits = *v
	}
	return s
}
