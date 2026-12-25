// clock 包提供可独立快进、变速和暂停的游戏时间。
package clock

import (
	"errors"
	"sync"
	"sync/atomic"
	"time"
)

const (
	NormalRate int64 = 1000              // 倍率以千分比表示，1000 为正常速度。
	MaxRate          = 1000 * NormalRate // 最高支持 1000 倍速。
)

var (
	ErrRate     = errors.New("clock: rate out of range")
	ErrBackward = errors.New("clock: cannot advance by a negative duration")
)

// GameClock 由业务共享。返回 UTC 游戏时间，不用于网络超时、租约或发号。
type GameClock interface {
	Now() time.Time
	Unix() int64
	UnixMilli() int64
	Rate() int64
}

// Controller 只交给管理入口或测试代码，普通业务只注入 GameClock。
type Controller struct {
	mu    sync.Mutex            // 串行调整时间和倍率。
	state atomic.Pointer[state] // 已发布的不可变锚点，调整期间短暂置空。
}

type state struct {
	real   time.Time // 含单调时钟的本机采样时间。
	game   time.Time // 采样时的游戏时间，不携带真实单调时钟。
	rate   int64     // 当前倍率，零表示暂停。
	resume int64     // 暂停前最后一次非零倍率。
}

type view struct {
	c *Controller // 仅暴露读取方法，不能通过接口类型断言取得控制器。
}

// New 从当前系统时间开始，以正常速度运行。
func New() (GameClock, *Controller) {
	now := time.Now()
	return newClock(now, now.UTC(), NormalRate)
}

// NewPaused 从指定时刻暂停启动，适合无需真实等待的业务测试。
func NewPaused(start time.Time) (GameClock, *Controller) {
	return newClock(time.Now(), start.UTC(), 0)
}

func newClock(real, game time.Time, rate int64) (GameClock, *Controller) {
	c := new(Controller)
	c.state.Store(&state{real: real, game: game, rate: rate, resume: NormalRate})
	return view{c}, c
}

// 先采样再读快照。若采样期间完成了调速，最早只能读到新锚点。
func (v view) Now() time.Time {
	now := time.Now()
	return v.load().at(now)
}

func (v view) Unix() int64      { return v.Now().Unix() }
func (v view) UnixMilli() int64 { return v.Now().UnixMilli() }
func (v view) Rate() int64      { return v.load().rate }

func (v view) load() *state {
	if s := v.c.state.Load(); s != nil {
		return s
	}
	// 仅当读取恰好撞上锚点切换时等待，避免旧倍率把时间算到暂停点之后。
	v.c.mu.Lock()
	defer v.c.mu.Unlock()
	return v.c.state.Load()
}

func (s *state) at(now time.Time) time.Time {
	elapsed := now.Sub(s.real)
	if s.rate == 0 || elapsed <= 0 {
		return s.game
	}
	if s.rate == NormalRate {
		return s.game.Add(elapsed)
	}
	// 整秒乘千分比得到游戏毫秒，余下的纳秒单独缩放。
	// 分开构造秒和纳秒，避免长期高速运行时超过 time.Duration 上限。
	ms := int64(elapsed/time.Second) * s.rate
	ns := int64(elapsed%time.Second) * s.rate / NormalRate
	return time.Unix(s.game.Unix()+ms/1000,
		int64(s.game.Nanosecond())+ms%1000*int64(time.Millisecond)+ns).UTC()
}

// Advance 立即向前推进指定的游戏时长，不受倍率影响，暂停时也可使用。
func (c *Controller) Advance(d time.Duration) error {
	if d < 0 {
		return ErrBackward
	}
	if d > 0 {
		c.mu.Lock()
		defer c.mu.Unlock()
		c.rebase(d, c.state.Load().rate)
	}
	return nil
}

// SetRate 从当前游戏时间开始按新倍率运行。设为零等同于 Pause。
func (c *Controller) SetRate(rate int64) error {
	if rate < 0 || rate > MaxRate {
		return ErrRate
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.state.Load().rate != rate {
		c.rebase(0, rate)
	}
	return nil
}

// Pause 冻结游戏时间，重复暂停保留原倍率。
func (c *Controller) Pause() { _ = c.SetRate(0) }

// Resume 恢复暂停前的倍率。初始暂停的时钟默认恢复到正常速度。
func (c *Controller) Resume() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if s := c.state.Load(); s.rate == 0 {
		c.rebase(0, s.resume)
	}
}

// 调用方持锁。先封住旧锚点，再按旧倍率结算至切换时刻，最后发布新快照。
func (c *Controller) rebase(d time.Duration, rate int64) {
	old := c.state.Swap(nil)
	now := time.Now()
	next := &state{real: now, game: old.at(now).Add(d), rate: rate, resume: old.resume}
	if rate != 0 {
		next.resume = rate
	}
	c.state.Store(next)
}
