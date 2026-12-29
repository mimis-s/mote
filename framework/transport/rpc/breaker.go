package rpc

import (
	"math/rand/v2"
	"sync"
	"time"

	"github.com/mimis-s/mote/framework/config"
	"github.com/mimis-s/mote/framework/tracing"
)

// State 表示一个目标节点下某个方法的熔断状态。
type State uint8

const (
	Closed State = iota
	Open
	HalfOpen
)

// Policy 的零值使用默认策略。所有回调均须并发安全且快速返回。
type Policy struct {
	Tracer        tracing.Provider                              // 可选的节点级 OpenTelemetry 追踪器。
	Live          *config.Live[Config]                          // 节点共享配置，显式指定的非零参数优先。
	Connections   int                                           // 同一节点复用的连接数，默认一条。所有连接共享并发额度和熔断状态。
	MaxInFlight   int                                           // 同一目标节点允许的并发一元调用数，默认 256。
	Timeout       time.Duration                                 // 一元调用的最长等待时间，默认 3 秒。
	KeyFunc       func(method string) string                    // 在节点代次内划分故障范围，默认方法全名。
	ShouldTrip    func(error) bool                              // 自定义远端错误中哪些属于传输故障。
	OnStateChange func(key string, from, to State, cause error) // 状态变化后在锁外通知。
	Observe       func(Result)                                  // 每次一元调用或长流结束时通知，包括本地拒绝。
}

type sample struct {
	second int64 // 该桶在单调时钟上的时间片序号。
	total  int   // 有效样本。
	failed int   // 传输故障数。
}

type breaker struct {
	mu          sync.Mutex                        // 保护窗口和探测状态。
	key         string                            // 当前节点内的隔离键。
	change      func(string, State, State, error) // 在锁外通知观察者。
	state       State                             // 当前状态。
	epoch       uint64                            // 状态变化时推进，隔离迟到结果。
	live        *config.Live[Config]              // 结算时读取最新策略。
	window      [10]sample                        // 最近十个等长时间桶。
	width       time.Duration                     // 当前窗口中一个时间桶的跨度。
	consecutive int                               // 连续故障次数。
	probing     bool                              // 半开时最多一个请求或一条流。
	successes   int                               // 半开期间成功的探测次数。
	retryAt     time.Time                         // 下次允许探测的时刻。
	cooldown    time.Duration                     // 连续探测失败时指数退避。
	changes     uint64                            // 状态切换次数。
}

var clockStart = time.Now()

func (b *breaker) acquire(now time.Time) (uint64, bool) {
	b.mu.Lock()
	if b.state == Closed {
		epoch := b.epoch
		b.mu.Unlock()
		return epoch, true
	}
	if b.probing || now.Before(b.retryAt) {
		b.mu.Unlock()
		return 0, false
	}
	changed := b.state == Open
	if changed {
		b.state = HalfOpen
		b.epoch++
		b.changes++
	}
	b.probing = true
	epoch := b.epoch
	b.mu.Unlock()
	if changed && b.change != nil {
		b.change(b.key, Open, HalfOpen, nil)
	}
	return epoch, true
}

type outcome uint8

const (
	ignored outcome = iota
	healthy
	fault
)

// record 仅接纳同一熔断周期的结果。流探测在达到恢复阈值前持续占有探测名额。
func (b *breaker) record(epoch uint64, now time.Time, result outcome, cause error, keepStream bool) uint64 {
	b.mu.Lock()
	if epoch != b.epoch {
		b.mu.Unlock()
		return epoch
	}
	old := b.state
	cfg := &current(b.live).Breaker
	switch old {
	case Closed:
		if result != ignored && b.add(now, result == fault, cfg) {
			b.state = Open
			b.cooldown = cfg.Cooldown
		}
	case HalfOpen:
		b.probing = keepStream && result == healthy
		switch result {
		case fault:
			b.state = Open
			// 先限制增量，避免大时长翻倍时溢出。
			b.cooldown = max(cfg.Cooldown, b.cooldown+min(b.cooldown, cfg.MaxCooldown-b.cooldown))
		case healthy:
			b.successes++
			if b.successes >= cfg.RecoverySuccesses {
				b.state = Closed
				b.window = [10]sample{}
				b.consecutive = 0
			}
		}
	}
	next := b.state
	if old != next {
		b.epoch++
		b.changes++
		b.probing = false
		b.successes = 0
		if next == Open {
			b.retryAt = now.Add(b.cooldown + time.Duration(rand.Int64N(int64(200*time.Millisecond))))
		}
	}
	current := b.epoch
	b.mu.Unlock()
	if old != next && b.change != nil {
		b.change(b.key, old, next, cause)
	}
	return current
}

func (b *breaker) add(now time.Time, failed bool, cfg *BreakerConfig) bool {
	width := cfg.Window / time.Duration(len(b.window))
	if width != b.width {
		b.width = width
		b.window = [10]sample{}
	}
	sec := int64(now.Sub(clockStart) / width)
	s := &b.window[sec%10]
	if s.second != sec {
		*s = sample{second: sec}
	}
	s.total++
	if failed {
		s.failed++
		b.consecutive++
	} else {
		b.consecutive = 0
	}
	if b.consecutive >= cfg.ConsecutiveFailures {
		return true
	}
	var total, failures int
	for _, bucket := range b.window {
		if sec-bucket.second < 10 {
			total += bucket.total
			failures += bucket.failed
		}
	}
	return total >= cfg.MinRequests && float64(failures)/float64(total) >= cfg.FailureRate
}
