package registry

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"time"

	"github.com/mimis-s/mote/framework/uid"
)

var errReserve = errors.New("registry: reserve time window")

// reserve 提前预留两个租期的刻度，剩余不足一个租期才扩展。
// 持久层必须原子拒绝重叠。扩展失败时继续使用已确认窗口，绝不去掉边界。
func (r *Registry) reserve(ctx context.Context, l *uid.Lease, now time.Time) error {
	if r.store == nil {
		return nil
	}
	current := r.anchor.Add(now.Sub(r.anchor))
	ms := current.UnixMilli() - uid.EpochMillis
	tick := ms / uid.Tick.Milliseconds()
	if ms < 0 || tick >= uid.TickLimit {
		return uid.ErrTime
	}
	count := r.cfg.LeaseTTL.Milliseconds()/uid.Tick.Milliseconds() + 1
	if l.EndTick == uid.TickLimit || l.EndTick-tick >= count {
		return nil
	}
	start := l.EndTick
	if start == 0 {
		start = tick
	}
	end := min(tick+2*count, int64(uid.TickLimit))
	err := r.store.Reserve(ctx, l.MachineID, start, end)
	r.stats.mu.Lock()
	if err != nil {
		r.stats.totals.WindowErrors++
	} else {
		r.stats.totals.WindowReservations++
	}
	r.stats.mu.Unlock()
	if err != nil {
		return fmt.Errorf("%w: %w", errReserve, err)
	}
	if l.EndTick == 0 {
		l.StartTick = start
	}
	l.EndTick = end
	return nil
}

func (r *Registry) maintain(ctx context.Context) {
	defer r.wg.Done()
	wait := r.cfg.RenewInterval
	// K8s 每次心跳都会广播给全部观察者。首次提前错峰，之后仍按固定周期续租。
	if r.remote != nil && r.cfg.Backend == "kubernetes" {
		wait -= rand.N(wait / 2)
	}
	for {
		old := r.lease.Load()
		if old == nil {
			return
		}
		timer := time.NewTimer(min(wait, time.Until(old.Deadline)))
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
		if ctx.Err() != nil || r.lease.Load() != old {
			return
		}
		err := r.renew(ctx, old)
		if err == nil {
			wait = r.cfg.RenewInterval
			continue
		}
		if errors.Is(err, ErrLost) || !time.Now().Before(old.Deadline) {
			r.revoke(err)
			return
		}
		// 瞬时错误不延长授权，在旧的安全截止时间内重试。
		wait = min(r.cfg.RenewInterval, time.Second)
	}
}

// renew 在请求发出前取时间。延迟响应和已经失效的旧快照都不能重新启用发号器。
func (r *Registry) renew(ctx context.Context, old *uid.Lease) (err error) {
	start := time.Now()
	defer func() {
		// 正常停服取消的续租不计入故障。
		if ctx.Err() == nil || err == nil {
			r.recordRenew(start, err)
		}
	}()
	if !start.Before(old.Deadline) {
		return ErrLost
	}
	attempt, cancel := context.WithTimeout(ctx, min(time.Until(old.Deadline), r.cfg.RenewInterval))
	defer cancel()
	next := *old
	if err := r.reserve(attempt, &next, start); err != nil {
		return err
	}
	if r.remote != nil {
		if err := r.remote.renew(attempt, r.self); err != nil {
			// 存储已经确认了窗口，下一次重试不能重复申请这段时间。
			// 保留原有租约截止时间，不能凭持久化成功延长远端授权。
			if old.EndTick != next.EndTick && !errors.Is(err, ErrLost) {
				r.lease.CompareAndSwap(old, &next)
			}
			return err
		}
	}
	next.Deadline = start.Add(r.cfg.LeaseTTL - r.cfg.SafetyMargin)
	if !time.Now().Before(old.Deadline) || !r.lease.CompareAndSwap(old, &next) {
		return ErrLost
	}
	return nil
}
