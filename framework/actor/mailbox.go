package actor

import (
	"context"
	"sync"
	"sync/atomic"
)

// Mailbox 是执行组独占的有界环形队列。只在组锁内访问，首次积压才分配槽位。
type Mailbox struct {
	slots    []*delivery // 出队时清空，避免长期持有请求。
	head     int         // 下一条待处理消息的位置。
	size     int         // 当前排队条数，不含执行中的消息。
	capacity int         // 总容量上限。
	reserve  int         // 为控制任务保留的条数。
}

// 取消和开始执行只能有一个成功。每条消息只有一方负责归还对象。
type delivery struct {
	message             // 请求和业务方法。
	taken   atomic.Bool // 由消费者或取消方抢占，避免取消返回后继续访问上游。
	done    chan error  // 单次应答，接收后通道为空，随对象一起复用。
}

var deliveries = sync.Pool{New: func() any { return &delivery{done: make(chan error, 1)} }}

func (d *delivery) recycle() {
	d.message = message{}
	d.taken.Store(false)
	deliveries.Put(d)
}

func (b *Mailbox) full(control bool) bool {
	return b.size >= b.capacity || (!control && b.size >= b.capacity-b.reserve)
}

func (b *Mailbox) push(d *delivery) {
	if b.size == len(b.slots) {
		slots := make([]*delivery, min(b.capacity, max(8, b.size*2)))
		n := copy(slots, b.slots[b.head:])
		copy(slots[n:], b.slots[:b.head])
		b.slots, b.head = slots, 0
	}
	b.slots[(b.head+b.size)%len(b.slots)] = d
	b.size++
}

func (b *Mailbox) pop() *delivery {
	d := b.slots[b.head]
	b.slots[b.head] = nil
	b.head = (b.head + 1) % len(b.slots)
	b.size--
	return d
}

// dispatch 在同一临界区检查空闲、占用服务额度或入队，不在锁内执行业务。
func (g *ExecutionGroup) dispatch(m message, control, immediate bool) error {
	_, err := g.submit(m, control, immediate)
	return err
}

// submit 明确区分准入拒绝和业务返回的同名错误，只有前者可补选实例。
func (g *ExecutionGroup) submit(m message, control, immediate bool) (bool, error) {
	if g.spread != nil {
		if m.req.Self.Kind != g.key.Kind {
			return false, ErrNotMember
		}
	} else if m.req.Self != g.key {
		if _, ok := g.members[m.req.Self]; !ok {
			return false, ErrNotMember
		}
	}
	m.req.Members = g.members
	g.mu.Lock()
	start := g.permit == nil
	if err := g.admit(control, immediate); err != nil {
		g.stats.Rejected++
		g.mu.Unlock()
		return false, err
	}
	g.stats.Accepted++
	if g.spread != nil {
		n := 1 + g.box.size
		if !start {
			n++
		}
		g.load.Store(int64(n))
	}
	if immediate {
		g.mu.Unlock()
		err, fault, skipped := g.execute(m)
		// 嵌套调用期间可能已有玩家请求入队，将同一个名额交给消费者。
		if next := g.finish(fault, skipped); next != nil {
			go g.processLoop(next)
		}
		return true, err
	}
	d := deliveries.Get().(*delivery)
	d.message = m
	if !start {
		g.box.push(d)
		g.stats.PeakPending = max(g.stats.PeakPending, g.box.size)
	}
	g.mu.Unlock()
	if start {
		go g.processLoop(d)
	}
	return true, d.wait(m.ctx)
}

func (g *ExecutionGroup) admit(control, immediate bool) error {
	if g.drained != nil {
		return ErrClosed
	}
	if g.permit == nil {
		g.permit = g.limiter.acquire(control)
		if g.permit == nil {
			return ErrBusy
		}
		return nil
	}
	// 控制额度启动的消费者只能继续接收控制消息。
	if immediate || (!control && g.permit == &g.limiter.reserved) {
		return ErrBusy
	}
	if g.box.full(control) {
		return ErrMailboxFull
	}
	if !g.limiter.enqueue(control) {
		return ErrBusy
	}
	return nil
}

func (d *delivery) wait(ctx context.Context) error {
	var err error
	select {
	case err = <-d.done:
	case <-ctx.Done():
		if d.taken.CompareAndSwap(false, true) {
			// 当前消息仍在队列中，出队方负责归还。
			return ctx.Err()
		}
		// 已进入业务时必须等到实际返回，不能在上游恢复后继续使用其执行环境。
		err = <-d.done
	}
	d.recycle()
	return err
}

// 只有取得消息的消费者才需要应答。发送后调用方可能立即复用对象。
func (d *delivery) complete(taken bool, err error) {
	if taken {
		d.done <- err
	} else {
		d.recycle()
	}
}

func (g *ExecutionGroup) processLoop(d *delivery) {
	for d != nil {
		var err error
		fault, skipped := false, true
		taken := d.taken.CompareAndSwap(false, true)
		if taken {
			err, fault, skipped = g.execute(d.message)
		}
		next := g.finish(fault, skipped)
		d.complete(taken, err)
		d = next
	}
}

// finish 出队与空闲切换共用一把锁，防止最后一次检查和消费者退出之间丢失唤醒。
func (g *ExecutionGroup) finish(fault, skipped bool) *delivery {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.stats.Finished++
	if skipped {
		g.stats.Skipped++
	}
	if fault {
		g.stats.Panics++
		if g.drained == nil {
			g.drained = make(chan struct{})
		}
	}
	for g.box != nil && g.box.size > 0 {
		d := g.box.pop()
		g.limiter.pending.Add(-1)
		if !fault {
			if g.spread != nil && g.drained == nil {
				g.load.Store(int64(1 + g.box.size))
			}
			return d
		}
		// 组已隔离，逐条唤醒待处理请求，禁止在异常状态下继续执行业务。
		g.stats.Skipped++
		g.stats.Finished++
		d.complete(d.taken.CompareAndSwap(false, true), ErrClosed)
	}
	g.permit.Add(-1)
	g.permit = nil
	if g.clock != nil {
		g.idleSince = g.clock.Load()
	}
	if g.spread != nil {
		if g.drained != nil {
			g.load.Store(-1)
		} else {
			g.load.Store(0)
		}
	}
	if g.drained != nil {
		close(g.drained)
	}
	return nil
}
