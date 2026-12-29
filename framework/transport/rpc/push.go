package rpc

import (
	"context"
	"errors"
	"io"
	"sync"
	"time"

	"github.com/mimis-s/mote/framework/transport/rpc/wire"
	"google.golang.org/protobuf/proto"
)

// Push 在一条流上串行写入，接收确认和超时取消均不依赖写操作返回。
type Push struct {
	q           queue                       // 受限的待发队列和确认窗口。
	stream      wire.GatewayPush_PushClient // 当前目标网关的双向流。
	client      *Client                     // 持有本代节点的连接和熔断器。
	call        *attempt                    // 整条流只结算一次故障。
	ctx         context.Context             // 取消时中断阻塞的读写。
	cancel      context.CancelCauseFunc     // 首个终止原因获胜。
	done        chan struct{}               // 流和回调全部退出。
	gapCalls    sync.WaitGroup              // 仅登记入队失败后需要在队列锁外执行的通知。
	err         error                       // 关闭 done 前写入。
	timer       *time.Timer                 // 有未确认数据时检测进度。
	expires     time.Time                   // 在队列锁内更新，隔离过期的定时器回调。
	probe       bool                        // 半开时只能发送一个未确认批次。
	unsubscribe func()                      // 流退出时注销动态参数订阅。
}

// OpenPush 建立一条独立的网关推送流。失败后由调用方重新选址和补快照。
func (c *Client) OpenPush(parent context.Context, cfg PushConfig) (*Push, error) {
	override := cfg
	if err := cfg.defaults(); err != nil {
		return nil, err
	}
	if !c.pushActive.CompareAndSwap(false, true) {
		return nil, &deliveryError{NotExecuted, ErrBusy}
	}
	ctx, cancel := context.WithCancelCause(parent)
	p := &Push{
		ctx: ctx, cancel: cancel, client: c, done: make(chan struct{}),
		q: queue{cfg: cfg, wake: make(chan struct{}, 1), gaps: make(map[bindingKey]bool)},
	}
	stream, err := wire.NewGatewayPushClient(c.Conn()).Push(context.WithValue(ctx, streamKey{}, &p.call))
	if err != nil {
		cancel(err)
		c.pushActive.Store(false)
		return nil, err
	}
	p.stream = stream
	p.call.b.mu.Lock()
	p.probe = p.call.b.state == HalfOpen
	p.call.b.mu.Unlock()
	p.q.mu.Lock()
	if live := c.policy.Live; live != nil {
		p.unsubscribe = live.OnChange(func(_, _ *Config) {
			p.q.mu.Lock()
			if latest := live.Get(); latest != nil {
				p.q.configure(latest, override)
			}
			p.q.mu.Unlock()
			p.q.signal()
		})
		p.q.configure(current(live), override)
	}
	if p.probe {
		p.arm()
	}
	p.q.mu.Unlock()
	go p.run()
	return p, nil
}

// 修改预算不移动环形队列，也不改变已发批次的确认截止时间。
func (q *queue) configure(c *Config, override PushConfig) {
	q.batch = c.Batch
	if override.QueueSize == 0 {
		if c.Push.QueueSize < q.cfg.QueueSize {
			q.gapLimit = max(q.gapLimit, len(q.gaps)+q.stats.Items)
		}
		q.cfg.QueueSize = c.Push.QueueSize
	}
	if override.QueueBytes == 0 {
		q.cfg.QueueBytes = c.Push.QueueBytes
	}
	if override.MaxPending == 0 {
		q.cfg.MaxPending = c.Push.MaxPending
	}
	if override.AckTimeout == 0 {
		q.cfg.AckTimeout = c.Push.AckTimeout
	}
}

func (q *queue) tooManyGaps() bool {
	if len(q.gaps)+q.stats.Items <= q.cfg.QueueSize {
		q.gapLimit = 0
	}
	return len(q.gaps) > max(q.cfg.QueueSize, q.gapLimit)
}

// Enqueue 复制条目，不等待网络。增量 Parts=0，完整快照 Parts=1，由发送器分块。
func (p *Push) Enqueue(u *wire.Update, deadline time.Time) error {
	if u == nil || u.Binding == nil || u.Part != 0 || u.Parts > 1 {
		return ErrInvalidUpdate
	}
	q := &p.q
	q.mu.Lock()
	if p.ctx.Err() != nil {
		q.mu.Unlock()
		return ErrClosed
	}
	err := q.appendUpdate(u, time.Now(), deadline)
	notify := false
	if err != nil && err != ErrClosed {
		q.stats.Rejected++
		notify = q.gap(u.Binding)
		if notify {
			p.gapCalls.Add(1)
		}
		if q.tooManyGaps() {
			p.cancel(ErrBusy)
		}
	}
	q.mu.Unlock()
	if notify {
		defer p.gapCalls.Done()
		p.gap(proto.Clone(u.Binding).(*wire.Binding))
	}
	return err
}

func (p *Push) gap(b *wire.Binding) {
	if cb := p.q.cfg.OnGap; cb != nil {
		cb(b)
	}
}

// Flush 标记本轮 Tick 的尾部，调用方不等待网络。
func (p *Push) Flush() {
	q := &p.q
	q.mu.Lock()
	q.flush = q.tail
	q.mu.Unlock()
	q.signal()
}
func (p *Push) Stats() PushStats {
	p.q.mu.Lock()
	defer p.q.mu.Unlock()
	return p.q.stats
}

func (p *Push) Done() <-chan struct{} { return p.done }
func (p *Push) Wait() error           { <-p.done; return p.err }

// Drain 停止准入并等待当前流的累计确认。预算耗尽时取消全部在途操作。
func (p *Push) Drain(ctx context.Context) error {
	q := &p.q
	q.mu.Lock()
	q.closing = true
	q.mu.Unlock()
	p.Flush()
	select {
	case <-p.done:
		return p.err
	case <-ctx.Done():
		p.cancel(ctx.Err())
		return ctx.Err()
	}
}

var drained = errors.New("rpc: drained")

func (p *Push) run() {
	received := make(chan struct{})
	go func() {
		defer close(received)
		for {
			ack, err := p.stream.Recv()
			if err != nil {
				p.cancel(err)
				return
			}
			if err = p.confirm(ack); err != nil {
				p.cancel(err)
				return
			}
		}
	}()
	p.send()
	<-received
	p.finish(context.Cause(p.ctx))
}

func (p *Push) send() {
	q := &p.q
	for p.ctx.Err() == nil {
		q.mu.Lock()
		if q.closing && q.stats.Items == 0 {
			q.mu.Unlock()
			p.cancel(drained)
			return
		}
		var batch *wire.PushBatch
		var missing *wire.Binding
		if !p.probe || len(q.pending) == 0 {
			batch, missing = q.take(time.Now)
			if missing != nil && q.tooManyGaps() {
				p.cancel(ErrBusy)
			}
		}
		if batch != nil && len(q.pending) == 1 {
			p.arm()
		}
		q.mu.Unlock()
		if missing != nil {
			p.gap(missing)
			continue
		}
		if batch == nil {
			select {
			case <-p.ctx.Done():
				return
			case <-q.wake:
				continue
			}
		}
		if err := p.stream.Send(batch); err != nil {
			// Send 返回 EOF 时由 Recv 取回真实的服务端状态。
			if !errors.Is(err, io.EOF) {
				p.cancel(err)
			}
			return
		}
	}
}

// arm 只在首批发出或确认前进时调用，后续发送不能无限延长超时。
func (p *Push) arm() {
	d := p.q.cfg.AckTimeout
	p.expires = time.Now().Add(d)
	if p.timer != nil {
		p.timer.Reset(d)
		return
	}
	p.timer = time.AfterFunc(d, func() {
		p.q.mu.Lock()
		defer p.q.mu.Unlock()
		if !p.expires.IsZero() && !time.Now().Before(p.expires) {
			if len(p.q.pending) == 0 {
				p.cancel(context.Canceled)
			} else {
				p.cancel(ErrAckTimeout)
			}
		}
	})
}

func (p *Push) confirm(ack *wire.PushAck) error {
	q := &p.q
	q.mu.Lock()
	if ack.Sequence == 0 {
		q.mu.Unlock()
		return ErrInvalidAck
	}
	if ack.Sequence <= q.stats.Acked {
		q.mu.Unlock()
		return nil
	}
	if ack.Sequence > q.stats.Batches || len(ack.Resync) > q.stats.Items {
		q.mu.Unlock()
		return ErrInvalidAck
	}
	n := int(ack.Sequence - q.stats.Acked)
	var single [1]BatchSample
	samples := single[:0]
	for _, f := range q.pending[:n] {
		q.stats.Items -= len(f.batch.Updates)
		q.stats.Bytes -= f.charge
		f.sample.Ack = time.Since(f.sent)
		samples = append(samples, f.sample)
	}
	live := copy(q.pending, q.pending[n:])
	clear(q.pending[live:])
	q.pending = q.pending[:live]
	q.stats.Acked = ack.Sequence
	q.stats.Pending -= n
	var notify []*wire.Binding
	for _, b := range ack.Resync {
		if b == nil {
			q.mu.Unlock()
			return ErrInvalidAck
		}
		if q.gap(b) {
			notify = append(notify, b)
		}
	}
	if q.tooManyGaps() {
		p.cancel(ErrBusy)
	}
	if len(q.pending) == 0 {
		p.expires = time.Time{}
		p.timer.Stop()
	} else {
		p.arm()
	}
	q.mu.Unlock()
	for _, s := range samples {
		p.call.epoch = p.call.b.record(p.call.epoch, time.Now(), healthy, nil, true)
		if cb := q.cfg.Observe; cb != nil {
			cb(s)
		}
	}
	q.mu.Lock()
	if p.probe {
		p.call.b.mu.Lock()
		p.probe = p.call.b.state == HalfOpen
		p.call.b.mu.Unlock()
		if p.probe && len(q.pending) == 0 {
			p.arm()
		}
	}
	// 空闲流收到确认后无需再唤醒发送协程。新消息和排空请求各自负责唤醒。
	wake := q.queued > 0 || q.closing
	q.mu.Unlock()
	if wake {
		q.signal()
	}
	for _, b := range notify {
		p.gap(b)
	}
	return nil
}

func (p *Push) finish(err error) {
	if p.unsubscribe != nil {
		p.unsubscribe()
	}
	q := &p.q
	q.mu.Lock()
	q.closing = true
	p.expires = time.Time{}
	if p.timer != nil {
		p.timer.Stop()
	}
	missing := make(map[bindingKey]*wire.Binding)
	for _, f := range q.pending {
		for _, u := range f.batch.Updates {
			missing[keyOf(u.Binding)] = u.Binding
		}
	}
	for i := 0; i < q.queued; i++ {
		e := q.at(i)
		missing[keyOf(e.update.Binding)] = e.update.Binding
	}
	// 队列溢出或网关请求补发时已通知过的缺口，断流清理时不重复通知。
	// 若期间成功入队快照，appendUpdate 已清除标记，快照丢失仍需重新通知。
	for key := range missing {
		if q.gaps[key] {
			delete(missing, key)
		}
	}
	q.gaps = nil
	q.pending = nil
	q.entries = nil
	q.unused = nil
	q.queued = 0
	q.stats.Pending, q.stats.Items, q.stats.Bytes = 0, 0, 0
	q.stats.Gaps += uint64(len(missing))
	q.mu.Unlock()
	// 已在同一把锁下封闭入队，之后不会再登记新的缺口通知。
	p.gapCalls.Wait()

	stage, o := classify(err)
	switch err {
	case drained:
		stage, o, err = Completed, ignored, nil
	case context.Canceled, context.DeadlineExceeded, ErrBusy:
		o = ignored
	}
	p.err = p.client.finish(p.call, stage, o, err)
	for _, b := range missing {
		p.gap(b)
	}
	p.client.pushActive.Store(false)
	close(p.done)
}
