package rpc

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mimis-s/mote/framework/transport/rpc/wire"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health/grpc_health_v1"
)

// 通过服务端信号确定断线和积压的时刻，不依赖休眠推测网络进度。
func receive[T any](t *testing.T, ctx context.Context, ch <-chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-ctx.Done():
		t.Fatal("等待测试事件超时", ctx.Err())
		var zero T
		return zero
	}
}

func TestDisconnectAfterExecution(t *testing.T) {
	executed := make(chan struct{}, 1)
	var writes atomic.Int32
	c, ctx, disconnect := connectedTransport(t, &testServer{check: func(ctx context.Context, name string) error {
		if name == "write" {
			writes.Add(1)
			executed <- struct{}{}
			<-ctx.Done()
			return ctx.Err()
		}
		return nil
	}}, Policy{MaxInFlight: 1})
	health := grpc_health_v1.NewHealthClient(c.Conn())
	result := make(chan error, 1)
	go func() {
		_, err := health.Check(ctx, &grpc_health_v1.HealthCheckRequest{Service: "write"})
		result <- err
	}()
	receive(t, ctx, executed)
	disconnect()
	if err := receive(t, ctx, result); err == nil || StageOf(err) != Unknown {
		t.Fatalf("丢失回包后应返回结果未知，实际为 %v", err)
	}
	// 新请求等待连接恢复，旧写请求不能跟随重连重放。
	if _, err := health.Check(ctx, &grpc_health_v1.HealthCheckRequest{}, grpc.WaitForReady(true)); err != nil {
		t.Fatal(err)
	}
	if s := c.Stats(method); writes.Load() != 1 || s.Unknown != 1 || s.Completed != 1 || s.Active != 0 || s.Faults != 1 {
		t.Fatalf("执行 %d 次，调用统计 %+v", writes.Load(), s)
	}
}

// 网关每次读取一批后等待测试发放确认。零表示继续读取，稍后累计确认。
type gatedGateway struct {
	batches chan *wire.PushBatch // 服务端已收到的批次。
	ack     chan uint64          // 测试指定的累计确认序号。
}

func newGatewayGate() *gatedGateway {
	return &gatedGateway{batches: make(chan *wire.PushBatch, 4), ack: make(chan uint64, 4)}
}

func (g *gatedGateway) serve(s wire.GatewayPush_PushServer) error {
	for {
		b, err := s.Recv()
		if err != nil {
			return err
		}
		select {
		case g.batches <- b:
		case <-s.Context().Done():
			return s.Context().Err()
		}
		select {
		case seq := <-g.ack:
			if seq > 0 {
				if err = s.Send(&wire.PushAck{Sequence: seq}); err != nil {
					return err
				}
			}
		case <-s.Context().Done():
			return s.Context().Err()
		}
	}
}

func enqueueUpdate(t *testing.T, p *Push, id int64) {
	t.Helper()
	if err := p.Enqueue(update(id), time.Time{}); err != nil {
		t.Fatal(err)
	}
}

func TestPushHalfOpenRecovery(t *testing.T) {
	gate := newGatewayGate()
	c, ctx := connected(t, &testServer{push: gate.serve}, Policy{})
	const key = wire.GatewayPush_Push_FullMethodName
	// 从冷却期结束开始，后续探测和确认走真实的双向流。
	c.breakers.Store(key, &breaker{key: key, state: Open, cooldown: 3 * time.Second})
	idle, err := c.OpenPush(ctx, PushConfig{AckTimeout: 50 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	receive(t, ctx, idle.Done())
	if err = idle.Wait(); !errors.Is(err, context.Canceled) {
		t.Fatal("空闲探测应主动退出", err)
	}
	if s := c.Stats(key); s.State != HalfOpen || s.Active != 0 || s.Faults != 0 {
		t.Fatalf("空闲退出不应记作远端故障 %+v", s)
	}

	observed := make(chan BatchSample, 2)
	p, err := c.OpenPush(ctx, PushConfig{Observe: func(s BatchSample) { observed <- s }})
	if err != nil {
		t.Fatal("空闲探测没有释放名额", err)
	}
	for i, want := range []State{HalfOpen, Closed} {
		enqueueUpdate(t, p, int64(i+1))
		b := receive(t, ctx, gate.batches)
		gate.ack <- b.Sequence
		receive(t, ctx, observed)
		if s := c.Stats(key); s.State != want || s.Active != 1 || s.Faults != 0 {
			t.Fatalf("确认第 %d 批后熔断状态异常 %+v", b.Sequence, s)
		}
	}
	if err = p.Drain(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestPushWaitsForEnqueueGap(t *testing.T) {
	gate := newGatewayGate()
	c, ctx := connected(t, &testServer{push: gate.serve}, Policy{})
	entered, release := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	p, err := c.OpenPush(ctx, PushConfig{OnGap: func(*wire.Binding) {
		close(entered)
		<-release
	}})
	if err != nil {
		t.Fatal(err)
	}
	result := make(chan error, 1)
	go func() { result <- p.Enqueue(update(1), time.Now().Add(-time.Second)) }()
	receive(t, ctx, entered)
	p.cancel(context.Canceled)
	select {
	case <-p.Done():
		t.Fatal("入队缺口回调尚未退出就关闭了推送流")
	case <-time.After(50 * time.Millisecond):
	}
	unblock()
	if err := receive(t, ctx, result); !errors.Is(err, ErrGap) {
		t.Fatal(err)
	}
	receive(t, ctx, p.Done())
	if !errors.Is(p.Wait(), context.Canceled) {
		t.Fatal(p.Wait())
	}
}

func TestExpiredBacklogIsolation(t *testing.T) {
	gate := newGatewayGate()
	c, ctx := connected(t, &testServer{push: gate.serve}, Policy{})
	gaps := make(chan int64, 3)
	p, err := c.OpenPush(ctx, PushConfig{MaxPending: 1,
		OnGap: func(b *wire.Binding) { gaps <- b.SessionId },
	})
	if err != nil {
		t.Fatal(err)
	}
	enqueueUpdate(t, p, 1)
	first := receive(t, ctx, gate.batches)
	// 确认窗口已满。把会话 2 的入队时间设在过去，避免依赖休眠或调度速度。
	past := time.Now().Add(-time.Second)
	p.q.mu.Lock()
	err = p.q.appendUpdate(update(2), past, past.Add(time.Millisecond))
	p.q.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	enqueueUpdate(t, p, 2)
	enqueueUpdate(t, p, 3)
	gate.ack <- first.Sequence
	if id := receive(t, ctx, gaps); id != 2 {
		t.Fatal("通知了错误的会话", id)
	}
	b := receive(t, ctx, gate.batches)
	if b.Sequence != 2 || len(b.Updates) != 1 || b.Updates[0].Binding.SessionId != 3 {
		t.Fatalf("只有会话 3 的增量仍然有效 %v", b)
	}
	gate.ack <- b.Sequence
	if err = p.Drain(ctx); err != nil {
		t.Fatal(err)
	}
	if s := p.Stats(); s.Acked != 2 || s.Gaps != 1 || s.Expired != 1 || s.Items != 0 || s.Bytes != 0 {
		t.Fatal(s)
	}
}

func TestGapLimitCancelsPush(t *testing.T) {
	c, ctx := connected(t, &testServer{push: newGatewayGate().serve}, Policy{})
	p, err := c.OpenPush(ctx, PushConfig{QueueSize: 1})
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []int64{1, 1, 2} {
		if err = p.Enqueue(update(id), time.Now().Add(-time.Second)); !errors.Is(err, ErrGap) {
			t.Fatal(id, err)
		}
	}
	receive(t, ctx, p.Done())
	if err = p.Wait(); !errors.Is(err, ErrBusy) {
		t.Fatal("缺口数超限应结束推送", err)
	}
	if s := p.Stats(); s.Gaps != 2 || s.Rejected != 3 || s.Expired != 2 || s.Batches != 0 {
		t.Fatal(s)
	}
	if s := c.Stats(wire.GatewayPush_Push_FullMethodName); s.Faults != 0 || s.Active != 0 || s.Denied != 1 {
		t.Fatal(s)
	}
}

func TestDisconnectWithBacklog(t *testing.T) {
	gate := newGatewayGate()
	c, ctx, disconnect := connectedTransport(t, &testServer{push: gate.serve}, Policy{})
	acked := make(chan struct{}, 1)
	var gaps []int64
	p, err := c.OpenPush(ctx, PushConfig{MaxPending: 1,
		Observe: func(BatchSample) { acked <- struct{}{} },
		OnGap:   func(b *wire.Binding) { gaps = append(gaps, b.SessionId) },
	})
	if err != nil {
		t.Fatal(err)
	}
	enqueueUpdate(t, p, 1)
	gate.ack <- receive(t, ctx, gate.batches).Sequence
	receive(t, ctx, acked)
	enqueueUpdate(t, p, 2)
	receive(t, ctx, gate.batches)
	enqueueUpdate(t, p, 2)
	enqueueUpdate(t, p, 3)
	if s := p.Stats(); s.Acked != 1 || s.Pending != 1 || s.Items != 3 {
		t.Fatal(s)
	}
	disconnect()
	receive(t, ctx, p.Done())
	if err = p.Wait(); err == nil || StageOf(err) != Unknown {
		t.Fatal(err)
	}
	if s := p.Stats(); s.Acked != 1 || s.Pending != 0 || s.Items != 0 || s.Bytes != 0 || s.Gaps != 2 {
		t.Fatal(s)
	}
	if len(gaps) != 2 || !(gaps[0] == 2 && gaps[1] == 3 || gaps[0] == 3 && gaps[1] == 2) {
		t.Fatalf("只需为未确认的会话 2、3 各补一次快照，实际 %v", gaps)
	}
	if err = p.Enqueue(update(4), time.Time{}); !errors.Is(err, ErrClosed) {
		t.Fatal(err)
	}
	if s := c.Stats(wire.GatewayPush_Push_FullMethodName); s.Faults != 1 || s.Active != 0 {
		t.Fatal(s)
	}

	// 等待同一客户端重连，重新开流。首批只应包含主动提交的新快照。
	if _, err = grpc_health_v1.NewHealthClient(c.Conn()).Check(ctx, &grpc_health_v1.HealthCheckRequest{}, grpc.WaitForReady(true)); err != nil {
		t.Fatal(err)
	}
	next, err := c.OpenPush(ctx, PushConfig{})
	if err != nil {
		t.Fatal(err)
	}
	snap := update(2)
	snap.Binding.SessionEpoch++
	snap.Parts = 1
	if err = next.Enqueue(snap, time.Time{}); err != nil {
		t.Fatal(err)
	}
	b := receive(t, ctx, gate.batches)
	if b.Sequence != 1 || len(b.Updates) != 1 || b.Updates[0].Binding.SessionEpoch != snap.Binding.SessionEpoch || b.Updates[0].Parts != 1 {
		t.Fatal(b)
	}
	gate.ack <- 1
	if err = next.Drain(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestBacklogCumulativeAck(t *testing.T) {
	gate := newGatewayGate()
	c, ctx := connected(t, &testServer{push: gate.serve}, Policy{})
	p, err := c.OpenPush(ctx, PushConfig{MaxPending: 2, QueueSize: 3})
	if err != nil {
		t.Fatal(err)
	}
	enqueueUpdate(t, p, 1)
	receive(t, ctx, gate.batches)
	gate.ack <- 0
	enqueueUpdate(t, p, 2)
	receive(t, ctx, gate.batches)
	enqueueUpdate(t, p, 3)
	if err = p.Enqueue(update(4), time.Time{}); !errors.Is(err, ErrBusy) {
		t.Fatal(err)
	}
	if s := p.Stats(); s.Items != 3 || s.Pending != 2 || s.Batches != 2 || s.Rejected != 1 {
		t.Fatal(s)
	}
	gate.ack <- 2
	b := receive(t, ctx, gate.batches)
	if b.Sequence != 3 || len(b.Updates) != 1 || b.Updates[0].Binding.SessionId != 3 {
		t.Fatal(b)
	}
	if s := p.Stats(); s.Acked != 2 || s.Pending != 1 || s.Items != 1 {
		t.Fatal(s)
	}
	// 模拟迟到和重复的确认，均不能释放第三批的额度。
	before := p.Stats()
	for _, seq := range []uint64{1, 2} {
		if err = p.confirm(&wire.PushAck{Sequence: seq}); err != nil {
			t.Fatal(err)
		}
	}
	if after := p.Stats(); after != before {
		t.Fatalf("旧确认改变了窗口 %+v -> %+v", before, after)
	}
	gate.ack <- 3
	if err = p.Drain(ctx); err != nil {
		t.Fatal(err)
	}
	if s := p.Stats(); s.Bytes != 0 || s.Items != 0 || s.Pending != 0 || s.Acked != 3 {
		t.Fatal(s)
	}
}

func TestBacklogConcurrentLimit(t *testing.T) {
	gate := newGatewayGate()
	c, ctx := connected(t, &testServer{push: gate.serve}, Policy{})
	const limit = 32
	p, err := c.OpenPush(ctx, PushConfig{QueueSize: limit, MaxPending: 1})
	if err != nil {
		t.Fatal(err)
	}
	enqueueUpdate(t, p, 1)
	receive(t, ctx, gate.batches)
	var wg sync.WaitGroup
	var accepted, busy atomic.Int32
	var admitted [2*limit + 1]bool
	for id := int64(2); id <= limit*2; id++ {
		wg.Add(1)
		go func(id int64) {
			defer wg.Done()
			switch err := p.Enqueue(update(id), time.Time{}); err {
			case nil:
				admitted[id] = true
				accepted.Add(1)
			case ErrBusy:
				busy.Add(1)
			default:
				t.Error(err)
			}
		}(id)
	}
	wg.Wait()
	if s := p.Stats(); accepted.Load() != limit-1 || busy.Load() != limit || s.Items != limit || s.Pending != 1 || s.Rejected != limit {
		t.Fatal(accepted.Load(), busy.Load(), s)
	}
	gate.ack <- 1
	// 组批过程中可能触发时间上限，允许拆批，但每个已接收的条目必须恰好送达一次。
	seen := map[int64]bool{1: true}
	for len(seen) < limit {
		b := receive(t, ctx, gate.batches)
		for _, u := range b.Updates {
			id := u.Binding.SessionId
			if id < 2 || id > 2*limit || !admitted[id] || seen[id] {
				t.Fatalf("收到未准入或重复的会话 %d", id)
			}
			seen[id] = true
		}
		gate.ack <- b.Sequence
	}
	if err = p.Drain(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestDisconnectAfterQueueOverflow(t *testing.T) {
	t.Run("同一缺口只通知一次", func(t *testing.T) { testOverflowDisconnect(t, false) })
	t.Run("未确认的新快照需要再次补发", func(t *testing.T) { testOverflowDisconnect(t, true) })
}

func testOverflowDisconnect(t *testing.T, resend bool) {
	gate := newGatewayGate()
	c, ctx, disconnect := connectedTransport(t, &testServer{push: gate.serve}, Policy{})
	var gaps atomic.Int32
	ack := make(chan struct{}, 1)
	p, err := c.OpenPush(ctx, PushConfig{QueueSize: 1, MaxPending: 1,
		OnGap:   func(*wire.Binding) { gaps.Add(1) },
		Observe: func(BatchSample) { ack <- struct{}{} },
	})
	if err != nil {
		t.Fatal(err)
	}
	enqueueUpdate(t, p, 1)
	receive(t, ctx, gate.batches)
	// 同一绑定既有未确认数据，又因下一条消息无法入队而触发了补快照通知。
	if err = p.Enqueue(update(1), time.Time{}); !errors.Is(err, ErrBusy) {
		t.Fatal(err)
	}
	if gaps.Load() != 1 {
		t.Fatal(gaps.Load())
	}
	want := 1
	if resend {
		gate.ack <- 1
		receive(t, ctx, ack)
		snapshot := update(1)
		snapshot.Parts = 1
		if err = p.Enqueue(snapshot, time.Time{}); err != nil {
			t.Fatal(err)
		}
		receive(t, ctx, gate.batches)
		want = 2
	}
	disconnect()
	receive(t, ctx, p.Done())
	if s := p.Stats(); s.Gaps != uint64(want) || int(gaps.Load()) != want {
		t.Fatalf("期望通知 %d 次，统计 %+v，通知 %d 次", want, s, gaps.Load())
	}
}

func TestBacklogBytesAndDrainTimeout(t *testing.T) {
	gate := newGatewayGate()
	c, ctx := connected(t, &testServer{push: gate.serve}, Policy{})
	var gaps atomic.Int32
	p, err := c.OpenPush(ctx, PushConfig{QueueBytes: 128, MaxPending: 1, OnGap: func(*wire.Binding) { gaps.Add(1) }})
	if err != nil {
		t.Fatal(err)
	}
	large := update(1)
	large.Payload = make([]byte, 80)
	if err = p.Enqueue(large, time.Time{}); err != nil {
		t.Fatal(err)
	}
	receive(t, ctx, gate.batches)
	large.Binding.SessionId = 2
	if err = p.Enqueue(large, time.Time{}); !errors.Is(err, ErrBusy) {
		t.Fatal(err)
	}
	if err = p.Enqueue(update(2), time.Time{}); !errors.Is(err, ErrGap) {
		t.Fatal(err)
	}
	if s := p.Stats(); s.Bytes > 128 || s.Items != 1 || s.Gaps != 1 || s.Rejected != 2 {
		t.Fatal(s)
	}
	drain, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancel()
	if err = p.Drain(drain); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
	receive(t, ctx, p.Done())
	if !errors.Is(p.Wait(), context.DeadlineExceeded) {
		t.Fatal(p.Wait())
	}
	if s := p.Stats(); s.Pending != 0 || s.Items != 0 || s.Bytes != 0 || gaps.Load() != 2 {
		t.Fatal(s, gaps.Load())
	}
	if s := c.Stats(wire.GatewayPush_Push_FullMethodName); s.Active != 0 || s.Faults != 0 {
		t.Fatal(s)
	}
}
