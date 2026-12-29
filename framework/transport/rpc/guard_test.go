package rpc

import (
	"bytes"
	"context"
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/mimis-s/mote/framework/transport/rpc/wire"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func TestRouteLoad(t *testing.T) {
	c := &Client{policy: Policy{MaxInFlight: 2}}
	check := func(want int64, available bool) {
		t.Helper()
		if n, ok := c.RouteLoad("call"); n != want || ok != available {
			t.Fatal(n, ok)
		}
	}
	check(0, true)
	c.inFlight.Store(2)
	check(2, false)
	c.inFlight.Store(1)
	b := &breaker{state: Open, retryAt: time.Now().Add(time.Hour)}
	c.breakers.Store("call", b)
	check(1, false)
	if _, ok := c.RouteLoad("other"); !ok {
		t.Fatal("不同方法应隔离熔断")
	}
	b.retryAt = time.Now().Add(-time.Second)
	check(1, true)
	if b.probing || b.state != Open {
		t.Fatal("读取负载不能改变熔断状态")
	}
	if _, ok := b.acquire(time.Now()); !ok {
		t.Fatal("实际调用应能取得探测资格")
	}
	check(1, false)
	b.probing = false
	check(1, true)
	c.closed.Store(true)
	check(1, false)
}

func TestCanReroute(t *testing.T) {
	for _, cause := range []error{ErrOpen, ErrBusy, ErrClosed} {
		rejected := &deliveryError{NotExecuted, cause}
		if !CanReroute(rejected) || CanReroute(cause) || CanReroute(&deliveryError{Unknown, cause}) ||
			CanReroute(&deliveryError{Completed, cause}) || CanReroute(errors.Join(rejected, context.Canceled)) {
			t.Fatal(cause)
		}
	}
	if CanReroute(&deliveryError{NotExecuted, context.Canceled}) || CanReroute(nil) {
		t.Fatal("取消或已成功的请求不应重试")
	}
}

func TestInvalidClientOptions(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	target := Target{InstanceID: "node", Endpoint: "bufnet"}
	for _, policy := range []Policy{{Connections: -1}, {MaxInFlight: -1}, {Timeout: -1}} {
		if _, err := Dial(ctx, target, policy, grpc.WithTransportCredentials(insecure.NewCredentials())); err == nil || errors.Is(err, context.Canceled) {
			t.Fatalf("无效配置应在拨号前被拒绝 %+v，实际 %v", policy, err)
		}
	}
	if c, err := Dial(ctx, target, Policy{Connections: 2}, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithBlock()); !errors.Is(err, context.Canceled) || c != nil {
		t.Fatalf("拨号取消后仍返回连接或丢失取消原因 %v", err)
	}
	if err := RegisterPush(grpc.NewServer(), nil); err == nil {
		t.Fatal("允许注册空处理函数")
	}
}

func TestAdmissionAndRecovery(t *testing.T) {
	c, ctx := connected(t, &testServer{deliver: func(context.Context, *wire.Update) error { return nil }}, Policy{Connections: 2, MaxInFlight: 1})
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	badStack := WithCall(ctx, &wire.Call{Stack: make([]*wire.Reference, 17)})
	malformed := WithCall(ctx, &wire.Call{Caller: &wire.Reference{Kind: "\xff"}})
	client := grpc_health_v1.NewHealthClient(c.Conn())
	for _, bad := range []context.Context{canceled, badStack, malformed} {
		_, err := client.Check(bad, &grpc_health_v1.HealthCheckRequest{})
		if StageOf(err) != NotExecuted {
			t.Fatalf("调用应在本地被拒绝 %v", err)
		}
		if p, err := c.OpenPush(bad, PushConfig{}); p != nil || StageOf(err) != NotExecuted {
			t.Fatalf("建流应在本地被拒绝 %v", err)
		}
	}
	if _, err := wire.NewGatewayPushClient(c.Conn()).Push(ctx); StageOf(err) != NotExecuted {
		t.Fatal("未阻止绕过受管流", err)
	}
	for _, cfg := range []PushConfig{{QueueSize: -1}, {QueueBytes: -1}, {MaxPending: -1}, {AckTimeout: -1}} {
		if _, err := c.OpenPush(ctx, cfg); err == nil {
			t.Fatalf("允许无效配置 %+v", cfg)
		}
	}
	// 上述所有失败都必须释放并发额度和建流资格。
	if _, err := client.Check(ctx, &grpc_health_v1.HealthCheckRequest{}); err != nil {
		t.Fatal(err)
	}
	p, err := c.OpenPush(ctx, PushConfig{})
	if err != nil {
		t.Fatal(err)
	}
	for _, bad := range []*wire.Update{nil, {}, {Binding: &wire.Binding{}, Parts: 2}, {Binding: &wire.Binding{}, Part: 1}} {
		if !errors.Is(p.Enqueue(bad, time.Time{}), ErrInvalidUpdate) {
			t.Fatalf("允许非法更新 %v", bad)
		}
	}
	enqueueUpdate(t, p, 1)
	if err = p.Drain(ctx); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{method, wire.GatewayPush_Push_FullMethodName} {
		s := c.Stats(name)
		if s.NotExecuted != 3 || s.Completed != 1 || s.Active != 0 || s.Faults != 0 {
			t.Fatalf("%s %+v", name, s)
		}
	}
}

func TestTransportFailureAccounting(t *testing.T) {
	c := &Client{policy: Policy{Timeout: time.Second, MaxInFlight: 1}}
	lost := status.Error(codes.Unavailable, "connection lost")
	// 调用方先取消，随后传输层报告断线。执行结果未知，但不能据此熔断。
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	err := c.unary(ctx, method, nil, nil, nil, func(context.Context, string, any, any, *grpc.ClientConn, ...grpc.CallOption) error {
		cancel()
		return lost
	})
	if !errors.Is(err, lost) || StageOf(err) != Unknown {
		t.Fatal(err)
	}
	if s := c.Stats(method); s.Unknown != 1 || s.Faults != 0 || s.Active != 0 || c.inFlight.Load() != 0 {
		t.Fatal(s)
	}

	// 传输层建流失败时，拦截器要自行结算，不能把结算权交给发送器。
	const key = wire.GatewayPush_Push_FullMethodName
	var slot *attempt
	parent := context.WithValue(context.Background(), streamKey{}, &slot)
	stream, err := c.stream(parent, nil, nil, key, func(context.Context, *grpc.StreamDesc, *grpc.ClientConn, string, ...grpc.CallOption) (grpc.ClientStream, error) {
		return nil, lost
	})
	if stream != nil || slot != nil || !errors.Is(err, lost) || StageOf(err) != Unknown {
		t.Fatal(stream, slot, err)
	}
	if s := c.Stats(key); s.Unknown != 1 || s.Faults != 1 || s.Active != 0 {
		t.Fatal(s)
	}
}

func TestRejectUntrustedMetadata(t *testing.T) {
	self := Target{InstanceID: "player", Generation: 3}
	stale, err := proto.Marshal(&wire.Call{Node: self.InstanceID, Generation: 2})
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		headers []string   // 测试输入的原始调用标头。
		code    codes.Code // 预期的拒绝原因。
	}{
		{nil, codes.InvalidArgument},
		{[]string{"a", "b"}, codes.InvalidArgument},
		{[]string{"\xff"}, codes.InvalidArgument},
		{[]string{strings.Repeat("a", maxCallBytes+1)}, codes.InvalidArgument},
		{[]string{string(stale)}, codes.FailedPrecondition},
	} {
		ctx := metadata.NewIncomingContext(context.Background(), metadata.MD{callHeader: tc.headers})
		_, err := self.incoming(ctx, method, func(context.Context, string, *wire.Call) error {
			t.Fatal("拒绝前不应进入业务授权")
			return nil
		})
		stage, o := classify(err)
		if status.Code(err) != tc.code || stage != NotExecuted || o != ignored {
			t.Fatalf("标头校验错误 %v", err)
		}
	}
	// 服务端对流式 RPC 也应执行授权，建流返回成功并不表示网关已同意接收。
	c, ctx := connected(t, &testServer{deliver: func(context.Context, *wire.Update) error { t.Error("越权投递"); return nil }}, Policy{})
	p, err := c.OpenPush(WithCall(ctx, &wire.Call{TargetId: -1}), PushConfig{})
	if err == nil {
		receive(t, ctx, p.Done())
		err = p.Wait()
	}
	if StageOf(err) != NotExecuted || status.Code(err) != codes.PermissionDenied {
		t.Fatal(err)
	}
}

func TestUnaryParentBudget(t *testing.T) {
	c := Client{target: Target{InstanceID: "player"}, policy: Policy{Timeout: time.Minute}}
	parent, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	deadline, _ := parent.Deadline()
	err := c.unary(parent, method, nil, nil, nil, func(ctx context.Context, _ string, _, _ any, _ *grpc.ClientConn, _ ...grpc.CallOption) error {
		if d, ok := ctx.Deadline(); !ok || !d.Equal(deadline) || ctx.Done() != parent.Done() {
			t.Fatal("更短的上游预算和取消信号应原样传递")
		}
		cancel()
		return ctx.Err()
	})
	if !errors.Is(err, context.Canceled) || c.Stats(method).Active != 0 || c.inFlight.Load() != 0 {
		t.Fatal("取消调用后未归还名额", err)
	}
}

func TestCallHeaderIsolation(t *testing.T) {
	c := Client{target: Target{InstanceID: "player", Generation: 2}}
	ctx := WithCall(context.Background(), &wire.Call{TargetId: 11, Caller: &wire.Reference{Kind: "gateway", Id: 3}})
	for _, parent := range []context.Context{ctx, metadata.AppendToOutgoingContext(ctx, "external", "secret", callHeader, "stale")} {
		out, err := c.outgoing(parent)
		if err != nil {
			t.Fatal(err)
		}
		md, _ := metadata.FromOutgoingContext(out)
		if len(md) != 1 || len(md[callHeader]) != 1 {
			t.Fatal("出站元数据必须只含本次调用的标头")
		}
		in, err := c.target.incoming(metadata.NewIncomingContext(ctx, md), method,
			func(context.Context, string, *wire.Call) error { return nil })
		if err != nil {
			t.Fatal(err)
		}
		for range 8 {
			if _, err := c.outgoing(context.Background()); err != nil {
				t.Fatal(err)
			}
		}
		if got := CallFrom(in); got.TargetId != 11 || got.Caller.GetKind() != "gateway" || got.Node != "player" {
			t.Fatal("复用缓冲破坏已解码的上下文", got)
		}
	}
}

func TestSmallPushOwnership(t *testing.T) {
	q := queue{gaps: map[bindingKey]bool{}}
	_ = q.cfg.defaults()
	now := time.Now()
	for i := range 128 {
		u := update(int64(i))
		u.Payload = bytes.Repeat([]byte{byte(i)}, 256)
		if err := q.appendUpdate(u, now, time.Time{}); err != nil {
			t.Fatal(err)
		}
		clear(u.Payload)
	}
	for seq := range 2 {
		reads := 0
		b, gap := q.take(func() time.Time { reads++; return now })
		if gap != nil || len(b.GetUpdates()) != 64 || reads != 1 {
			t.Fatal("无截止时间的满批应一次取走", gap, reads)
		}
		for i, u := range b.Updates {
			want := byte(seq*64 + i)
			if !bytes.Equal(u.Payload, bytes.Repeat([]byte{want}, 256)) {
				t.Fatal("相邻推送覆盖了载荷", seq, i)
			}
			if cap(u.Payload) != len(u.Payload) {
				t.Fatal("载荷切片暴露了相邻条目的可写空间")
			}
		}
	}
}

func TestQueueAdmissionAndOwnership(t *testing.T) {
	now := time.Now()
	q := queue{gaps: map[bindingKey]bool{}}
	_ = q.cfg.defaults()
	u := update(1)
	u.Payload = make([]byte, chunkSize+1)
	if err := q.appendUpdate(u, now, time.Time{}); !errors.Is(err, ErrInvalidUpdate) {
		t.Fatal("过大的增量不允许分片", err)
	}
	// 载荷刚好放得下，但加上绑定和分片头后整份快照应被拒绝。
	u.Parts = 1
	q.cfg.QueueBytes = len(u.Payload)
	if err := q.appendUpdate(u, now, time.Time{}); !errors.Is(err, ErrBusy) {
		t.Fatal("快照超出编码预算", err)
	}
	if q.queued != 0 || q.stats.Items != 0 || q.stats.Bytes != 0 {
		t.Fatalf("超限快照留下了部分分片 %+v", q.stats)
	}

	// 模拟滚动升级。调用方复用原始消息后，队列仍需保留未知字段。
	u = update(2)
	u.ProtoReflect().SetUnknown([]byte{0x78, 0x01})
	want := proto.Clone(u)
	if err := q.appendUpdate(u, now, time.Time{}); err != nil {
		t.Fatal(err)
	}
	u.ProtoReflect().SetUnknown(nil)
	u.Binding.SessionId++
	u.Payload[0] = 0
	q.closing = true
	if err := q.appendUpdate(update(3), now, time.Time{}); !errors.Is(err, ErrClosed) {
		t.Fatal("排空期间应拒绝新消息", err)
	}
	b, gap := q.take(func() time.Time { return now })
	if gap != nil || len(b.GetUpdates()) != 1 || !proto.Equal(b.Updates[0], want) {
		t.Fatal("排空时消息内容被改变", b, gap)
	}
}

func TestDeadlineDuringBatchAssembly(t *testing.T) {
	q := queue{gaps: map[bindingKey]bool{}}
	_ = q.cfg.defaults()
	// 即使已经满批，选入有截止时间的消息后也必须继续检查时间。
	q.batch = defaults.Batch
	q.batch.MaxCount = 2
	start := time.Now()
	deadline := start.Add(500 * time.Microsecond)
	if err := q.appendUpdate(update(1), start, deadline); err != nil {
		t.Fatal(err)
	}
	if err := q.appendUpdate(update(2), start, time.Time{}); err != nil {
		t.Fatal(err)
	}
	// 选入首条后，处理第二条时才到达首条的截止时间。
	ticks := 0
	b, gap := q.take(func() time.Time {
		ticks++
		if ticks >= 3 {
			return deadline
		}
		return start
	})
	if b != nil || gap.GetSessionId() != 1 || q.stats.Expired != 1 || q.stats.Pending != 0 {
		t.Fatal(b, gap, q.stats)
	}
	b, gap = q.take(func() time.Time { return deadline })
	if gap != nil || b.GetSequence() != 1 || len(b.Updates) != 1 || b.Updates[0].Binding.SessionId != 2 {
		t.Fatal("重选批次时丢失了有效更新或跳过序号", b, gap)
	}
}

func TestAfterDispatch(t *testing.T) {
	for _, err := range []error{nil, io.EOF, status.Error(codes.NotFound, "业务错误")} {
		if AfterDispatch(err) != err {
			t.Fatalf("普通错误被改写 %v", err)
		}
	}
	rejected := status.Convert(Reject(codes.ResourceExhausted, "下游拒绝"))
	withDetails, err := rejected.WithDetails(&wire.Call{CallId: 7})
	if err != nil {
		t.Fatal(err)
	}
	got := AfterDispatch(withDetails.Err())
	if stage, _ := classify(got); stage != Unknown || status.Code(got) != codes.ResourceExhausted {
		t.Fatal(stage, got)
	}
	if details := status.Convert(got).Details(); len(details) != 1 || details[0].(*wire.Call).CallId != 7 {
		t.Fatal(details)
	}
}

func TestFailureClassification(t *testing.T) {
	if StageOf(nil) != Completed || StageOf(io.EOF) != Unknown {
		t.Fatal("默认投递阶段错误")
	}
	if err := Reject(codes.OK, "not admitted"); status.Code(err) != codes.FailedPrecondition {
		t.Fatal(err)
	}
	for _, code := range []codes.Code{codes.Canceled, codes.ResourceExhausted} {
		if stage, o := classify(status.Error(code, "busy")); stage != Unknown || o != ignored {
			t.Fatal(code, stage, o)
		}
	}
	c, ctx := connected(t, &testServer{check: func(context.Context, string) error { return status.Error(codes.Unavailable, "maintenance") }},
		Policy{KeyFunc: func(string) string { return "shared" }, ShouldTrip: func(err error) bool { return status.Code(err) != codes.Unavailable }})
	health := grpc_health_v1.NewHealthClient(c.Conn())
	for i := 0; i < 6; i++ {
		_, err := health.Check(ctx, &grpc_health_v1.HealthCheckRequest{})
		if StageOf(err) != Unknown || status.Code(err) != codes.Unavailable {
			t.Fatal(err)
		}
	}
	if s := c.Stats(method); s.State != Closed || s.Faults != 0 || s.Unknown != 6 {
		t.Fatal(s)
	}
	if _, ok := c.breakers.Load("shared"); !ok {
		t.Fatal("自定义隔离键未生效")
	}
}

func TestBreakerWindowAndBackoff(t *testing.T) {
	var b breaker
	now := clockStart
	for i := 0; i < 9; i++ {
		b.record(0, now, healthy, nil, false)
	}
	// 十秒前的成功样本必须过期，不能掩盖新一轮故障。
	now = now.Add(10 * time.Second)
	for i := 0; i < 10; i++ {
		b.record(0, now, healthy, nil, false)
		b.record(0, now, fault, io.EOF, false)
	}
	if b.state != Open {
		t.Fatal("过期样本仍在窗口内")
	}
	for _, want := range []time.Duration{6, 12, 24, 30, 30} {
		now = b.retryAt
		if _, ok := b.acquire(now.Add(-time.Nanosecond)); ok {
			t.Fatal("提前尝试半开")
		}
		epoch, ok := b.acquire(now)
		if !ok {
			t.Fatal("未放行探测")
		}
		b.record(epoch, now, fault, io.EOF, false)
		if b.state != Open || b.cooldown != want*time.Second || b.probing {
			t.Fatal(b.state, b.cooldown)
		}
	}
}

type failedSender struct {
	wire.GatewayPush_PushClient       // 仅模拟写入，接收端独立报告最终状态。
	err                         error // 传输层返回的写入错误。
}

func (s failedSender) Send(*wire.PushBatch) error { return s.err }

func TestPushSendFailure(t *testing.T) {
	for _, sendErr := range []error{io.EOF, io.ErrClosedPipe} {
		t.Run(sendErr.Error(), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			p := &Push{stream: failedSender{err: sendErr}}
			p.ctx, p.cancel = context.WithCancelCause(ctx)
			_ = p.q.cfg.defaults()
			enqueueUpdate(t, p, 1)
			p.send()
			defer p.timer.Stop()
			// 写入 EOF 不能覆盖接收端给出的明确拒绝，其他写错误应立即中断流。
			remote := Reject(codes.PermissionDenied, "denied")
			p.cancel(remote)
			want := sendErr
			if sendErr == io.EOF {
				want = remote
			}
			if cause := context.Cause(p.ctx); !errors.Is(cause, want) {
				t.Fatalf("预期关闭原因 %v，实际 %v", want, cause)
			}
			if s := p.Stats(); s.Pending != 1 || s.Acked != 0 || s.Batches != 1 {
				t.Fatalf("发送失败后不能确认或重发 %+v", s)
			}
		})
	}
}

// 只替换网络读写，网关批次检查、逐条投递及确认均走实际处理逻辑。
type gatewayStream struct {
	wire.GatewayPush_PushServer                 // 其余流方法在本测试中不使用。
	batch                       *wire.PushBatch // 第一批数据，取完后关闭发送端。
	sendErr                     error           // 模拟回写确认失败。
	ack                         *wire.PushAck   // 网关尝试回写的确认。
}

func (s *gatewayStream) Context() context.Context { return context.Background() }
func (s *gatewayStream) Recv() (*wire.PushBatch, error) {
	if s.batch == nil {
		return nil, io.EOF
	}
	b := s.batch
	s.batch = nil
	return b, nil
}
func (s *gatewayStream) Send(ack *wire.PushAck) error { s.ack = ack; return s.sendErr }

func TestGatewayValidationAndAck(t *testing.T) {
	calls := 0
	g := gateway{deliver: func(context.Context, *wire.Update) error { calls++; return nil }}
	for _, batch := range []*wire.PushBatch{
		{Sequence: 2, Updates: []*wire.Update{update(1)}},
		{Sequence: 1},
		{Sequence: 1, Updates: make([]*wire.Update, batchLimit+1)},
		{Sequence: 1, Updates: []*wire.Update{nil}},
		{Sequence: 1, Updates: []*wire.Update{{Binding: &wire.Binding{}, Parts: 1, Part: 1}}},
	} {
		s := &gatewayStream{batch: batch}
		if err := g.Push(s); status.Code(err) != codes.InvalidArgument || calls != 0 || s.ack != nil {
			t.Fatal(err, calls, s.ack)
		}
	}
	batch := &wire.PushBatch{Sequence: 1, Updates: []*wire.Update{update(1)}}
	s := &gatewayStream{batch: batch, sendErr: io.ErrClosedPipe}
	if err := g.Push(s); !errors.Is(err, io.ErrClosedPipe) || calls != 1 || s.ack.GetSequence() != 1 {
		t.Fatal(err, calls, s.ack)
	}
	if err := g.Push(s); err != nil || calls != 1 {
		t.Fatal("正常关闭后不应重放", err)
	}
	s = &gatewayStream{batch: batch}
	g.deliver = func(context.Context, *wire.Update) error { return errors.New("private detail") }
	if err := g.Push(s); status.Code(err) != codes.Internal || strings.Contains(err.Error(), "private detail") || s.ack != nil {
		t.Fatal(err, s.ack)
	}
}
