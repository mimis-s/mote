package rpc

import (
	"context"
	"errors"
	"net"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mimis-s/mote/framework/tracing"
	"github.com/mimis-s/mote/framework/transport/rpc/wire"
	"github.com/mimis-s/mote/plugins/oteltracing"
	otelcodes "go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	sdk "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
)

type testServer struct {
	deliver                                  Deliver                                 // 使用标准接收适配器。
	grpc_health_v1.UnimplementedHealthServer                                         // 测试一元调用。
	wire.UnimplementedGatewayPushServer                                              // 测试双向流。
	check                                    func(context.Context, string) error     // 模拟业务处理。
	push                                     func(wire.GatewayPush_PushServer) error // 模拟网关确认。
}

func (s *testServer) Check(ctx context.Context, req *grpc_health_v1.HealthCheckRequest) (*grpc_health_v1.HealthCheckResponse, error) {
	if s.check != nil {
		if err := s.check(ctx, req.Service); err != nil {
			return nil, err
		}
	}
	return &grpc_health_v1.HealthCheckResponse{}, nil
}
func (s *testServer) Push(stream wire.GatewayPush_PushServer) error { return s.push(stream) }

func connected(t *testing.T, service *testServer, policy Policy) (*Client, context.Context) {
	t.Helper()
	c, ctx, _ := connectedTransport(t, service, policy)
	return c, ctx
}

// connectedTransport 可以独立切断首条连接，监听器仍可接受重连。
func connectedTransport(t *testing.T, service *testServer, policy Policy) (*Client, context.Context, func()) {
	t.Helper()
	target := Target{"node-1", 2, "bufnet"}
	l := bufconn.Listen(1 << 20)
	opts := ServerOptions(target, func(ctx context.Context, method string, call *wire.Call) error {
		if call.TargetId < 0 {
			return ErrClosed
		}
		return nil
	})
	if policy.Tracer != nil {
		opts = append(opts, TraceServerOptions(policy.Tracer)...)
	}
	srv := grpc.NewServer(opts...)
	grpc_health_v1.RegisterHealthServer(srv, service)
	if service.deliver != nil {
		if err := RegisterPush(srv, service.deliver); err != nil {
			t.Fatal(err)
		}
	} else {
		wire.RegisterGatewayPushServer(srv, service)
	}
	go func() { _ = srv.Serve(l) }()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(func() { cancel(); srv.Stop(); _ = l.Close() })
	first := make(chan net.Conn, 1)
	var once sync.Once
	c, err := Dial(ctx, target, policy, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithBlock(),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			conn, err := l.DialContext(ctx)
			if err == nil {
				once.Do(func() { first <- conn })
			}
			return conn, err
		}))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	conn := <-first
	return c, ctx, func() {
		t.Helper()
		if err := conn.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

const method = "/grpc.health.v1.Health/Check"

func BenchmarkCallMetadata(b *testing.B) {
	c := Client{target: Target{InstanceID: "player-01", Generation: 7}}
	player := &wire.Reference{Kind: "mote.cluster.v1.PlayerActor", Id: 10001}
	bag := &wire.Reference{Kind: "mote.cluster.v1.BagActor", Id: 10001}
	ctx := WithCall(context.Background(), &wire.Call{Caller: bag, Origin: player, TargetId: 10002,
		Stack: []*wire.Reference{player, bag}, CallId: 1, RequestId: 2})
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := c.outgoing(ctx); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkPushBatch64(b *testing.B) {
	q := queue{gaps: map[bindingKey]bool{}}
	_ = q.cfg.defaults()
	u := update(1)
	u.Payload = make([]byte, 256)
	b.ReportAllocs()
	b.SetBytes(64 * 256)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		for j := 0; j < 64; j++ {
			if err := q.appendUpdate(u, time.Now(), time.Time{}); err != nil {
				b.Fatal(err)
			}
		}
		for q.stats.Items > 0 {
			batch, _ := q.take(time.Now)
			q.stats.Items -= len(batch.Updates)
			q.stats.Bytes -= q.pending[0].charge
			q.pending = q.pending[:0]
			q.stats.Pending = 0
		}
	}
}

func TestPooledClientsShareLimits(t *testing.T) {
	started, release := make(chan struct{}), make(chan struct{})
	service := &testServer{check: func(ctx context.Context, name string) error {
		if name == "hold" {
			close(started)
			select {
			case <-release:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return nil
	}}
	c, ctx := connected(t, service, Policy{Connections: 2, MaxInFlight: 1})
	client := grpc_health_v1.NewHealthClient(c.Conn())
	check := func(name string) error {
		_, err := client.Check(ctx, &grpc_health_v1.HealthCheckRequest{Service: name})
		return err
	}
	first := make(chan error, 1)
	go func() { first <- check("hold") }()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if err := check(""); !errors.Is(err, ErrBusy) {
		t.Fatal(err)
	}
	close(release)
	if err := <-first; err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		if err := check(""); err != nil {
			t.Fatal(err)
		}
	}
	if len(c.conns) != 2 || c.next.Load() != 4 || c.Stats(method).Completed != 3 {
		t.Fatalf("多连接统计异常 %+v", c.Stats(method))
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	if err := check(""); !errors.Is(err, ErrClosed) {
		t.Fatal(err)
	}
}

func TestUnsampledTracePropagation(t *testing.T) {
	recorder := tracetest.NewSpanRecorder()
	tp := sdk.NewTracerProvider(sdk.WithSpanProcessor(recorder))
	defer tp.Shutdown(context.Background())
	tr := oteltracing.Wrap(tp.Tracer("test"), tracing.Transport)
	state, err := trace.ParseTraceState("vendor=test")
	if err != nil {
		t.Fatal(err)
	}
	sc := trace.NewSpanContext(trace.SpanContextConfig{TraceID: trace.TraceID{1}, SpanID: trace.SpanID{2}, TraceState: state})
	c, base := connected(t, &testServer{check: func(ctx context.Context, _ string) error {
		if !trace.SpanContextFromContext(ctx).Equal(sc.WithRemote(true)) {
			return errors.New("未采样的 RPC 上下文丢失或被重建")
		}
		return nil
	}}, Policy{Tracer: tr})
	ctx := trace.ContextWithSpanContext(base, sc)
	if _, err := grpc_health_v1.NewHealthClient(c.Conn()).Check(ctx, &grpc_health_v1.HealthCheckRequest{}); err != nil {
		t.Fatal(err)
	}
	if len(recorder.Ended()) != 0 {
		t.Fatal("未采样的 RPC 不应产生记录")
	}
}

func spanAttr(span sdk.ReadOnlySpan, name string) string {
	for _, kv := range span.Attributes() {
		if string(kv.Key) == name {
			return kv.Value.Emit()
		}
	}
	return ""
}

func TestRPCSpanResults(t *testing.T) {
	recorder := tracetest.NewSpanRecorder()
	tp := sdk.NewTracerProvider(sdk.WithSpanProcessor(recorder))
	defer tp.Shutdown(context.Background())
	tr := oteltracing.Wrap(tp.Tracer("test"), tracing.Group)
	c, base := connected(t, &testServer{check: func(ctx context.Context, name string) error {
		switch name {
		case "business":
			return status.Error(codes.InvalidArgument, "private-message")
		case "timeout":
			return status.Error(codes.DeadlineExceeded, "private-message")
		case "unavailable":
			return status.Error(codes.Unavailable, "private-message")
		}
		return nil
	}}, Policy{Tracer: tr, MaxInFlight: 1})
	health := grpc_health_v1.NewHealthClient(c.Conn())
	run := func(ctx context.Context, name, phase, result string, stage Stage, code codes.Code, server bool) {
		t.Helper()
		before := len(recorder.Ended())
		_, err := health.Check(ctx, &grpc_health_v1.HealthCheckRequest{Service: name})
		if StageOf(err) != stage || (err == nil) != (result == "ok") {
			t.Fatalf("%s 投递结果异常 %v", name, err)
		}
		spans := recorder.Ended()[before:]
		if len(spans) == 0 || len(spans) > 2 || (len(spans) == 2) != server {
			t.Fatalf("%s 记录数量异常 %d", name, len(spans))
		}
		for _, s := range spans {
			wantPhase := phase
			if s.SpanKind() == trace.SpanKindServer {
				wantPhase = "handler"
			}
			if spanAttr(s, "mote.rpc.result") != result || spanAttr(s, "mote.rpc.phase") != wantPhase ||
				spanAttr(s, "mote.rpc.stage") != stageNames[stage] || spanAttr(s, "rpc.grpc.status_code") != strconv.Itoa(int(code)) ||
				s.Status().Description != "" || len(s.Events()) != 0 || (s.Status().Code == otelcodes.Error) != (err != nil) {
				t.Fatalf("%s %s 属性或状态错误 %v %v", name, s.SpanKind(), s.Attributes(), s.Status())
			}
		}
	}
	run(base, "success", "invoke", "ok", Completed, codes.OK, true)
	run(base, "business", "invoke", "application_error", Completed, codes.InvalidArgument, true)
	run(WithCall(base, &wire.Call{TargetId: -1}), "reject", "invoke", "rejected", NotExecuted, codes.PermissionDenied, false)
	run(WithCall(base, &wire.Call{Stack: make([]*wire.Reference, 17)}), "metadata", "prepare", "metadata_error", NotExecuted, codes.Unknown, false)
	ctx, cancel := context.WithCancel(base)
	cancel()
	run(ctx, "cancel", "admission", "canceled", NotExecuted, codes.Canceled, false)
	c.inFlight.Store(1)
	run(base, "busy", "admission", "busy", NotExecuted, codes.Unknown, false)
	c.inFlight.Store(0)
	run(base, "timeout", "invoke", "timeout", Unknown, codes.DeadlineExceeded, true)
	run(base, "unavailable", "invoke", "rpc_error", Unknown, codes.Unavailable, true)
}

// 验证传输层使用注入的传播器，不能在拦截器里写死 W3C。
type customProvider struct {
	tracing.Provider // 复用原有追踪器和粒度，仅替换消息头传播规则。
}

type markerKey struct{}

func (p customProvider) Propagator() propagation.TextMapPropagator { return p }
func (customProvider) Fields() []string                            { return []string{"x-mote-test"} }
func (customProvider) Inject(_ context.Context, carrier propagation.TextMapCarrier) {
	carrier.Set("x-mote-test", "injected")
}
func (customProvider) Extract(ctx context.Context, carrier propagation.TextMapCarrier) context.Context {
	return context.WithValue(ctx, markerKey{}, carrier.Get("x-mote-test"))
}

func TestCustomTraceProvider(t *testing.T) {
	tp := sdk.NewTracerProvider()
	defer tp.Shutdown(context.Background())
	tr := customProvider{oteltracing.Wrap(tp.Tracer("custom"), tracing.Transport)}
	c, ctx := connected(t, &testServer{check: func(ctx context.Context, _ string) error {
		if ctx.Value(markerKey{}) != "injected" || len(metadata.ValueFromIncomingContext(ctx, "traceparent")) != 0 {
			return errors.New("未使用插件传播器")
		}
		return nil
	}}, Policy{Tracer: tr})
	if _, err := grpc_health_v1.NewHealthClient(c.Conn()).Check(ctx, &grpc_health_v1.HealthCheckRequest{}); err != nil {
		t.Fatal(err)
	}
}

func TestTracePropagation(t *testing.T) {
	recorder := tracetest.NewSpanRecorder()
	tp := sdk.NewTracerProvider(sdk.WithSpanProcessor(recorder))
	defer tp.Shutdown(context.Background())
	tr := oteltracing.Wrap(tp.Tracer("test"), tracing.Group)
	c, base := connected(t, &testServer{check: func(ctx context.Context, _ string) error {
		if len(metadata.ValueFromIncomingContext(ctx, "private")) != 0 || len(metadata.ValueFromIncomingContext(ctx, "baggage")) != 0 || CallFrom(ctx).GetCallId() != 88 {
			return errors.New("unexpected metadata")
		}
		return nil
	}}, Policy{Tracer: tr})
	ctx, root := tr.Start(base, "root")
	ctx = metadata.AppendToOutgoingContext(WithCall(ctx, &wire.Call{CallId: 88}), "private", "token", "baggage", "foo=bar")
	_, err := grpc_health_v1.NewHealthClient(c.Conn()).Check(ctx, &grpc_health_v1.HealthCheckRequest{})
	root.End()
	if err != nil {
		t.Fatal(err)
	}
	spans := recorder.Ended()
	if len(spans) != 3 {
		t.Fatal("RPC 调用链不完整", len(spans))
	}
	srv, cli := spans[0], spans[1]
	if srv.SpanKind() != trace.SpanKindServer || cli.SpanKind() != trace.SpanKindClient || srv.SpanContext().TraceID() != root.SpanContext().TraceID() || !srv.Parent().IsRemote() || srv.Parent().SpanID() != cli.SpanContext().SpanID() || cli.Parent().SpanID() != root.SpanContext().SpanID() {
		t.Fatal("RPC 跨节点父子关系错误")
	}
}

func TestMetadataOwnership(t *testing.T) {
	c := Client{target: Target{InstanceID: "next", Generation: 3}}
	src := &wire.Call{TargetId: 1, Caller: &wire.Reference{Id: 2, Kind: "bag"}, Origin: &wire.Reference{Id: 3, Kind: "gateway"},
		RequestId: 4, CallId: 5, SessionEpoch: 6, ExecutionEpoch: 7, ShardEpoch: 8,
		Node: "old", Generation: 2, Stack: []*wire.Reference{{Id: 1, Kind: "player"}}}
	want := proto.Clone(src).(*wire.Call)
	ctx, err := c.outgoing(WithCall(context.Background(), src))
	if err != nil {
		t.Fatal(err)
	}
	if !proto.Equal(src, want) {
		t.Fatal("发送修改了原始元数据")
	}
	src.Stack[0].Id = 99
	src.Caller.Kind = "other"
	// 重复使用编码器，先前生成的标头必须独立。
	for i := 0; i < 32; i++ {
		if _, err = c.outgoing(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	md, _ := metadata.FromOutgoingContext(ctx)
	in, err := c.target.incoming(metadata.NewIncomingContext(context.Background(), md), method,
		func(context.Context, string, *wire.Call) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	want.Node, want.Generation = "next", 3
	if !proto.Equal(CallFrom(in), want) {
		t.Fatal(CallFrom(in))
	}
	src.Caller.Kind = string(make([]byte, maxCallBytes))
	if _, err = c.outgoing(WithCall(ctx, src)); err == nil {
		t.Fatal("允许了超大调用信息")
	}
}

func TestQueueWrapAndGap(t *testing.T) {
	q := queue{gaps: map[bindingKey]bool{}}
	_ = q.cfg.defaults()
	now := time.Now()
	appendRange := func(start, end int) {
		for id := start; id <= end; id++ {
			u := update(int64(id))
			if err := q.appendUpdate(u, now, time.Time{}); err != nil {
				t.Fatal(err)
			}
			u.Binding.SessionId = 0
			u.Payload[0] = 0
		}
	}
	appendRange(1, 60)
	q.flush = 50
	b, _ := q.take(func() time.Time { return now })
	if len(b.Updates) != 50 {
		t.Fatal(len(b.Updates))
	}
	appendRange(61, 110)
	q.gap(update(64).Binding)
	appendRange(111, 140)
	// 环形队列已经绕回并扩容，中间的缺口不能破坏其他绑定的顺序。
	next := int64(51)
	for q.queued > 0 {
		b, _ = q.take(func() time.Time { return now })
		for _, u := range b.Updates {
			if next == 64 {
				next++
			}
			if u.Binding.SessionId != next || string(u.Payload) != "data" {
				t.Fatal(next, u)
			}
			next++
		}
	}
	if next != 141 || q.stats.Items != 139 {
		t.Fatal(next, q.stats)
	}
	for _, e := range q.entries {
		if e.update != nil {
			t.Fatal("已出队消息未释放")
		}
	}
}

func TestResyncAndSplit(t *testing.T) {
	var received atomic.Int32
	service := &testServer{deliver: func(_ context.Context, u *wire.Update) error {
		if received.Add(1) == 1 {
			return ErrGap
		}
		if u.Parts != 2 || int32(u.Part) != received.Load()-2 {
			t.Error("快照分块顺序错误")
		}
		return nil
	}}
	c, ctx := connected(t, service, Policy{})
	gap := make(chan struct{}, 1)
	p, err := c.OpenPush(ctx, PushConfig{OnGap: func(*wire.Binding) { gap <- struct{}{} }})
	if err != nil {
		t.Fatal(err)
	}
	u := update(12)
	if err = p.Enqueue(u, time.Time{}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-gap:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if err = p.Enqueue(u, time.Time{}); !errors.Is(err, ErrGap) {
		t.Fatal(err)
	}
	u.Parts = 1
	u.Payload = make([]byte, chunkSize+1)
	if err = p.Enqueue(u, time.Time{}); err != nil {
		t.Fatal(err)
	}
	if err = p.Drain(ctx); err != nil {
		t.Fatal(err)
	}
	if received.Load() != 3 || p.Stats().Gaps != 1 {
		t.Fatal(received.Load(), p.Stats())
	}
}

func TestBatchTriggers(t *testing.T) {
	start := time.Now()
	for _, reason := range []string{"bytes", "deadline", "flush", "age", "empty", "expired"} {
		t.Run(reason, func(t *testing.T) {
			q := queue{gaps: map[bindingKey]bool{}}
			_ = q.cfg.defaults()
			for i := 0; i < 3; i++ {
				u := update(int64(i))
				var deadline time.Time
				switch reason {
				case "bytes":
					u.Payload = make([]byte, byteLimit/2)
				case "deadline", "expired":
					deadline = start.Add(reserve)
				case "flush":
					q.flush = 1
				}
				if err := q.appendUpdate(u, start, deadline); err != nil {
					t.Fatal(err)
				}
			}
			ticks := 0
			b, missing := q.take(func() time.Time {
				ticks++
				if reason == "expired" || reason == "age" && ticks > 2 {
					return start.Add(time.Millisecond)
				}
				return start
			})
			if reason == "expired" {
				if missing == nil || b != nil || q.stats.Expired != 1 || q.stats.Items != 2 {
					t.Fatal(q.stats)
				}
				return
			}
			want := 1
			if reason == "empty" {
				want = 3
			}
			if len(b.Updates) != want || q.pending[0].sample.Reason != reason {
				t.Fatal(b, q.pending)
			}
		})
	}
}

func TestInvalidAckAndNewStream(t *testing.T) {
	recorder := tracetest.NewSpanRecorder()
	tp := sdk.NewTracerProvider(sdk.WithSpanProcessor(recorder))
	defer tp.Shutdown(context.Background())
	var attempts atomic.Int32
	c, ctx := connected(t, &testServer{push: func(s wire.GatewayPush_PushServer) error {
		for {
			b, err := s.Recv()
			if err != nil {
				return err
			}
			seq := b.Sequence
			switch attempts.Add(1) {
			case 1:
				seq = 0
			case 2:
				seq++
			}
			if err = s.Send(&wire.PushAck{Sequence: seq}); err != nil {
				return err
			}
		}
	}}, Policy{Tracer: oteltracing.Wrap(tp.Tracer("test"), tracing.Group)})
	for i, want := range []error{ErrInvalidAck, ErrInvalidAck, nil} {
		p, err := c.OpenPush(ctx, PushConfig{})
		if err != nil {
			t.Fatal(err)
		}
		if err = p.Enqueue(update(1), time.Time{}); err != nil {
			t.Fatal(err)
		}
		err = p.Drain(ctx)
		if !errors.Is(err, want) {
			t.Fatalf("第 %d 次建流，预期 %v，实际 %v", i+1, want, err)
		}
		if s := p.Stats(); want != nil && (s.Acked != 0 || s.Gaps != 1 || s.Items != 0) {
			t.Fatalf("非法确认不能推进进度，断流后应通知补快照 %+v", s)
		}
	}
	var results []string
	for _, span := range recorder.Ended() {
		if span.SpanKind() == trace.SpanKindClient {
			results = append(results, spanAttr(span, "mote.rpc.phase")+"/"+spanAttr(span, "mote.rpc.result"))
		}
	}
	if len(results) != 3 || results[0] != "ack/invalid_ack" || results[1] != results[0] || results[2] != "stream/ok" {
		t.Fatal(results)
	}
}

func TestUnary(t *testing.T) {
	var calls atomic.Int32
	var observed atomic.Int32
	service := &testServer{check: func(ctx context.Context, name string) error {
		calls.Add(1)
		if CallFrom(ctx).CallId != 11 || len(metadata.ValueFromIncomingContext(ctx, "spoof")) != 0 {
			t.Error("调用信息未隔离")
		}
		switch name {
		case "拒绝":
			return status.Error(codes.InvalidArgument, "denied")
		case "断连":
			return status.Error(codes.Unavailable, "lost")
		}
		return nil
	}}
	c, ctx := connected(t, service, Policy{Observe: func(r Result) { observed.Add(1) }})
	run := func(ctx context.Context, name string) error {
		_, err := grpc_health_v1.NewHealthClient(c.Conn()).Check(ctx, &grpc_health_v1.HealthCheckRequest{Service: name})
		return err
	}
	ctx = metadata.AppendToOutgoingContext(ctx, "spoof", "unsafe", callHeader, "forged")
	bad := run(WithCall(ctx, &wire.Call{TargetId: -1}), "")
	if status.Code(bad) != codes.PermissionDenied || StageOf(bad) != NotExecuted || calls.Load() != 0 {
		t.Fatal(bad)
	}
	ctx = WithCall(ctx, &wire.Call{CallId: 11})
	if err := run(ctx, ""); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 8; i++ {
		if err := run(ctx, "拒绝"); StageOf(err) != Completed || status.Code(err) != codes.InvalidArgument {
			t.Fatal(err)
		}
	}
	for i := 0; i < 5; i++ {
		if err := run(ctx, "断连"); StageOf(err) != Unknown || status.Code(err) != codes.Unavailable {
			t.Fatal(err)
		}
	}
	if err := run(ctx, ""); !errors.Is(err, ErrOpen) || StageOf(err) != NotExecuted {
		t.Fatal(err)
	}
	s := c.Stats(method)
	if s.State != Open || s.Faults != 5 || s.Completed != 9 || s.NotExecuted != 2 || s.Active != 0 || s.Denied != 1 || calls.Load() != 14 || observed.Load() != 16 {
		t.Fatalf("%+v", s)
	}
	if c.Stats("/other").State != Closed {
		t.Fatal("熔断范围错误")
	}
}

func TestBusyAndTimeout(t *testing.T) {
	entered := make(chan struct{}, 1)
	c, ctx := connected(t, &testServer{check: func(ctx context.Context, _ string) error {
		entered <- struct{}{}
		<-ctx.Done()
		return ctx.Err()
	}}, Policy{MaxInFlight: 1, Timeout: 250 * time.Millisecond})
	check := func() error {
		_, err := grpc_health_v1.NewHealthClient(c.Conn()).Check(ctx, &grpc_health_v1.HealthCheckRequest{})
		return err
	}
	result := make(chan error, 1)
	go func() { result <- check() }()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if err := check(); !errors.Is(err, ErrBusy) || StageOf(err) != NotExecuted {
		t.Fatal(err)
	}
	if err := <-result; StageOf(err) != Unknown || status.Code(err) != codes.DeadlineExceeded {
		t.Fatal(err)
	}
	if s := c.Stats(method); s.Active != 0 || s.Faults != 1 || s.Denied != 1 {
		t.Fatal(s)
	}
}

func TestBreaker(t *testing.T) {
	var b breaker
	transitions := 0
	b.change = func(_ string, _, _ State, _ error) { transitions++; b.mu.Lock(); b.mu.Unlock() }
	now := clockStart
	for i := 0; i < 20; i++ {
		epoch, ok := b.acquire(now)
		if !ok {
			t.Fatal(i)
		}
		o := healthy
		if i%2 == 1 {
			o = fault
		}
		b.record(epoch, now, o, nil, false)
	}
	if _, ok := b.acquire(now); ok {
		t.Fatal("比例熔断未触发")
	}
	now = now.Add(4 * time.Second)
	var wg sync.WaitGroup
	var count atomic.Int32
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, ok := b.acquire(now); ok {
				count.Add(1)
			}
		}()
	}
	wg.Wait()
	if count.Load() != 1 {
		t.Fatal(count.Load())
	}
	b.record(0, now, healthy, nil, false)
	if b.successes != 0 {
		t.Fatal("旧结果进入半开")
	}
	b.record(b.epoch, now, ignored, nil, false)
	for i := 0; i < 2; i++ {
		epoch, ok := b.acquire(now)
		if !ok {
			t.Fatal(i)
		}
		b.record(epoch, now, healthy, nil, false)
	}
	if b.state != Closed || transitions != 3 {
		t.Fatal(b.state, transitions)
	}
}

func update(id int64) *wire.Update {
	return &wire.Update{Binding: &wire.Binding{SessionId: id, SessionEpoch: 4, InstanceId: 13, MapEpoch: 7}, Payload: []byte("data")}
}

func TestTakeReady(t *testing.T) {
	now := time.Now()
	q := queue{gaps: map[bindingKey]bool{}}
	_ = q.cfg.defaults()
	for i := 0; i < 130; i++ {
		if err := q.appendUpdate(update(int64(i)), now, time.Time{}); err != nil {
			t.Fatal(err)
		}
	}
	for i, want := range []int{64, 64, 2} {
		batch, _ := q.take(func() time.Time { return now.Add(time.Millisecond) })
		if len(batch.Updates) != want || proto.Size(batch) != q.pending[i].sample.Bytes {
			t.Fatal(i, batch)
		}
	}
	if q.pending[2].sample.Reason != "age" {
		t.Fatal(q.pending)
	}
}

func TestPushAndDrain(t *testing.T) {
	var count atomic.Int64
	service := &testServer{push: func(stream wire.GatewayPush_PushServer) error {
		for {
			b, err := stream.Recv()
			if err != nil {
				return err
			}
			if len(b.Updates) > 64 {
				t.Error("超过批量上限")
			}
			for _, u := range b.Updates {
				if u.Payload[0] != 'd' {
					t.Error("未复制数据")
				}
				count.Add(1)
			}
			if err = stream.Send(&wire.PushAck{Sequence: b.Sequence}); err != nil {
				return err
			}
		}
	}}
	c, ctx := connected(t, service, Policy{})
	p, err := c.OpenPush(ctx, PushConfig{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = c.OpenPush(ctx, PushConfig{}); !errors.Is(err, ErrBusy) {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				u := update(int64(j))
				if err := p.Enqueue(u, time.Time{}); err != nil {
					t.Error(err)
				}
				u.Payload[0] = 'x'
				if j%20 == 0 {
					p.Flush()
				}
			}
		}()
	}
	wg.Wait()
	if err = p.Drain(ctx); err != nil {
		t.Fatal(err)
	}
	if err = p.Enqueue(update(4), time.Time{}); !errors.Is(err, ErrClosed) {
		t.Fatal(err)
	}
	if s := p.Stats(); s.Items != 0 || s.Bytes != 0 || s.Batches != s.Acked || count.Load() != 400 {
		t.Fatal(s, count.Load())
	}
}

func TestSlowGateway(t *testing.T) {
	var gaps atomic.Int32
	c, ctx := connected(t, &testServer{push: func(stream wire.GatewayPush_PushServer) error {
		<-stream.Context().Done()
		return stream.Context().Err()
	}}, Policy{})
	p, err := c.OpenPush(ctx, PushConfig{QueueSize: 1, MaxPending: 1, AckTimeout: 200 * time.Millisecond, OnGap: func(*wire.Binding) { gaps.Add(1) }})
	if err != nil {
		t.Fatal(err)
	}
	if err = p.Enqueue(update(1), time.Time{}); err != nil {
		t.Fatal(err)
	}
	if err = p.Enqueue(update(2), time.Time{}); !errors.Is(err, ErrBusy) {
		t.Fatal(err)
	}
	if err = p.Wait(); !errors.Is(err, ErrAckTimeout) {
		t.Fatal(err)
	}
	if s := c.Stats(wire.GatewayPush_Push_FullMethodName); s.Faults != 1 || s.Active != 0 || gaps.Load() != 2 {
		t.Fatal(s, gaps.Load())
	}
}
