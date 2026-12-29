package mq

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/mimis-s/mote/framework/actor"
	"github.com/mimis-s/mote/framework/app"
	"github.com/mimis-s/mote/framework/di"
	"github.com/mimis-s/mote/framework/event"
	"github.com/mimis-s/mote/framework/router"
	"github.com/mimis-s/mote/framework/tracing"
	"github.com/mimis-s/mote/internal/testkit"
	"github.com/mimis-s/mote/plugins/oteltracing"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	sdk "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

type opened struct {
	event.GlobalEvent // 普通广播。
}
type settled struct {
	event.GlobalEvent `event:"MatchFinished"` // 稳定的协议名称。
	event.Reliable                            // 各逻辑服务各自处理。
	MatchID           int64                   // 选取公共组的编号。
}

func (e settled) EventActorID() int64 { return e.MatchID }

type notify struct {
	event.TargetedEvent // 普通定向消息。
}
type reward struct {
	event.TargetedEvent       // 只允许网关分发。
	event.Reliable            // 失败重试。
	Amount              int64 // 奖励值，负数模拟永久失败。
}

type result struct {
	id     int64     // 消息编号。
	self   actor.Ref // 最终接收者。
	caller actor.Ref // 进入 Player 的网关或全局事件入口。
	value  int64     // 业务值。
}
type receiver struct {
	out chan result // 收集本节点实际收到的消息。
}

func (a *receiver) record(c actor.Context, v int64) error {
	a.out <- result{event.ID(c), c.Self(), c.Caller(), v}
	return nil
}
func (a *receiver) open(c actor.Context, _ opened) error    { return a.record(c, 0) }
func (a *receiver) settle(c actor.Context, e settled) error { return a.record(c, e.MatchID) }
func (a *receiver) notice(c actor.Context, _ notify) error  { return a.record(c, 0) }
func (a *receiver) grant(c actor.Context, e reward) error {
	if e.Amount < 0 {
		return errors.New("拒绝负数奖励")
	}
	return a.record(c, e.Amount)
}

type service struct {
	name  string        // 逻辑服务名。
	role  actor.Role    // 执行组角色。
	kind  string        // 处理者类型。
	out   chan result   // 测试回执。
	scope *di.Container // 从测试作用域取发布函数。
}

func (s *service) Name() string { return s.name }
func (s *service) Register(scope *di.Container) error {
	s.scope = scope
	return scope.Add(di.ScopeProvide(actor.LimitSection("limits")))
}
func (s *service) Declare() (app.Declaration, error) {
	var subs []actor.Subscription[receiver]
	switch s.role {
	case actor.Public:
		subs = []actor.Subscription[receiver]{actor.On((*receiver).open), actor.On((*receiver).settle)}
	case actor.Player:
		subs = []actor.Subscription[receiver]{actor.On((*receiver).notice), actor.On((*receiver).grant)}
	}
	member := actor.Factory(s.kind, func(context.Context, int64, *struct{}) (*receiver, error) { return &receiver{s.out}, nil }, subs...)
	return actor.Declare(router.Balanced, actor.Definition{Role: s.role, Members: []actor.Member{member}})
}

func setup(t *testing.T, url string, mode app.Mode, enabled []string, dispatch GatewayDispatch, providers ...di.Provider) (*app.Application, *service, chan result) {
	t.Helper()
	out := make(chan result, 32)
	gate := &service{name: "gateway", kind: "Session", role: actor.Gateway, out: out}
	player := &service{name: "player", kind: "Bag", role: actor.Player, out: out}
	rank := &service{name: "rank", kind: "Rank", role: actor.Public, out: out}
	record := &service{name: "record", kind: "Record", role: actor.Public, out: out}
	b := app.NewBuilder().WithMode(mode).Add(di.Single[*actor.Runtime]()).AddService(rank, record, player, gate)
	b.Add(providers...)
	if dispatch != nil {
		b.Add(di.Supply(dispatch))
	}
	if len(enabled) > 0 {
		b.WithServices(enabled...)
	}
	Register(b, Config{URL: url, Namespace: "mote.test", Replicas: 1, Workers: 1, Timeout: time.Second, Attempts: 2, RetryDelay: 25 * time.Millisecond})
	a, err := b.Build()
	must(t, err)
	t.Cleanup(func() { must(t, a.Stop(context.Background())) })
	if len(enabled) == 0 || enabled[0] == "gateway" {
		return a, gate, out
	}
	if enabled[0] == "player" {
		return a, player, out
	}
	return a, rank, out
}

func receive(t *testing.T, out chan result) result {
	t.Helper()
	select {
	case v := <-out:
		return v
	case <-time.After(5 * time.Second):
		t.Fatal("未收到事件")
		return result{}
	}
}

func resolve[T any](t *testing.T, s *service) T {
	t.Helper()
	v, err := di.Resolve[T](s.scope)
	must(t, err)
	return v
}

func TestEventContracts(t *testing.T) {
	newReceiver := func(context.Context, int64, *struct{}) (*receiver, error) { return new(receiver), nil }
	for _, role := range []actor.Role{actor.Gateway, actor.Public} {
		_, err := actor.Declare(router.Balanced, actor.Definition{Role: role, Members: []actor.Member{
			actor.Factory("Bad", newReceiver, actor.On((*receiver).grant)),
		}})
		if !errors.Is(err, actor.ErrForbidden) {
			t.Fatal(role, err)
		}
	}
	_, err := actor.Declare(router.Balanced, actor.Definition{Role: actor.Player, Members: []actor.Member{
		actor.Factory("Bag", newReceiver, actor.On((*receiver).grant)),
		actor.Factory("Hero", newReceiver, actor.On((*receiver).grant)),
	}})
	if !errors.Is(err, actor.ErrInvalidRequest) {
		t.Fatal("同一可靠事件无法确定唯一的处理者", err)
	}
	ctx := WithPublisher(context.Background(), func(_ context.Context, d event.Type, m event.Message) error {
		if d.Name != "MatchFinished" || !d.Reliable || m.ID != 123 || m.PlayerID != 0 {
			t.Fatal(d, m)
		}
		return nil
	})
	must(t, PublishGlobal(ctx, settled{MatchID: 42}, 123))
	for _, err := range []error{PublishGlobal(ctx, &opened{}, 1), PublishTargeted(ctx, 0, notify{}, 1), PublishGlobal(ctx, opened{}, 0), PublishGlobal(ctx, opened{}, 1, 2)} {
		if !errors.Is(err, event.ErrInvalid) {
			t.Fatal(err)
		}
	}
}

func TestForceSampleActorEvent(t *testing.T) {
	out := make(chan result, 4)
	gate := &service{name: "gateway", kind: "Session", role: actor.Gateway, out: out}
	rank := &service{name: "rank", kind: "Rank", role: actor.Public, out: out}
	b := app.NewBuilder().WithMode(app.Standalone).Add(di.Single[*actor.Runtime]()).AddService(gate, rank)
	path := filepath.Join(t.TempDir(), "trace.jsonl")
	zero := 0.0
	oteltracing.Register(b, oteltracing.Config{TraceFile: path, SampleRatio: &zero})
	Register(b, Config{URL: testkit.NATS(t), Namespace: "mote.force", Workers: 1})
	a, err := b.Build()
	must(t, err)
	ctx := context.Background()
	must(t, a.Start(ctx))
	t.Cleanup(func() { must(t, a.Stop(ctx)) })
	ref := actor.Ref{Kind: "Session", ID: 1}
	r := resolve[*actor.Runtime](t, gate)
	var parent trace.SpanContext
	must(t, r.Run(ctx, actor.Request{Self: ref, Origin: ref, RequestID: 1}, func(_ any, c actor.Context) error {
		parent = trace.SpanContextFromContext(c)
		if err := PublishGlobal(tracing.ForceSample(c), settled{MatchID: 11}, 1); err != nil {
			return err
		}
		return PublishGlobal(c, opened{}, 2)
	}))
	for range 2 {
		receive(t, out)
	}
	must(t, a.Stop(ctx))
	data, err := os.ReadFile(path)
	must(t, err)
	if !parent.IsValid() || parent.IsSampled() {
		t.Fatal("事件强制采样不应改变入口决定")
	}
	spans := map[string]string{}
	parents := map[string]string{}
	dec := json.NewDecoder(bytes.NewReader(data))
	for dec.More() {
		var line struct {
			Name   string `json:"name"`           // 操作名。
			Trace  string `json:"trace_id"`       // 原始 Actor 链路。
			Span   string `json:"span_id"`        // 本次操作。
			Parent string `json:"parent_span_id"` // 父操作。
		}
		must(t, dec.Decode(&line))
		if line.Trace != parent.TraceID().String() || line.Span == "" || spans[line.Name] != "" {
			t.Fatal(string(data))
		}
		spans[line.Name], parents[line.Name] = line.Span, line.Parent
	}
	if len(spans) != 3 || parents["mq.publish MatchFinished"] != parent.SpanID().String() ||
		parents["mq.consume MatchFinished"] != spans["mq.publish MatchFinished"] ||
		parents["actor.dispatch Rank"] != spans["mq.consume MatchFinished"] {
		t.Fatalf("应只记录标记事件及其下游 %s", data)
	}
}

func TestNATSUnsampledTracePropagation(t *testing.T) {
	recorder := tracetest.NewSpanRecorder()
	tp := sdk.NewTracerProvider(sdk.WithSpanProcessor(recorder))
	defer tp.Shutdown(context.Background())
	tr := oteltracing.Wrap(tp.Tracer("test"), tracing.Transport)
	state, err := trace.ParseTraceState("vendor=test")
	must(t, err)
	sc := trace.NewSpanContext(trace.SpanContextConfig{TraceID: trace.TraceID{1}, SpanID: trace.SpanID{2}, TraceState: state})
	delivered := make(chan trace.SpanContext, 2)
	a, s, _ := setup(t, testkit.NATS(t), app.Cluster, []string{"gateway"}, func(ctx context.Context, _ actor.EventRoute, _ event.Message) error {
		delivered <- trace.SpanContextFromContext(ctx)
		return nil
	}, di.Supply[tracing.Provider](tr))
	ctx := context.Background()
	must(t, a.Start(ctx))
	pub := WithPublisher(trace.ContextWithSpanContext(ctx, sc), resolve[event.Publisher](t, s))
	// 分别覆盖 Core NATS 和 JetStream。
	must(t, PublishTargeted(pub, 55, notify{}, 91))
	must(t, PublishTargeted(pub, 55, reward{Amount: 1}, 92))
	for range 2 {
		select {
		case got := <-delivered:
			if !got.Equal(sc.WithRemote(true)) {
				t.Fatal("未采样的 NATS 上下文丢失或被重建")
			}
		case <-time.After(5 * time.Second):
			t.Fatal("未收到事件")
		}
	}
	must(t, a.Stop(ctx))
	if len(recorder.Ended()) != 0 {
		t.Fatal("未采样的 MQ 不应产生记录")
	}
}

func TestNATSTracing(t *testing.T) {
	recorder := tracetest.NewSpanRecorder()
	tp := sdk.NewTracerProvider(sdk.WithSpanProcessor(recorder))
	defer tp.Shutdown(context.Background())
	tr := oteltracing.Wrap(tp.Tracer("test"), tracing.Group)
	url := testkit.NATS(t)
	a, s, out := setup(t, url, app.Standalone, nil, nil, di.Supply[tracing.Provider](tr))
	ctx := context.Background()
	must(t, a.Start(ctx))
	pub := WithPublisher(ctx, resolve[event.Publisher](t, s))
	must(t, PublishGlobal(pub, opened{}, 91))
	for range 2 {
		receive(t, out)
	}
	must(t, PublishGlobal(pub, settled{MatchID: 51}, 92))
	for range 2 {
		receive(t, out)
	}
	// 业务失败后每次重投都要保留原发布者，但各自生成独立消费记录。
	must(t, PublishTargeted(pub, 55, reward{Amount: -1}, 93))
	stats := resolve[Snapshot](t, s)
	for end := time.Now().Add(5 * time.Second); time.Now().Before(end) && stats().Dead == 0; {
		time.Sleep(time.Millisecond)
	}
	must(t, a.Stop(ctx))
	var source trace.SpanID
	var retries []sdk.ReadOnlySpan
	for _, span := range recorder.Ended() {
		switch span.Name() {
		case "mq.publish reward":
			source = span.SpanContext().SpanID()
		case "mq.consume reward":
			retries = append(retries, span)
		}
	}
	if !source.IsValid() || len(retries) != 2 || retries[0].Parent().SpanID() != source || retries[1].Parent().SpanID() != source || retries[0].SpanContext().SpanID() == retries[1].SpanContext().SpanID() {
		t.Fatal("重投链路不完整")
	}
	for _, name := range []string{"opened", "MatchFinished"} {
		var producer, consumer sdk.ReadOnlySpan
		for _, span := range recorder.Ended() {
			if span.Name() == "mq.publish "+name {
				producer = span
			}
			if span.Name() == "mq.consume "+name {
				consumer = span
			}
		}
		if producer == nil || consumer == nil || producer.SpanKind() != trace.SpanKindProducer || consumer.SpanKind() != trace.SpanKindConsumer || !consumer.Parent().IsRemote() || consumer.Parent().SpanID() != producer.SpanContext().SpanID() {
			t.Fatalf("NATS 未传递 %s 的父级", name)
		}
		found := false
		for _, span := range recorder.Ended() {
			if (span.Name() == "actor.dispatch Rank" || span.Name() == "actor.dispatch Record") && span.Parent().SpanID() == consumer.SpanContext().SpanID() && span.SpanContext().TraceID() == producer.SpanContext().TraceID() {
				found = true
			}
		}
		if !found {
			t.Fatalf("事件 %s 的 Actor 调用丢失上下文", name)
		}
	}
}

func TestNATSConsumerConflict(t *testing.T) {
	url := testkit.NATS(t)
	ctx := context.Background()
	nc, err := nats.Connect(url)
	must(t, err)
	defer nc.Close()
	js, err := jetstream.New(nc)
	must(t, err)
	a, _, _ := setup(t, url, app.Cluster, []string{"player"}, nil)
	must(t, a.Start(ctx))
	const filter = "mote.test.global.reliable.Older"
	consumer, err := js.CreateConsumer(ctx, "mote-test_GLOBAL", jetstream.ConsumerConfig{Durable: "service_rank", FilterSubject: filter, AckPolicy: jetstream.AckExplicitPolicy})
	must(t, err)
	b, _, _ := setup(t, url, app.Cluster, []string{"rank"}, nil)
	if err = b.Start(ctx); err == nil {
		t.Fatal("不应覆盖已有过滤条件")
	}
	info, err := consumer.Info(ctx)
	must(t, err)
	if info.Config.FilterSubject != filter {
		t.Fatal("已有订阅被修改")
	}
}

func TestNATSDelivery(t *testing.T) {
	url := testkit.NATS(t)
	a, s, out := setup(t, url, app.Standalone, nil, nil)
	ctx := context.Background()
	must(t, a.Start(ctx))
	pub := WithPublisher(ctx, resolve[event.Publisher](t, s))
	must(t, PublishGlobal(pub, opened{}, 11))
	seen := make(map[string]bool)
	for range 2 {
		got := receive(t, out)
		if got.id != 11 || got.self.ID != 1 {
			t.Fatal(got)
		}
		seen[got.self.Kind] = true
	}
	if !seen["Rank"] || !seen["Record"] {
		t.Fatal(seen)
	}
	const big = int64(1<<56 + 123)
	for range 2 {
		must(t, PublishGlobal(pub, settled{MatchID: big}, 12))
	}
	seen = make(map[string]bool)
	for range 2 {
		got := receive(t, out)
		if got.id != 12 || got.self.ID != big || got.value != big {
			t.Fatal(got)
		}
		seen[got.self.Kind] = true
	}
	if !seen["Rank"] || !seen["Record"] {
		t.Fatal(seen)
	}
	must(t, PublishTargeted(pub, big, notify{}, 13))
	if got := receive(t, out); got.id != 13 || got.self.ID != big || got.caller.Kind != "Session" {
		t.Fatal(got)
	}
	// 通过 Actor 上下文直接发布，接收时仍然经过该玩家唯一的网关邮箱。
	ref := actor.Ref{Kind: "Session", ID: big}
	r := resolve[*actor.Runtime](t, s)
	must(t, r.Run(ctx, actor.Request{Self: ref, Origin: ref, RequestID: 33}, func(_ any, c actor.Context) error {
		return PublishTargeted(c, big, reward{Amount: big}, 14)
	}))
	if got := receive(t, out); got.id != 14 || got.self.Kind != "Bag" || got.self.ID != big || got.value != big || got.caller != ref {
		t.Fatal(got)
	}
	must(t, PublishTargeted(pub, big, reward{Amount: -1}, 15))
	stats := resolve[Snapshot](t, s)
	for end := time.Now().Add(5 * time.Second); time.Now().Before(end) && stats().Dead == 0; {
		time.Sleep(10 * time.Millisecond)
	}
	if v := stats(); v.Dead != 1 || v.Failed != 2 || v.Handled != 6 || v.Retried != 1 {
		t.Fatal(v)
	}
	nc, err := nats.Connect(url)
	must(t, err)
	defer nc.Close()
	js, err := jetstream.New(nc)
	must(t, err)
	stream, err := js.Stream(ctx, "mote-test_FAILED")
	must(t, err)
	raw, err := stream.GetLastMsgForSubject(ctx, "mote.test.failed.gateway")
	must(t, err)
	var failed failedMessage
	must(t, json.Unmarshal(raw.Data, &failed))
	var original event.Message
	must(t, json.Unmarshal(failed.Payload, &original))
	if original.ID != 15 || failed.Consumer != "gateway" {
		t.Fatal(original, failed)
	}
	must(t, a.Stop(ctx))
	if !errors.Is(PublishGlobal(pub, opened{}, 17), actor.ErrClosed) {
		t.Fatal("停服后仍然可发布")
	}
}

type pausedDirectory struct {
	publishing chan struct{} // 目录已开始发布，节点仍未就绪。
	result     chan error    // 控制目录发布成功或失败。
}

func (*pausedDirectory) Init(context.Context) error  { return nil }
func (*pausedDirectory) Start(context.Context) error { return nil }
func (*pausedDirectory) Stop(context.Context) error  { return nil }
func (*pausedDirectory) Lost() <-chan error          { return nil }
func (d *pausedDirectory) PublishServices(ctx context.Context, names []string) error {
	if len(names) == 0 {
		return nil
	}
	close(d.publishing)
	select {
	case err := <-d.result:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func TestNATSWaitForReady(t *testing.T) {
	url := testkit.NATS(t)
	for _, rollback := range []bool{false, true} {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		a, s, out := setup(t, url, app.Cluster, []string{"rank"}, nil, di.Single[*pausedDirectory]())
		d := resolve[*pausedDirectory](t, s)
		d.publishing, d.result = make(chan struct{}), make(chan error, 1)
		started := make(chan error, 1)
		go func() { started <- a.Start(ctx) }()
		select {
		case <-d.publishing:
		case err := <-started:
			t.Fatalf("未等待发布结果: %v", err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		pub := WithPublisher(ctx, resolve[event.Publisher](t, s))
		id := int64(101)
		if rollback {
			id += 10
		}
		must(t, PublishGlobal(pub, opened{}, id))
		must(t, PublishGlobal(pub, settled{MatchID: 8}, id+1))
		select {
		case got := <-out:
			t.Fatalf("未就绪时已经执行业务: %+v", got)
		case <-time.After(100 * time.Millisecond):
		}
		if rollback {
			failure := errors.New("目录发布失败")
			d.result <- failure
			if err := <-started; !errors.Is(err, failure) || errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("回滚没有正常结束: %v", err)
			}
			if len(out) != 0 {
				t.Fatal("回滚时执行了积压事件")
			}
			next, scope, delivered := setup(t, url, app.Cluster, []string{"rank"}, nil)
			must(t, next.Start(ctx))
			stats := resolve[Snapshot](t, scope)
			got := receive(t, delivered)
			must(t, next.Stop(ctx))
			if v := stats(); got.id != id+1 || v.Handled != 1 || v.Retried != 0 {
				t.Fatalf("回滚前不应拉取可靠事件: %+v, %+v", got, v)
			}
			continue
		}
		d.result <- nil
		must(t, <-started)
		first, second := receive(t, out), receive(t, out)
		if first.id == second.id || first.id+second.id != 2*id+1 {
			t.Fatalf("就绪后事件错误: %+v %+v", first, second)
		}
		must(t, a.Stop(ctx))
	}
}

func TestNATSSlowHandlerAckProgress(t *testing.T) {
	url := testkit.NATS(t)
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
	defer cancel()
	calls, release := make(chan int64, 4), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	a, s, _ := setup(t, url, app.Cluster, []string{"gateway"}, func(ctx context.Context, _ actor.EventRoute, m event.Message) error {
		calls <- m.ID
		<-release
		return nil
	})
	c := resolve[*client](t, s)
	c.cfg.Timeout, c.cfg.Workers = 250*time.Millisecond, 2
	must(t, a.Start(ctx))
	pub := WithPublisher(ctx, resolve[event.Publisher](t, s))
	must(t, PublishTargeted(pub, 7, reward{Amount: 1}, 81))
	select {
	case <-calls:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	// 跨过原始 AckWait，第二个 Worker 应仍在等待。
	select {
	case id := <-calls:
		t.Fatalf("续期期间重复处理 %d", id)
	case <-time.After(700 * time.Millisecond):
	}
	// 续期有上限，挂起的处理不得永久占有投递凭据。
	select {
	case id := <-calls:
		if id != 81 {
			t.Fatal(id)
		}
	case <-ctx.Done():
		t.Fatal("续期达到上限仍未重投")
	}
	unblock()
	must(t, a.Stop(ctx))
}

func TestNATSSharedConsumer(t *testing.T) {
	url := testkit.NATS(t)
	ctx := context.Background()
	a, s, one := setup(t, url, app.Cluster, []string{"rank"}, nil)
	b, _, two := setup(t, url, app.Cluster, []string{"rank"}, nil)
	must(t, a.Start(ctx))
	must(t, b.Start(ctx))
	pub := WithPublisher(ctx, resolve[event.Publisher](t, s))
	must(t, PublishGlobal(pub, opened{}, 21))
	if receive(t, one).id != 21 || receive(t, two).id != 21 {
		t.Fatal("普通广播未到达每个节点")
	}
	must(t, PublishGlobal(pub, settled{MatchID: 8}, 22))
	select {
	case <-one:
	case <-two:
	case <-time.After(5 * time.Second):
		t.Fatal("共享消费者未执行")
	}
	select {
	case <-one:
		t.Fatal("重复处理")
	case <-two:
		t.Fatal("重复处理")
	case <-time.After(150 * time.Millisecond):
	}
}

func TestNATSStopService(t *testing.T) {
	url := testkit.NATS(t)
	ctx := context.Background()
	a, s, out := setup(t, url, app.Standalone, nil, nil)
	must(t, a.Start(ctx))
	pub := WithPublisher(ctx, resolve[event.Publisher](t, s))
	must(t, a.StopService(ctx, "rank"))
	must(t, PublishGlobal(pub, settled{MatchID: 11}, 51))
	if got := receive(t, out); got.self.Kind != "Record" || got.id != 51 {
		t.Fatal(got)
	}
	// 排行服务恢复后从原来的持久消费者接管未完成的事件。
	b, _, next := setup(t, url, app.Cluster, []string{"rank"}, nil)
	must(t, b.Start(ctx))
	if got := receive(t, next); got.self.Kind != "Rank" || got.id != 51 {
		t.Fatal(got)
	}
}

func TestNATSGatewayOnly(t *testing.T) {
	url := testkit.NATS(t)
	ctx := context.Background()
	a, s, _ := setup(t, url, app.Cluster, []string{"player"}, nil)
	must(t, a.Start(ctx))
	pub := WithPublisher(ctx, resolve[event.Publisher](t, s))
	must(t, PublishTargeted(pub, 55, reward{Amount: 3}, 23))
	nc, err := nats.Connect(url)
	must(t, err)
	defer nc.Close()
	js, err := jetstream.New(nc)
	must(t, err)
	if _, err := js.Consumer(ctx, "mote-test_TARGET", "gateway"); !errors.Is(err, jetstream.ErrConsumerNotFound) {
		t.Fatal("Player 直接订阅了消息", err)
	}
	bad, _, _ := setup(t, url, app.Cluster, []string{"gateway"}, nil)
	if bad.Start(ctx) == nil {
		t.Fatal("集群缺少网关入口仍然启动")
	}
	calls := make(chan event.Message, 4)
	gate, _, _ := setup(t, url, app.Cluster, []string{"gateway"}, func(ctx context.Context, route actor.EventRoute, m event.Message) error {
		if route.Kind != "Bag" {
			return errors.New("订阅者不匹配")
		}
		calls <- m
		if len(calls) == 1 {
			return errors.New("第一次提交失败")
		}
		return nil
	})
	must(t, gate.Start(ctx))
	for end := time.Now().Add(5 * time.Second); len(calls) < 2 && time.Now().Before(end); {
		time.Sleep(10 * time.Millisecond)
	}
	if len(calls) != 2 {
		t.Fatal("未按原编号重投")
	}
	for range 2 {
		if m := <-calls; m.ID != 23 || m.PlayerID != 55 {
			t.Fatal(m)
		}
	}
}
