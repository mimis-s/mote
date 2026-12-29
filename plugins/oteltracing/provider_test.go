package oteltracing_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/mimis-s/mote/framework/actor"
	"github.com/mimis-s/mote/framework/app"
	"github.com/mimis-s/mote/framework/di"
	"github.com/mimis-s/mote/framework/tracing"
	"github.com/mimis-s/mote/plugins/oteltracing"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	collector "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	pb "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
)

type receiver struct {
	collector.UnimplementedTraceServiceServer                                           // 接收真实 OTLP gRPC 请求。
	out                                       chan *collector.ExportTraceServiceRequest // 用于验证停服时导出的批次。
}

func (s *receiver) Export(ctx context.Context, req *collector.ExportTraceServiceRequest) (*collector.ExportTraceServiceResponse, error) {
	s.out <- req
	return &collector.ExportTraceServiceResponse{}, nil
}

type service struct {
	scope *di.Container // 节点启用的网关服务。
}

func (*service) Name() string { return "gateway" }

type member struct{}

func (*member) run(c actor.Context, _ int) (int, error) { return 0, errors.New("private-message") }
func (s *service) Register(scope *di.Container) error {
	s.scope = scope
	if err := scope.Add(di.ScopeProvide(actor.LimitSection("limits"))); err != nil {
		return err
	}
	create := func(context.Context, int64, *struct{}) (*member, error) { return new(member), nil }
	return actor.Register(scope, actor.Definition{Role: actor.Gateway, Members: []actor.Member{actor.Factory("Gateway", create), actor.Factory("Session", create)}})
}
func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func startNode(t *testing.T, path string) (*app.Application, *actor.Runtime, tracing.Provider) {
	t.Helper()
	b, err := app.NewBuilderFromArgs([]string{"--config", path})
	must(t, err)
	s := new(service)
	b.Add(di.Single[*actor.Runtime]()).AddService(s)
	oteltracing.Register(b, oteltracing.Config{})
	a, err := b.Build()
	must(t, err)
	ctx := context.Background()
	must(t, a.Start(ctx))
	t.Cleanup(func() { must(t, a.Stop(ctx)) })
	rt, err := di.Resolve[*actor.Runtime](s.scope)
	must(t, err)
	tracer, err := di.Resolve[tracing.Provider](s.scope)
	must(t, err)
	return a, rt, tracer
}

func TestActorOTLP(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	must(t, err)
	srv := grpc.NewServer()
	sink := &receiver{out: make(chan *collector.ExportTraceServiceRequest, 8)}
	collector.RegisterTraceServiceServer(srv, sink)
	go func() { _ = srv.Serve(l) }()
	defer srv.Stop()
	path := filepath.Join(t.TempDir(), "node.yaml")
	must(t, os.WriteFile(path, []byte("tracing:\n  level: full\n  service_name: test-gateway\n  sample_ratio: 1\n  insecure: true\n  endpoint: "+l.Addr().String()), 0600))
	ctx := context.Background()
	a, rt, tracer := startNode(t, path)
	root, span := tracer.Start(ctx, "root")
	ref := actor.Ref{Kind: "Gateway", ID: 91123}
	req := actor.Request{Self: ref, Origin: ref, RequestID: 44}
	err = rt.Run(root, req, func(_ any, c actor.Context) error {
		_, err := actor.Call(c, actor.Ref{Kind: "Session", ID: ref.ID}, (*member).run, 0)
		return err
	})
	if err == nil || err.Error() != "private-message" {
		t.Fatal(err)
	}
	span.End()
	// 远端明确不采样时，即使本节点采样率为 1，也不输出新的根链路。
	unsampled := trace.ContextWithRemoteSpanContext(ctx, span.SpanContext().WithTraceFlags(0))
	_, suppressed := tracer.Start(unsampled, "ignored")
	if suppressed.IsRecording() {
		t.Fatal("未继承父级采样决策")
	}
	suppressed.End()
	must(t, a.Stop(ctx))
	spans := map[string]*pb.Span{}
	for len(sink.out) > 0 {
		batch := <-sink.out
		raw, err := proto.Marshal(batch)
		must(t, err)
		if bytes.Contains(raw, []byte("private-message")) {
			t.Fatal("导出包含业务错误原文")
		}
		for _, rs := range batch.ResourceSpans {
			if rs.Resource.Attributes[0].Value.GetStringValue() != "test-gateway" {
				t.Fatal("服务名称错误")
			}
			for _, group := range rs.ScopeSpans {
				for _, sp := range group.Spans {
					spans[sp.Name] = sp
				}
			}
		}
	}
	rootSpan, dispatch, call := spans["root"], spans["actor.dispatch Gateway"], spans["actor.call Session"]
	if len(spans) != 3 || rootSpan == nil || dispatch == nil || call == nil {
		t.Fatalf("未导出完整调用链 %v", spans)
	}
	if !bytes.Equal(rootSpan.SpanId, dispatch.ParentSpanId) || !bytes.Equal(dispatch.SpanId, call.ParentSpanId) || !bytes.Equal(rootSpan.TraceId, call.TraceId) || call.GetStatus().GetCode() != pb.Status_STATUS_CODE_ERROR {
		t.Fatal("父子关系或错误标记不正确")
	}
}

// 用真实的节点装配验证零采样、跨节点继承、停服刷盘和重启追加。
func TestForceSampleAndFile(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	path := filepath.Join(dir, "logs", "traces.jsonl")
	cfg := filepath.Join(dir, "node.yaml")
	must(t, os.WriteFile(cfg, []byte("tracing:\n  service_name: gateway\n  trace_file: '"+filepath.ToSlash(path)+"'\n  sample_ratio: 0\n"), 0600))
	state, err := trace.ParseTraceState("vendor=test")
	must(t, err)
	upstream := trace.NewSpanContext(trace.SpanContextConfig{TraceID: trace.TraceID{1}, SpanID: trace.SpanID{2}, TraceState: state, Remote: true})
	for range 2 {
		a, rt, tr := startNode(t, cfg)
		ref := actor.Ref{Kind: "Gateway", ID: 7}
		req := actor.Request{Self: ref, Origin: ref, RequestID: 9}
		must(t, rt.Run(tracing.ForceSample(ctx), req, func(_ any, c actor.Context) error {
			if !trace.SpanContextFromContext(c).IsSampled() {
				t.Error("未强制采样根请求")
			}
			return nil
		}))
		_, normal := tr.Start(ctx, "normal")
		if normal.SpanContext().IsSampled() {
			t.Fatal("强制采样污染了普通根请求")
		}
		normal.End()
		parent := trace.ContextWithRemoteSpanContext(ctx, upstream)
		forced := tracing.ForceSample(parent)
		if tracing.ForceSample(forced) != forced || !tracing.ShouldStart(forced) || tracing.ShouldStart(parent) {
			t.Fatal("重复标记或同级请求隔离失败")
		}
		pub, producer := tracing.StartTransport(forced, tr, "mq.publish ", "reward", trace.SpanKindProducer)
		if producer == nil || !producer.IsRecording() || producer.SpanContext().TraceID() != upstream.TraceID() {
			t.Fatal("未从指定分支恢复采样")
		}
		producer.AddEvent("发奖", trace.WithAttributes(attribute.Int("count", 2)))
		headers := tracing.Carrier{}
		tr.Propagator().Inject(pub, headers)
		tracing.Finish(producer, nil)
		remote := tr.Propagator().Extract(ctx, headers)
		if !trace.SpanContextFromContext(remote).Equal(producer.SpanContext().WithRemote(true)) || headers.Get("tracestate") != "vendor=test" || len(headers) != 2 {
			t.Fatal("跨节点身份、采样位或状态丢失", headers)
		}
		_, consumer := tracing.StartTransport(remote, tr, "mq.consume ", "reward", trace.SpanKindConsumer)
		if consumer == nil || !consumer.IsRecording() {
			t.Fatal("下游没有继承采样位")
		}
		tracing.Finish(consumer, errors.New("private-message"))
		must(t, a.Stop(ctx))
	}

	data, err := os.ReadFile(path)
	must(t, err)
	lines := bytes.Split(bytes.TrimSpace(data), []byte{'\n'})
	if len(lines) != 6 || bytes.Contains(data, []byte("private-message")) {
		t.Fatalf("导出行数或错误脱敏异常 %s", data)
	}
	for i, raw := range lines {
		var line struct {
			Service string            `json:"service_name"`   // 当前节点的服务名。
			TraceID string            `json:"trace_id"`       // 当前链路。
			SpanID  string            `json:"span_id"`        // 当前节点操作。
			Parent  string            `json:"parent_span_id"` // 上游操作。
			Name    string            `json:"name"`           // 操作名。
			Status  string            `json:"status_code"`    // 错误状态。
			Attrs   map[string]string `json:"attributes"`     // 采样标记与业务属性。
		}
		must(t, json.Unmarshal(raw, &line))
		if line.Service != "gateway" || line.SpanID == "" || line.TraceID == "" {
			t.Fatal(string(raw))
		}
		switch i % 3 {
		case 0:
			if line.Name != "actor.dispatch Gateway" || line.Parent != "" || line.Attrs["mote.trace.forced"] != "true" {
				t.Fatal(string(raw))
			}
		case 1:
			if line.Parent != upstream.SpanID().String() || line.TraceID != upstream.TraceID().String() || line.Attrs["mote.trace.forced"] != "true" || !bytes.Contains(raw, []byte("发奖")) {
				t.Fatal(string(raw))
			}
		case 2:
			if line.Name != "mq.consume reward" || line.Status != "Error" || line.Attrs["mote.trace.forced"] != "" || line.TraceID != upstream.TraceID().String() {
				t.Fatal(string(raw))
			}
		}
	}
}

func TestInvalidTracing(t *testing.T) {
	bad := 1.1
	for _, cfg := range []oteltracing.Config{{TraceFile: " "}, {TraceFile: t.TempDir()}, {Level: "invalid"}, {SampleRatio: &bad}, {Endpoint: "http://invalid"}, {ShutdownTimeout: -time.Second}} {
		b := app.NewBuilder()
		oteltracing.Register(b, cfg)
		if _, err := b.Build(); err == nil {
			t.Fatal("不应接受无效配置")
		}
	}
}

func TestInvalidCarrier(t *testing.T) {
	for _, carrier := range []tracing.Carrier{{"traceparent": {"bad"}}, {"traceparent": {"a", "b"}}, {"baggage": {"key=value"}}} {
		if trace.SpanContextFromContext(propagation.TraceContext{}.Extract(context.Background(), carrier)).IsValid() {
			t.Fatal("错误上下文不应被接受")
		}
	}
}
