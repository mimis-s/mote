package tracing_test

import (
	"context"
	"slices"
	"testing"

	"github.com/mimis-s/mote/framework/tracing"
	"go.opentelemetry.io/otel/trace"
)

func TestOptionalProvider(t *testing.T) {
	ctx := context.Background()
	out, span := tracing.StartTransport(ctx, nil, "", "test", trace.SpanKindClient)
	if out != ctx || span != nil {
		t.Fatal("未安装插件时应直接复用原上下文")
	}
	parent := trace.NewSpanContext(trace.SpanContextConfig{TraceID: trace.TraceID{1}, SpanID: trace.SpanID{2}})
	ctx = trace.ContextWithRemoteSpanContext(ctx, parent)
	child := tracing.ForceSample(ctx)
	if tracing.ShouldStart(ctx) || !tracing.IsForced(child) || !tracing.ShouldStart(child) {
		t.Fatal("只允许在明确标记的分支重新采样")
	}
	if n := testing.AllocsPerRun(1000, func() {
		out, span = tracing.StartTransport(ctx, nil, "mq.publish ", "event", trace.SpanKindProducer)
	}); n != 0 {
		t.Fatalf("禁用插件的传输路径分配了 %v 次", n)
	}
}

func TestCarrier(t *testing.T) {
	headers := tracing.Carrier{"traceparent": {"a", "b"}}
	headers.Set("x-custom", "test")
	keys := headers.Keys()
	slices.Sort(keys)
	if !slices.Equal(keys, []string{"traceparent", "x-custom"}) || headers.Get("traceparent") != "" || headers.Get("x-custom") != "test" {
		t.Fatal(headers)
	}
}
