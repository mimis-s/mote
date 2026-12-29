package actor

import (
	"context"
	"slices"
	"sync/atomic"
	"testing"

	"github.com/mimis-s/mote/framework/tracing"
	"github.com/mimis-s/mote/plugins/oteltracing"
	sdk "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

// 未采样的 Span 不会进入导出器，必须直接统计 SDK Start 的调用次数。
type countingTracer struct {
	trace.Tracer              // 真实 SDK 追踪器。
	starts       atomic.Int64 // 该节点发起的 Span 数。
}

func (t *countingTracer) Start(ctx context.Context, name string, opts ...trace.SpanStartOption) (context.Context, trace.Span) {
	t.starts.Add(1)
	return t.Tracer.Start(ctx, name, opts...)
}

func tracedRuntime(t *testing.T, level tracing.Level, ratio float64) (*Runtime, *countingTracer, *tracetest.SpanRecorder) {
	t.Helper()
	recorder := tracetest.NewSpanRecorder()
	tp := sdk.NewTracerProvider(sdk.WithSampler(sdk.ParentBased(sdk.TraceIDRatioBased(ratio))), sdk.WithSpanProcessor(recorder))
	t.Cleanup(func() { check(t, tp.Shutdown(context.Background())) })
	counter := &countingTracer{Tracer: tp.Tracer("test")}
	d := definition(Player, "Player", "Bag")
	d.Members = append(d.Members, Factory("Task", newEventActor, On((*eventActor).onItem)))
	r, _, _ := setupTracedRuntime(t, oteltracing.Wrap(counter, level), definition(Gateway, "Session"), d)
	return r, counter, recorder
}

func runTracedRequest(r *Runtime, ctx context.Context, active func(Context)) error {
	return r.Run(ctx, task(Ref{"Session", 1}), func(_ any, c Context) error {
		return r.Call(c, Ref{"Player", 1}, func(_ any, p Context) error {
			if active != nil {
				active(p)
			}
			if _, err := Call(p, Ref{"Bag", 1}, (*testActor).read, 0); err != nil {
				return err
			}
			return Publish(p, itemAdded{Count: 1})
		})
	})
}

func TestTracingLevels(t *testing.T) {
	for _, test := range []struct {
		level tracing.Level // 用户选择的追踪粒度。
		want  []string      // 按结束顺序排列的 Span。
	}{
		{tracing.Transport, nil},
		{"", []string{"actor.dispatch Player", "actor.dispatch Session"}},
		{tracing.Group, []string{"actor.dispatch Player", "actor.dispatch Session"}},
		{tracing.Actor, []string{"actor.call Bag", "actor.dispatch Player", "actor.dispatch Session"}},
		{tracing.Full, []string{"actor.call Bag", "actor.event Task", "actor.dispatch Player", "actor.dispatch Session"}},
	} {
		t.Run(string(test.level), func(t *testing.T) {
			r, counter, recorder := tracedRuntime(t, test.level, 1)
			check(t, runTracedRequest(r, context.Background(), nil))
			var names []string
			spans := recorder.Ended()
			for _, span := range spans {
				names = append(names, span.Name())
				if span.SpanContext().TraceID() != spans[0].SpanContext().TraceID() || len(span.Attributes()) != 2 {
					t.Fatal("链路或公共属性丢失")
				}
			}
			if !slices.Equal(names, test.want) || counter.starts.Load() != int64(len(test.want)) {
				t.Fatal(names, counter.starts.Load())
			}
			if n := len(spans); n >= 2 {
				if spans[n-2].Parent().SpanID() != spans[n-1].SpanContext().SpanID() {
					t.Fatal("跨组调用链断开")
				}
				for _, span := range spans[:n-2] {
					if span.Parent().SpanID() != spans[n-2].SpanContext().SpanID() {
						t.Fatal("组内调用和事件应共享同一个父级")
					}
				}
			}
		})
	}
}

func TestTracingUnsampledFastPath(t *testing.T) {
	r, counter, recorder := tracedRuntime(t, tracing.Full, 0)
	var root trace.SpanContext
	check(t, runTracedRequest(r, context.Background(), func(c Context) {
		root = trace.SpanContextFromContext(c)
		// 调用和事件均在同一个已激活的执行组内运行。
		allocs := testing.AllocsPerRun(1000, func() {
			if _, err := Call(c, Ref{"Bag", 1}, (*testActor).read, 0); err != nil {
				panic(err)
			}
			if err := Publish(c, itemAdded{Count: 1}); err != nil {
				panic(err)
			}
		})
		if allocs != 0 {
			t.Errorf("未采样的组内调用和本地事件每轮分配 %v 次", allocs)
		}
	}))
	if !root.IsValid() || root.IsSampled() || counter.starts.Load() != 1 || len(recorder.Ended()) != 0 {
		t.Fatal("本地根请求应只经过一次 SDK 采样", counter.starts.Load())
	}
	ctx := trace.ContextWithRemoteSpanContext(context.Background(), root)
	check(t, runTracedRequest(r, ctx, func(c Context) {
		sc := trace.SpanContextFromContext(c)
		if sc.TraceID() != root.TraceID() || sc.SpanID() != root.SpanID() {
			t.Error("未采样上游没有复用原始身份")
		}
	}))
	if counter.starts.Load() != 1 {
		t.Fatal("未采样的远端请求不应创建任何自动 Span")
	}
	// 即使本机根采样率为 0，远端已采样的调用也应完整记录。
	sampled := trace.ContextWithRemoteSpanContext(context.Background(), root.WithTraceFlags(trace.FlagsSampled))
	check(t, runTracedRequest(r, sampled, nil))
	if len(recorder.Ended()) != 4 || counter.starts.Load() != 5 {
		t.Fatal("未继承远端采样决定")
	}
}

// BenchmarkTracingMMO 每个并行用户复用自己的 Session 和 Player，共享 Activity 实例池。
// 使用原生 SDK 采样器，不挂导出器，隔离网络和批处理的影响。
func BenchmarkTracingMMO(b *testing.B) {
	for _, tc := range []struct {
		name  string        // 采样策略。
		rate  float64       // 负数表示关闭追踪。
		level tracing.Level // 比较默认粒度与完整追踪。
	}{
		{"Off", -1, ""},
		{"FullZero", 0, tracing.Full},
		{"FullOnePct", 0.01, tracing.Full},
		{"FullAll", 1, tracing.Full},
		{"GroupZero", 0, tracing.Group},
		{"GroupOnePct", 0.01, tracing.Group},
		{"GroupAll", 1, tracing.Group},
		{"TransportAll", 1, tracing.Transport},
		{"ActorAll", 1, tracing.Actor},
	} {
		b.Run(tc.name, func(b *testing.B) {
			ctx := context.Background()
			var tr tracing.Provider
			if tc.rate >= 0 {
				tp := sdk.NewTracerProvider(sdk.WithSampler(sdk.ParentBased(sdk.TraceIDRatioBased(tc.rate))))
				b.Cleanup(func() { check(b, tp.Shutdown(ctx)) })
				tr = oteltracing.Wrap(tp.Tracer("mote"), tc.level)
			}
			r, _, _ := setupTracedRuntime(b, tr, definition(Gateway, "Session"), definition(Player, "Player", "Bag"), poolDef("Activity", 32))
			var seq atomic.Int64
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				id := seq.Add(1)
				req := task(Ref{"Session", id})
				player, bag, activity := Ref{"Player", id}, Ref{"Bag", id}, Ref{"Activity", 1001}
				play := func(_ any, c Context) error {
					if _, err := Call(c, bag, (*testActor).read, 0); err != nil {
						return err
					}
					return r.Call(c, activity, ignore)
				}
				login := func(_ any, c Context) error { return r.Call(c, player, play) }
				for pb.Next() {
					if err := r.Run(ctx, req, login); err != nil {
						b.Error(err)
						return
					}
				}
			})
		})
	}
}
