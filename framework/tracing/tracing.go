// Package tracing 定义节点追踪接口与自动埋点约定，不创建 SDK 或导出器。
package tracing

import (
	"context"

	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

// Provider 聚合节点的标准追踪器、跨节点传播器和启动时确定的追踪粒度。
// 插件实现必须可并发使用，框架只通过 DI 获取它，不使用进程全局变量。
type Provider interface {
	trace.Tracer
	Propagator() propagation.TextMapPropagator
	Level() Level
}

// Level 控制自动追踪的最细粒度，不限制业务通过 Start 手动创建的 Span。
type Level string

const (
	Transport Level = "transport" // 仅追踪 RPC 和 MQ。
	Group     Level = "group"     // 增加执行组入口，默认粒度。
	Actor     Level = "actor"     // 增加同组直接调用。
	Full      Level = "full"      // 增加本地事件订阅者。
)

type forceKey struct{}

// ForceSample 让返回上下文的下一段链路强制采样，保留已有的父级和 TraceID。
// 在请求入口或事件发布前调用。不会补录此前的操作，也不会修改原上下文。
func ForceSample(ctx context.Context) context.Context {
	if IsForced(ctx) {
		return ctx
	}
	return context.WithValue(ctx, forceKey{}, true)
}

// IsForced 供插件采样器读取本地标记。跨节点只需继承标准采样位。
func IsForced(ctx context.Context) bool { return ctx.Value(forceKey{}) != nil }

// ShouldStart 在构造名称、属性和子上下文前检查父级决定。
// 未采样链路只在业务显式标记的分支重新进入采样器。
func ShouldStart(ctx context.Context) bool {
	parent := trace.SpanContextFromContext(ctx)
	return !parent.IsValid() || parent.IsSampled() || IsForced(ctx)
}

// StartTransport 供 RPC 和 MQ 的自动追踪使用。未采样时仍需将原上下文写入出站标头。
func StartTransport(ctx context.Context, t Provider, prefix, name string, kind trace.SpanKind) (context.Context, trace.Span) {
	if t == nil || !ShouldStart(ctx) {
		return ctx, nil
	}
	return t.Start(ctx, prefix+name, trace.WithSpanKind(kind))
}

// Finish 只记录错误状态，避免把业务错误中的请求数据或凭据导出。
func Finish(span trace.Span, err error) {
	if span == nil {
		return
	}
	if err != nil {
		span.SetStatus(codes.Error, "")
	}
	span.End()
}

// Carrier 复用 gRPC 或 MQ 的消息头。重复字段按缺失处理，编码规则由节点插件决定。
type Carrier map[string][]string

func (c Carrier) Get(key string) string {
	if values := c[key]; len(values) == 1 {
		return values[0]
	}
	return ""
}
func (c Carrier) Set(key, value string) { c[key] = []string{value} }
func (c Carrier) Keys() []string {
	keys := make([]string, 0, len(c))
	for key := range c {
		keys = append(keys, key)
	}
	return keys
}
