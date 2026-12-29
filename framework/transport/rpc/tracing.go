package rpc

import (
	"context"
	"errors"

	"github.com/mimis-s/mote/framework/tracing"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// 阶段只描述本端实际到达的位置，不根据传输错误猜测远端是否收到请求。
type rpcPhase uint8

const (
	admissionPhase rpcPhase = iota
	preparePhase
	invokePhase
	openStreamPhase
	streamPhase
	ackPhase
	handlerPhase
)

var phaseNames = [...]string{"admission", "prepare", "invoke", "stream_open", "stream", "ack", "handler"}
var stageNames = [...]string{Unknown: "unknown", NotExecuted: "not_executed", Completed: "completed"}

// 只对采样命中的调用生成低基数属性。不会将 gRPC 消息或异常原文写入 Span。
func finishRPC(span trace.Span, stage Stage, phase rpcPhase, err error) {
	if span == nil {
		return
	}
	if span.IsRecording() {
		if phase == handlerPhase {
			stage, _ = classify(err)
		}
		if phase == streamPhase && (errors.Is(err, ErrAckTimeout) || errors.Is(err, ErrInvalidAck)) {
			phase = ackPhase
		}
		code := status.Code(err)
		if errors.Is(err, context.Canceled) {
			code = codes.Canceled
		} else if errors.Is(err, context.DeadlineExceeded) {
			code = codes.DeadlineExceeded
		}
		span.SetAttributes(
			attribute.String("mote.rpc.stage", stageNames[stage]),
			attribute.String("mote.rpc.phase", phaseNames[phase]),
			attribute.String("mote.rpc.result", rpcResult(stage, phase, code, err)),
			attribute.Int("rpc.grpc.status_code", int(code)),
		)
	}
	tracing.Finish(span, err)
}

func rpcResult(stage Stage, phase rpcPhase, code codes.Code, err error) string {
	switch {
	case err == nil:
		return "ok"
	case errors.Is(err, ErrOpen):
		return "circuit_open"
	case errors.Is(err, ErrBusy):
		return "busy"
	case errors.Is(err, ErrClosed):
		return "closed"
	case errors.Is(err, ErrAckTimeout):
		return "ack_timeout"
	case errors.Is(err, ErrInvalidAck):
		return "invalid_ack"
	case code == codes.Canceled:
		return "canceled"
	case code == codes.DeadlineExceeded:
		return "timeout"
	case phase == preparePhase:
		return "metadata_error"
	case stage == NotExecuted:
		return "rejected"
	case stage == Completed:
		return "application_error"
	default:
		return "rpc_error"
	}
}

// TraceServerOptions 在 ServerOptions 完成目标校验和鉴权后提取远端跟踪信息。
func TraceServerOptions(tr tracing.Provider) []grpc.ServerOption {
	if tr == nil {
		return nil
	}
	start := func(ctx context.Context, method string) (context.Context, trace.Span) {
		md, _ := metadata.FromIncomingContext(ctx)
		ctx = tr.Propagator().Extract(ctx, tracing.Carrier(md))
		return tracing.StartTransport(ctx, tr, "", method, trace.SpanKindServer)
	}
	return []grpc.ServerOption{
		grpc.ChainUnaryInterceptor(func(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (out any, err error) {
			ctx, span := start(ctx, info.FullMethod)
			defer func() { finishRPC(span, Unknown, handlerPhase, err) }()
			return next(ctx, req)
		}),
		grpc.ChainStreamInterceptor(func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, next grpc.StreamHandler) (err error) {
			ctx, span := start(ss.Context(), info.FullMethod)
			defer func() { finishRPC(span, Unknown, handlerPhase, err) }()
			return next(srv, &serverStream{ss, ctx})
		}),
	}
}
