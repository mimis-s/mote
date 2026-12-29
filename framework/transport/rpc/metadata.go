package rpc

import (
	"context"
	"errors"
	"slices"
	"sync"
	"time"

	"github.com/mimis-s/mote/framework/tracing"
	"github.com/mimis-s/mote/framework/transport/rpc/wire"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

const callHeader = "mote-call-bin"
const rejectionDomain = "rpc.mote"

var (
	ErrOpen       = errors.New("rpc: circuit open")
	ErrBusy       = errors.New("rpc: capacity exhausted")
	ErrClosed     = errors.New("rpc: closed")
	ErrAckTimeout = errors.New("rpc: acknowledgement timeout")
	ErrInvalidAck = errors.New("rpc: invalid acknowledgement")
)

// Stage 只描述投递结果，不代表业务允许重试。
type Stage uint8

const (
	Unknown Stage = iota
	NotExecuted
	Completed
)

// Result 由观测回调消费，不把调用编号作为指标标签。
type Result struct {
	Target   Target        // 实际调用的节点。
	Method   string        // gRPC 方法全名。
	CallID   int64         // 调用编号。
	Stage    Stage         // 执行结果是否明确。
	Duration time.Duration // 包含准入和等待的耗时。
	Err      error         // 本次调用返回的原始错误。
}

type deliveryError struct {
	stage Stage // 投递阶段。
	cause error // 原始错误，保留 gRPC 状态。
}

func (e *deliveryError) Error() string { return e.cause.Error() }
func (e *deliveryError) Unwrap() error { return e.cause }

// StageOf 不能根据连接错误推断远端未执行。
func StageOf(err error) Stage {
	if err == nil {
		return Completed
	}
	var e *deliveryError
	if errors.As(err, &e) {
		return e.stage
	}
	return Unknown
}

// CanReroute 只认可本次 RPC 客户端在发送前的准入拒绝。
// 不沿错误链查找，避免把下游失败或聚合错误误判为本次调用尚未执行。
func CanReroute(err error) bool {
	e, ok := err.(*deliveryError)
	return ok && e.stage == NotExecuted && (e.cause == ErrOpen || e.cause == ErrBusy || e.cause == ErrClosed)
}

// Reject 只供已认证的服务端在进入业务前返回。
func Reject(code codes.Code, reason string) error {
	switch code {
	case codes.PermissionDenied, codes.ResourceExhausted, codes.InvalidArgument, codes.FailedPrecondition,
		codes.Unavailable, codes.NotFound, codes.AlreadyExists, codes.Internal:
	default:
		code = codes.FailedPrecondition
	}
	st := status.New(code, reason)
	marked, err := st.WithDetails(&errdetails.ErrorInfo{Domain: rejectionDomain, Reason: "NOT_EXECUTED"})
	if err != nil {
		return st.Err()
	}
	return marked.Err()
}

func rejection(detail any) bool {
	info, ok := detail.(*errdetails.ErrorInfo)
	return ok && info.Domain == rejectionDomain && info.Reason == "NOT_EXECUTED"
}

// AfterDispatch 用于已经进入业务的服务端。下游未执行不能证明本次调用未执行。
// 仅剥离下游的拒绝标记，保留业务状态码和其他详情。
func AfterDispatch(err error) error {
	st, ok := status.FromError(err)
	if !ok || st == nil {
		return err
	}
	details := st.Details()
	if !slices.ContainsFunc(details, rejection) {
		return err
	}
	p := st.Proto()
	kept := p.Details[:0]
	for i, d := range details {
		if !rejection(d) {
			kept = append(kept, p.Details[i])
		}
	}
	p.Details = kept
	return status.FromProto(p).Err()
}

func classify(err error) (Stage, outcome) {
	if err == nil {
		return Completed, healthy
	}
	s := status.Convert(err)
	if slices.ContainsFunc(s.Details(), rejection) {
		return NotExecuted, ignored
	}
	switch s.Code() {
	case codes.InvalidArgument, codes.NotFound, codes.AlreadyExists, codes.FailedPrecondition, codes.OutOfRange, codes.PermissionDenied, codes.Unauthenticated, codes.Aborted, codes.Unimplemented:
		return Completed, healthy
	case codes.Canceled, codes.ResourceExhausted:
		return Unknown, ignored
	default:
		return Unknown, fault
	}
}

type callKey struct{}

// WithCall 为本次 RPC 绑定只读调用信息。客户端会覆盖目标节点及代次。
func WithCall(ctx context.Context, call *wire.Call) context.Context {
	return context.WithValue(ctx, callKey{}, call)
}

// CallFrom 读取经服务端准入校验的调用信息。
func CallFrom(ctx context.Context) *wire.Call {
	c, _ := ctx.Value(callKey{}).(*wire.Call)
	return c
}

const maxCallBytes = 4096

type callEncoder struct {
	info wire.Call // 只在同步编码期间借用调用者的只读引用。
	buf  []byte    // 复用编码空间，转换成独立字符串后才能归还。
}

var encoders = sync.Pool{New: func() any { return new(callEncoder) }}

func (c *Client) outgoing(ctx context.Context) (context.Context, error) {
	src := CallFrom(ctx)
	if len(src.GetStack()) > 16 {
		return nil, errors.New("rpc: call stack too deep")
	}
	enc := encoders.Get().(*callEncoder)
	defer func() {
		enc.info.Reset()
		encoders.Put(enc)
	}()
	// 显式复制白名单字段，禁止透传未知字段或原始目标节点。
	info := &enc.info
	info.TargetId, info.Caller, info.Origin = src.GetTargetId(), src.GetCaller(), src.GetOrigin()
	info.RequestId, info.CallId, info.Stack = src.GetRequestId(), src.GetCallId(), src.GetStack()
	info.SessionEpoch, info.ExecutionEpoch, info.ShardEpoch = src.GetSessionEpoch(), src.GetExecutionEpoch(), src.GetShardEpoch()
	info.Node, info.Generation = c.target.InstanceID, c.target.Generation
	if proto.Size(info) > maxCallBytes {
		return nil, errors.New("rpc: metadata too large")
	}
	data, err := (proto.MarshalOptions{UseCachedSize: true}).MarshalAppend(enc.buf[:0], info)
	if err != nil {
		return nil, err
	}
	enc.buf = data
	// 不把入口携带的任意出站标头转发给内部节点。
	if c.policy.Tracer == nil {
		if _, ok := metadata.FromOutgoingContext(ctx); !ok {
			// 只有一个二进制标头时直接追加键值对，省去每次创建元数据映射。
			return metadata.AppendToOutgoingContext(ctx, callHeader, string(data)), nil
		}
	}
	md := metadata.MD{callHeader: {string(data)}}
	if c.policy.Tracer != nil {
		c.policy.Tracer.Propagator().Inject(ctx, tracing.Carrier(md))
	}
	return metadata.NewOutgoingContext(ctx, md), nil
}

// Authorize 由业务装配层校验受信对端、调用权限、调用栈和分片归属。
type Authorize func(context.Context, string, *wire.Call) error

func (self Target) incoming(ctx context.Context, method string, allow Authorize) (context.Context, error) {
	v := metadata.ValueFromIncomingContext(ctx, callHeader)
	if len(v) != 1 || len(v[0]) > maxCallBytes {
		return nil, Reject(codes.InvalidArgument, "invalid call metadata")
	}
	// 解码后的字段由消息独占。只借用二进制标头的临时缓冲，不回收业务可见的调用信息。
	enc := encoders.Get().(*callEncoder)
	enc.buf = append(enc.buf[:0], v[0]...)
	call := new(wire.Call)
	err := (proto.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(enc.buf, call)
	encoders.Put(enc)
	if err != nil || len(call.Stack) > 16 {
		return nil, Reject(codes.InvalidArgument, "invalid call metadata")
	}
	if self.InstanceID == "" || call.Node != self.InstanceID || call.Generation != self.Generation {
		return nil, Reject(codes.FailedPrecondition, "stale target")
	}
	if allow == nil || allow(ctx, method, call) != nil {
		return nil, Reject(codes.PermissionDenied, "call denied")
	}
	return WithCall(ctx, call), nil
}

// ServerOptions 为标准 gRPC 服务安装准入校验。传输凭证由启动层提供。
func ServerOptions(self Target, allow Authorize) []grpc.ServerOption {
	return []grpc.ServerOption{
		grpc.InitialWindowSize(streamWindow),
		grpc.InitialConnWindowSize(connWindow),
		grpc.ChainUnaryInterceptor(func(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
			ctx, err := self.incoming(ctx, info.FullMethod, allow)
			if err != nil {
				return nil, err
			}
			return next(ctx, req)
		}),
		grpc.ChainStreamInterceptor(func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, next grpc.StreamHandler) error {
			ctx, err := self.incoming(ss.Context(), info.FullMethod, allow)
			if err != nil {
				return err
			}
			return next(srv, &serverStream{ss, ctx})
		}),
	}
}

type serverStream struct {
	grpc.ServerStream                 // 原始双向流。
	ctx               context.Context // 校验后的调用上下文。
}

func (s *serverStream) Context() context.Context { return s.ctx }
