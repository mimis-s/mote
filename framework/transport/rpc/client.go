// Package rpc 为跨节点的标准 gRPC 调用提供熔断、准入和推送合批。
package rpc

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/mimis-s/mote/framework/tracing"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// 节点内网使用固定 HTTP/2 接收窗口，避免低并发小包反复触发带宽探测。
const (
	streamWindow = 256 << 10
	connWindow   = 2 << 20
)

// 多条连接共用接收缓冲，响应解码后由 gRPC 归还。业务对象和发送中的内容不进池。
var responseBuffers = grpc.NewSharedBufferPool()

// Target 从注册中心快照取得，连接只属于这一代节点。
type Target struct {
	InstanceID string // 进程身份。
	Generation uint64 // 租约代次。
	Endpoint   string // 直连地址。
}

// Client 由同一目标节点的各业务客户端共享。代次变化时关闭旧实例。
type Client struct {
	target     Target        // 连接绑定的节点。
	policy     Policy        // 启动时确定的拦截策略。
	pool                     // 连接只属于同一节点代次，扩缩容时保留首条连接。
	next       atomic.Uint64 // 同步请求的轮询位置。
	inFlight   atomic.Int64  // 使用中的一元调用额度，缩容时等待自然归还。
	breakers   sync.Map      // 隔离键到熔断器的映射。
	counters   sync.Map      // 方法名到指标的映射。
	pushActive atomic.Bool   // 同一时间仅一个受管推送流。
	closed     atomic.Bool   // 退出节点不再准入新请求。
}

type metrics struct {
	active  atomic.Int64     // 在途调用或流。
	results [3]atomic.Uint64 // 按投递阶段计数。
	faults  atomic.Uint64    // 远端传输故障。
	denied  atomic.Uint64    // 本地熔断或并发拒绝。
}

// Stats 是按方法读取的监控快照。
type Stats struct {
	State       State  // 当前熔断状态。
	Changes     uint64 // 状态切换次数。
	Active      int64  // 在途调用或流。
	NotExecuted uint64 // 确认未执行次数。
	Unknown     uint64 // 结果未知次数。
	Completed   uint64 // 结果明确次数。
	Faults      uint64 // 远端传输故障次数。
	Denied      uint64 // 本地拒绝次数。
}

// Dial 要求调用者显式提供传输凭证。禁止按服务配置重试业务写请求。
func Dial(ctx context.Context, target Target, policy Policy, opts ...grpc.DialOption) (*Client, error) {
	if target.InstanceID == "" || target.Endpoint == "" || policy.Connections < 0 || policy.MaxInFlight < 0 || policy.Timeout < 0 {
		return nil, errors.New("rpc: invalid target or policy")
	}
	c := &Client{target: target, policy: policy}
	windows := []grpc.DialOption{grpc.WithInitialWindowSize(streamWindow), grpc.WithInitialConnWindowSize(connWindow), grpc.WithRecvBufferPool(responseBuffers)}
	opts = append(append(windows, opts...), grpc.WithDisableRetry(), grpc.WithChainUnaryInterceptor(c.unary), grpc.WithChainStreamInterceptor(c.stream))
	n := policy.Connections
	if n == 0 {
		n = current(policy.Live).Connections
	}
	for range n {
		conn, err := grpc.DialContext(ctx, target.Endpoint, opts...)
		if err != nil {
			return nil, errors.Join(err, c.Close())
		}
		c.conns = append(c.conns, &connection{ClientConn: conn})
	}
	c.primary = c.conns[0].ClientConn
	if policy.Live != nil && policy.Connections == 0 {
		c.watchPool(opts)
	}
	return c, nil
}

// Conn 保持标准生成客户端的调用方式。动态连接池即使只有一条连接也保留代理。
func (c *Client) Conn() grpc.ClientConnInterface {
	if c.unsubscribe == nil && len(c.conns) == 1 {
		return c.primary
	}
	return pooledConn{c}
}

// Close 关闭本代连接，正常停服应先排空推送流。
func (c *Client) Close() error {
	if c.closed.Swap(true) {
		return nil
	}
	return c.closePool()
}

func (c *Client) key(method string) string {
	if c.policy.KeyFunc != nil {
		return c.policy.KeyFunc(method)
	}
	return method
}

func (c *Client) limit(cfg *Config) int64 {
	if c.policy.MaxInFlight != 0 {
		return int64(c.policy.MaxInFlight)
	}
	return int64(cfg.MaxInFlight)
}

// RouteLoad 返回本客户端的在途一元请求数和指定方法能否尝试调用。
// 只读检查不占额度和半开探测资格，实际调用仍须经过准入。
func (c *Client) RouteLoad(method string) (int64, bool) {
	n := c.inFlight.Load()
	if c.closed.Load() || n >= c.limit(current(c.policy.Live)) {
		return n, false
	}
	if x, ok := c.breakers.Load(c.key(method)); ok {
		b := x.(*breaker)
		b.mu.Lock()
		ready := b.state == Closed || !b.probing && !time.Now().Before(b.retryAt)
		b.mu.Unlock()
		return n, ready
	}
	return n, true
}

func (c *Client) Stats(method string) Stats {
	var s Stats
	if x, ok := c.breakers.Load(c.key(method)); ok {
		b := x.(*breaker)
		b.mu.Lock()
		s.State, s.Changes = b.state, b.changes
		b.mu.Unlock()
	}
	if x, ok := c.counters.Load(method); ok {
		m := x.(*metrics)
		s.Active = m.active.Load()
		s.NotExecuted = m.results[NotExecuted].Load()
		s.Completed = m.results[Completed].Load()
		s.Unknown = m.results[Unknown].Load()
		s.Faults = m.faults.Load()
		s.Denied = m.denied.Load()
	}
	return s
}

type attempt struct {
	span     trace.Span // 一元调用或受管流的追踪记录，随最终结果结束。
	result   Result     // 最终上报的结果。
	start    time.Time  // 计时包含本地准入。
	meter    *metrics   // 方法独立统计。
	b        *breaker   // 目标熔断器。
	epoch    uint64     // 准入时的熔断周期。
	admitted bool       // 已占用探测资格或正常通过。
	phase    rpcPhase   // 客户端实际到达的阶段，零值为本地准入。
}

func (c *Client) begin(ctx context.Context, method string, a *attempt) error {
	a.start = time.Now()
	if c.policy.Observe != nil {
		a.result = Result{Target: c.target, Method: method, CallID: CallFrom(ctx).GetCallId()}
	}
	m, ok := c.counters.Load(method)
	if !ok {
		m, _ = c.counters.LoadOrStore(method, new(metrics))
	}
	a.meter = m.(*metrics)
	a.meter.active.Add(1)
	if c.closed.Load() {
		return c.finish(a, NotExecuted, ignored, ErrClosed)
	}
	if err := ctx.Err(); err != nil {
		return c.finish(a, NotExecuted, ignored, err)
	}
	key := c.key(method)
	b, ok := c.breakers.Load(key)
	if !ok {
		b, _ = c.breakers.LoadOrStore(key, &breaker{key: key, change: c.policy.OnStateChange, live: c.policy.Live})
	}
	a.b = b.(*breaker)
	a.epoch, a.admitted = a.b.acquire(a.start)
	if !a.admitted {
		return c.finish(a, NotExecuted, ignored, ErrOpen)
	}
	return nil
}

func (c *Client) finish(a *attempt, stage Stage, o outcome, err error) error {
	if c.closed.Load() {
		o = ignored
	}
	if o == fault && c.policy.ShouldTrip != nil && !c.policy.ShouldTrip(err) {
		o = ignored
	}
	a.meter.active.Add(-1)
	a.meter.results[stage].Add(1)
	if err == ErrOpen || err == ErrBusy {
		a.meter.denied.Add(1)
	}
	if o == fault {
		a.meter.faults.Add(1)
	}
	if a.admitted {
		a.b.record(a.epoch, time.Now(), o, err, false)
	}
	if a.span != nil {
		finishRPC(a.span, stage, a.phase, err)
	}
	if observe := c.policy.Observe; observe != nil {
		a.result.Stage, a.result.Err, a.result.Duration = stage, err, time.Since(a.start)
		observe(a.result)
	}
	if err != nil {
		return &deliveryError{stage, err}
	}
	return nil
}

func (c *Client) unary(parent context.Context, method string, req, reply any, cc *grpc.ClientConn, next grpc.UnaryInvoker, opts ...grpc.CallOption) error {
	var a attempt
	if tr := c.policy.Tracer; tr != nil {
		parent, a.span = tracing.StartTransport(parent, tr, "", method, trace.SpanKindClient)
	}
	if err := c.begin(parent, method, &a); err != nil {
		return err
	}
	cfg := current(c.policy.Live)
	limit, timeout := c.limit(cfg), c.policy.Timeout
	if timeout == 0 {
		timeout = cfg.Timeout
	}
	for {
		n := c.inFlight.Load()
		if n >= limit {
			return c.finish(&a, NotExecuted, ignored, ErrBusy)
		}
		if c.inFlight.CompareAndSwap(n, n+1) {
			break
		}
	}
	// 上游已有更短的预算时直接沿用，避免在多跳调用中反复构造取消上下文。
	ctx := parent
	if deadline, ok := parent.Deadline(); !ok || time.Until(deadline) > timeout {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(parent, timeout)
		defer cancel()
	}
	stage, o := NotExecuted, ignored
	var err error
	func() {
		defer c.inFlight.Add(-1)
		a.phase = preparePhase
		ctx, err = c.outgoing(ctx)
		if err != nil {
			return
		}
		if err = ctx.Err(); err != nil {
			return
		}
		deadline, _ := ctx.Deadline()
		remaining := time.Until(deadline)
		a.phase = invokePhase
		err = next(ctx, method, req, reply, cc, opts...)
		stage, o = classify(err)
		if parent.Err() == context.Canceled || (status.Code(err) == codes.DeadlineExceeded && remaining < time.Millisecond) {
			o = ignored
		}
	}()
	return c.finish(&a, stage, o, err)
}

type streamKey struct{}

// stream 将长流的结算权交给发送器，只有它能核对累计确认和超时。
func (c *Client) stream(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, next grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
	slot, _ := ctx.Value(streamKey{}).(**attempt)
	if slot == nil {
		return nil, &deliveryError{NotExecuted, errors.New("rpc: use OpenPush for managed streams")}
	}
	a := new(attempt)
	if tr := c.policy.Tracer; tr != nil {
		ctx, a.span = tracing.StartTransport(ctx, tr, "", method, trace.SpanKindClient)
	}
	if err := c.begin(ctx, method, a); err != nil {
		return nil, err
	}
	a.phase = preparePhase
	ctx, err := c.outgoing(ctx)
	if err != nil {
		return nil, c.finish(a, NotExecuted, ignored, err)
	}
	a.phase = openStreamPhase
	s, err := next(ctx, desc, cc, method, opts...)
	if err != nil {
		stage, o := classify(err)
		return nil, c.finish(a, stage, o, err)
	}
	a.phase = streamPhase
	*slot = a
	return s, nil
}
