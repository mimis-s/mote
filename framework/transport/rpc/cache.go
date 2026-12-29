package rpc

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"sync"
	"time"

	"github.com/mimis-s/mote/framework/app"
	"github.com/mimis-s/mote/framework/config"
	"github.com/mimis-s/mote/framework/di"
	"github.com/mimis-s/mote/framework/registry"
	"github.com/mimis-s/mote/framework/tracing"
	"google.golang.org/grpc"
)

// ClientCache 在本进程内按完整节点身份复用 Client。调用方只借用，不关闭共享客户端。
type ClientCache struct {
	reg       *registry.Registry               // 只读本机服务发现快照。
	policy    Policy                           // 所有目标共享的调用策略。
	opts      []grpc.DialOption                // 由启动层提供的凭证和拨号选项。
	clients   sync.Map                         // registry.Target 到已创建的 *Client。
	mu        sync.Mutex                       // 只保护首次创建、移除与关闭的交接，不在锁内拨号。
	pending   map[registry.Target]*pendingDial // 每个冷目标最多一个创建任务。
	run       context.Context                  // 拨号和回收任务的共同生命周期。
	cancel    context.CancelFunc               // 停服时取消所有后台任务。
	wg        sync.WaitGroup                   // 等待扫描、创建和移除任务退出。
	closeOnce sync.Once                        // 并发关闭只执行一次。
	closeErr  error                            // 首次关闭的结果。
}

type pendingDial struct {
	ready  chan struct{}      // 关闭后所有等待者都能读取结果。
	cancel context.CancelFunc // 节点被移除时取消本次拨号。
	client *Client            // 创建并成功发布的客户端。
	err    error              // 创建失败的原因，失败结果不缓存。
}

// NewClientCache 手动创建时由调用者 Close。首次访问远端才启动回收循环。
func NewClientCache(reg *registry.Registry, policy Policy, opts ...grpc.DialOption) *ClientCache {
	run, cancel := context.WithCancel(context.Background())
	return &ClientCache{reg: reg, policy: policy, opts: slices.Clone(opts), run: run, cancel: cancel}
}

// RegisterClientCache 在节点登记共享缓存，沿用可选的 RPC 热更新配置。
func RegisterClientCache(b *app.Builder, policy Policy, opts ...grpc.DialOption) {
	b.Add(di.SingleProvide(cacheFactory{policy: policy, opts: slices.Clone(opts)}))
}

type cacheFactory struct {
	policy Policy            // 显式设置的策略优先。
	opts   []grpc.DialOption // 构建节点时传给缓存的拨号选项。
}

// ResultObserver 供节点采集跨连接代次的调用结果和耗时。
type ResultObserver interface{ ObserveRPC(Result) }

func (f cacheFactory) Constructor(reg *registry.Registry, live di.Optional[*config.Live[Config]], tr di.Optional[tracing.Provider], observer di.Optional[ResultObserver]) (*ClientCache, error) {
	if f.policy.Tracer == nil {
		f.policy.Tracer = tr.Value
	}
	if observer.Value != nil {
		previous := f.policy.Observe
		f.policy.Observe = func(result Result) {
			observer.Value.ObserveRPC(result)
			if previous != nil {
				previous(result)
			}
		}
	}
	if f.policy.Live == nil {
		f.policy.Live = live.Value
	}
	return NewClientCache(reg, f.policy, f.opts...), nil
}

// CacheStats 是本机连接缓存的瞬时统计，节点代次回收后不再计入。
type CacheStats struct {
	Targets  int   // 正在复用的远端节点数。
	InFlight int64 // 正在占用额度的一元调用数。
	Open     int   // 当前打开的熔断器数。
	HalfOpen int   // 正在进行半开探测的熔断器数。
}

// Stats 只遍历当前缓存和熔断器，不访问注册中心，不触发拨号。
func (c *ClientCache) Stats() CacheStats {
	var s CacheStats
	c.clients.Range(func(_, value any) bool {
		client := value.(*Client)
		s.Targets++
		s.InFlight += client.inFlight.Load()
		client.breakers.Range(func(_, value any) bool {
			b := value.(*breaker)
			b.mu.Lock()
			state := b.state
			b.mu.Unlock()
			switch state {
			case Open:
				s.Open++
			case HalfOpen:
				s.HalfOpen++
			}
			return true
		})
		return true
	})
	return s
}

// Load 供 Router 抽样，不拨号、不等待创建，也不占用半开探测资格。
func (c *ClientCache) Load(target registry.Target, method string) (int64, bool) {
	select {
	case <-c.run.Done():
		return 0, false
	default:
	}
	if v, ok := c.clients.Load(target); ok {
		return v.(*Client).RouteLoad(method)
	}
	return 0, true
}

// Get 仅接受最新目录中的远端节点。取消等待不影响同一目标的其他调用者。
func (c *ClientCache) Get(ctx context.Context, target registry.Target) (*Client, error) {
	if err := ctx.Err(); err != nil {
		return nil, &deliveryError{NotExecuted, err}
	}
	if err := c.validate(target); err != nil {
		return nil, &deliveryError{NotExecuted, err}
	}
	if v, ok := c.clients.Load(target); ok {
		return v.(*Client), nil
	}
	return c.create(ctx, target)
}

func (c *ClientCache) validate(target registry.Target) error {
	select {
	case <-c.run.Done():
		return ErrClosed
	default:
	}
	if c.reg == nil {
		return registry.ErrUnavailable
	}
	s, err := c.reg.Snapshot()
	if err != nil {
		return err
	}
	if t, ok := s.Lookup(target.MachineID); !ok || t != target || target.MachineID == s.LocalID() || target.Generation == 0 {
		return ErrClosed
	}
	return nil
}

func (c *ClientCache) create(ctx context.Context, target registry.Target) (*Client, error) {
	c.mu.Lock()
	if c.run.Err() != nil {
		c.mu.Unlock()
		return nil, &deliveryError{NotExecuted, ErrClosed}
	}
	if v, ok := c.clients.Load(target); ok {
		c.mu.Unlock()
		return v.(*Client), nil
	}
	if c.pending == nil {
		c.pending = make(map[registry.Target]*pendingDial)
		c.wg.Add(1)
		go c.sweep()
	}
	p := c.pending[target]
	if p == nil {
		timeout := c.policy.Timeout
		if timeout == 0 {
			timeout = current(c.policy.Live).Timeout
		}
		dialCtx, cancel := context.WithTimeout(c.run, timeout)
		p = &pendingDial{ready: make(chan struct{}), cancel: cancel}
		c.pending[target] = p
		c.wg.Add(1)
		go c.dial(dialCtx, target, p)
	}
	c.mu.Unlock()
	select {
	case <-ctx.Done():
		return nil, &deliveryError{NotExecuted, ctx.Err()}
	case <-p.ready:
		return p.client, p.err
	}
}

func (c *ClientCache) dial(ctx context.Context, t registry.Target, p *pendingDial) {
	defer c.wg.Done()
	defer p.cancel()
	client, err := Dial(ctx, Target{InstanceID: t.InstanceID, Generation: t.Generation, Endpoint: t.Endpoint}, c.policy, c.opts...)
	c.mu.Lock()
	// Remove 后可能已由另一批请求创建了新任务，迟到结果不可覆盖它。
	if c.pending[t] != p {
		err = ErrClosed
	} else {
		delete(c.pending, t)
		if c.run.Err() != nil {
			err = ErrClosed
		} else if err == nil {
			err = c.validate(t)
		}
	}
	if err == nil {
		c.clients.Store(t, client)
		p.client = client
	} else {
		p.err = &deliveryError{NotExecuted, err}
	}
	c.mu.Unlock()
	if err != nil && client != nil {
		_ = client.Close()
	}
	close(p.ready)
}

// Remove 只移除指定代次和地址，正在创建的旧连接也不能再发布。
func (c *ClientCache) Remove(t registry.Target) error {
	c.mu.Lock()
	if c.run.Err() != nil {
		c.mu.Unlock()
		return c.Close()
	}
	p := c.pending[t]
	delete(c.pending, t)
	v, ok := c.clients.LoadAndDelete(t)
	if ok {
		// 先摘除再关连接，避免 Close 在本次资源释放前返回。
		c.wg.Add(1)
	}
	c.mu.Unlock()
	if p != nil {
		p.cancel()
		<-p.ready
	}
	if ok {
		defer c.wg.Done()
		return v.(*Client).Close()
	}
	return nil
}

func (c *ClientCache) sweep() {
	defer c.wg.Done()
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-c.run.Done():
			return
		case <-ticker.C:
			c.prune()
		}
	}
}

func (c *ClientCache) prune() {
	// 目录不可用时保留已有连接。逐项取快照，避免旧快照误删扫描期间新加入的节点。
	c.clients.Range(func(k, v any) bool {
		s, err := c.reg.Snapshot()
		if err != nil {
			return false
		}
		t := k.(registry.Target)
		if current, ok := s.Lookup(t.MachineID); !ok || current != t {
			if c.clients.CompareAndDelete(t, v) {
				if err := v.(*Client).Close(); err != nil {
					slog.Warn("回收失效 RPC 连接失败", "endpoint", t.Endpoint, "error", err)
				}
			}
		}
		return true
	})
}

// Close 由节点 DI 释放，取消尚未完成的拨号，停止扫描并关闭所有客户端。
func (c *ClientCache) Close() error {
	c.closeOnce.Do(func() {
		c.mu.Lock()
		c.cancel()
		c.mu.Unlock()
		c.wg.Wait()
		c.clients.Range(func(k, v any) bool {
			c.clients.Delete(k)
			c.closeErr = errors.Join(c.closeErr, v.(*Client).Close())
			return true
		})
	})
	return c.closeErr
}
