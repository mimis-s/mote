package rpc

import (
	"context"
	"errors"
	"log/slog"
	"sync"

	"google.golang.org/grpc"
)

type connection struct {
	*grpc.ClientConn     // 复用底层传输，首条连接还承载推送流。
	active           int // 在途一元调用数，由连接池锁保护。
}

type pool struct {
	primary     *grpc.ClientConn     // 生命周期与客户端一致，单连接和推送流无需取得池锁。
	mu          sync.Mutex           // 只保护连接选择和计数，不在锁内拨号或执行请求。
	conns       []*connection        // 可接收新请求的连接。
	retiring    map[*connection]bool // 等待最后一个在途请求返回的连接。
	unsubscribe func()               // 停止接收配置变更。
	cancel      context.CancelFunc   // 取消后台扩容。
	growing     bool                 // 同时最多一个扩容协程。
	wg          sync.WaitGroup       // 等待拨号结束后再关闭节点。
}

type pooledConn struct {
	client *Client // 已生成的客户端始终通过同一个代理选择连接。
}

func (p pooledConn) Invoke(ctx context.Context, method string, in, out any, opts ...grpc.CallOption) error {
	c := p.client
	if c.unsubscribe != nil && current(c.policy.Live).Connections == 1 {
		return c.primary.Invoke(ctx, method, in, out, opts...)
	}
	c.mu.Lock()
	conn := c.conns[(c.next.Add(1)-1)%uint64(len(c.conns))]
	conn.active++
	c.mu.Unlock()
	defer func() {
		c.mu.Lock()
		conn.active--
		closeIdle := conn.active == 0 && c.retiring[conn]
		if closeIdle {
			delete(c.retiring, conn)
		}
		c.mu.Unlock()
		if closeIdle {
			_ = conn.Close()
		}
	}()
	return conn.Invoke(ctx, method, in, out, opts...)
}

func (p pooledConn) NewStream(ctx context.Context, desc *grpc.StreamDesc, method string, opts ...grpc.CallOption) (grpc.ClientStream, error) {
	return p.client.primary.NewStream(ctx, desc, method, opts...)
}

// 扩容可能使用阻塞拨号，不能卡住配置通知。缩容先移出轮询，保留所有在途调用。
func (c *Client) watchPool(opts []grpc.DialOption) {
	ctx, cancel := context.WithCancel(context.Background())
	c.cancel = cancel
	c.retiring = make(map[*connection]bool)
	resize := func(_, _ *Config) {
		c.mu.Lock()
		cfg := c.policy.Live.Get()
		if cfg == nil || c.closed.Load() {
			c.mu.Unlock()
			return
		}
		var idle []*connection
		for len(c.conns) > cfg.Connections {
			i := len(c.conns) - 1
			last := c.conns[i]
			c.conns[i] = nil
			c.conns = c.conns[:i]
			if last.active == 0 {
				idle = append(idle, last)
			} else {
				c.retiring[last] = true
			}
		}
		if !c.growing && len(c.conns) < cfg.Connections {
			c.growing = true
			c.wg.Add(1)
			go c.grow(ctx, opts)
		}
		c.mu.Unlock()
		for _, conn := range idle {
			_ = conn.Close()
		}
	}
	c.unsubscribe = c.policy.Live.OnChange(resize)
	resize(nil, nil)
}

func (c *Client) grow(ctx context.Context, opts []grpc.DialOption) {
	defer c.wg.Done()
	for {
		cfg := current(c.policy.Live)
		dialCtx, cancel := context.WithTimeout(ctx, cfg.Timeout)
		conn, err := grpc.DialContext(dialCtx, c.target.Endpoint, opts...)
		cancel()
		c.mu.Lock()
		next := c.policy.Live.Get()
		keep := err == nil && !c.closed.Load() && next != nil && len(c.conns) < next.Connections
		if keep {
			c.conns = append(c.conns, &connection{ClientConn: conn})
		}
		more := keep && len(c.conns) < next.Connections
		c.growing = more
		c.mu.Unlock()
		if err != nil && ctx.Err() == nil {
			slog.Error("RPC 扩容失败，保留已有连接", "endpoint", c.target.Endpoint, "error", err)
		}
		if !keep && conn != nil {
			_ = conn.Close()
		}
		if !more {
			return
		}
	}
}

func (c *Client) closePool() error {
	if c.unsubscribe != nil {
		c.unsubscribe()
		c.cancel()
	}
	c.mu.Lock()
	all := append([]*connection(nil), c.conns...)
	for conn := range c.retiring {
		all = append(all, conn)
	}
	c.retiring = nil
	c.mu.Unlock()
	c.wg.Wait()
	var err error
	for _, conn := range all {
		err = errors.Join(err, conn.Close())
	}
	return err
}
