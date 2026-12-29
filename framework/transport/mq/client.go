package mq

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/mimis-s/mote/framework/actor"
	"github.com/mimis-s/mote/framework/app"
	"github.com/mimis-s/mote/framework/event"
	"github.com/mimis-s/mote/framework/tracing"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// client 仅在节点内装配，业务只注入 event.Publisher 和 Snapshot。
type client struct {
	tracer    tracing.Provider    // 可选的消息发布与消费追踪器。
	counters                      // 节点累计统计。
	cfg       Config              // 启动时确定的配置。
	mode      app.Mode            // 单点和集群共用同一传输方式。
	r         *actor.Runtime      // 本机路由和执行组入口。
	gateway   GatewayDispatch     // 网关的会话归属分发器。
	nc        *nats.Conn          // 进程共享连接。
	js        jetstream.JetStream // 可靠消息上下文。
	ready     atomic.Bool         // 允许发布的时间窗口。
	nodeReady app.ReadySignal     // 等待目录发布成功后再处理业务事件。
	stop      chan struct{}       // 节点关闭时通知尚未单独停服的订阅者。
	mu        sync.Mutex          // 保护停服与新回调进入。
	closed    bool                // 禁止新回调。
	wg        sync.WaitGroup      // 已进入的业务回调。
	done      chan struct{}       // 拉取停止且在途回调全部退出。
}

func (c *client) Init(context.Context) error { return nil }

func (c *client) Start(ctx context.Context) error {
	nc, err := nats.Connect(c.cfg.URL, nats.Name(c.cfg.Namespace), nats.MaxReconnects(-1), nats.Timeout(3*time.Second))
	if err != nil {
		return fmt.Errorf("mq: connect: %w", err)
	}
	c.nc = nc
	c.js, err = jetstream.New(nc)
	if err != nil {
		return err
	}
	// Create 允许复用相同配置。遇到冲突时不覆盖其他节点维护的保留策略。
	for _, cfg := range []jetstream.StreamConfig{
		{Name: c.stream("GLOBAL"), Subjects: []string{c.cfg.Namespace + ".global.reliable.>"}, Retention: jetstream.LimitsPolicy, MaxAge: c.cfg.GlobalAge},
		{Name: c.stream("TARGET"), Subjects: []string{c.cfg.Namespace + ".target.reliable.>"}, Retention: jetstream.WorkQueuePolicy, Discard: jetstream.DiscardNew},
		{Name: c.stream("FAILED"), Subjects: []string{c.cfg.Namespace + ".failed.>"}, Retention: jetstream.LimitsPolicy, Discard: jetstream.DiscardNew},
	} {
		cfg.Storage = jetstream.FileStorage
		cfg.Replicas = c.cfg.Replicas
		if _, err = c.js.CreateStream(ctx, cfg); err != nil {
			return fmt.Errorf("mq: stream %s: %w", cfg.Name, err)
		}
	}
	c.ready.Store(true)
	return nil
}

// 一个消费计划对应一个逻辑服务。多个 Pod 只共享进度，不共享进程内处理函数。
type plan struct {
	stream string                      // 消费者所属流。
	name   string                      // 不含 Pod 编号的持久消费者名。
	routes map[string]actor.EventRoute // 由 Subject 精确查找事件和处理者。
	kind   string                      // 由实际消费服务的生命周期控制订阅。
}

func (c *client) BeforePublish(ctx context.Context, fail func(error)) error {
	globals, targets, gateways := c.r.EventRoutes()
	if len(targets) > 0 && c.gateway == nil {
		if c.mode != app.Standalone || len(gateways) != 1 {
			return errors.New("mq: gateway dispatch required for cluster or multiple gateways")
		}
		c.gateway = func(ctx context.Context, _ actor.EventRoute, m event.Message) error {
			ref := actor.Ref{Kind: gateways[0], ID: m.PlayerID}
			return c.r.Run(ctx, actor.Request{Self: ref, Origin: ref, RequestID: m.ID}, func(_ any, session actor.Context) error {
				return c.r.DeliverTargeted(session, m)
			})
		}
	}
	// 按服务统一解绑。即使启动只成功了一部分，回滚也会等待解绑完成。
	c.stop = make(chan struct{})
	stops := make(map[<-chan struct{}][]func())
	defer func() {
		for done, hooks := range stops {
			c.wg.Add(1)
			go func() {
				defer c.wg.Done()
				select {
				case <-done:
				case <-c.stop:
				}
				for _, stop := range hooks {
					stop()
				}
			}()
		}
	}()
	owner := func(route actor.EventRoute) string {
		if route.Type.Scope == event.TargetedScope {
			return gateways[0]
		}
		return route.Kind
	}
	plans := make(map[string]*plan)
	var normal []actor.EventRoute
	for _, route := range append(globals, targets...) {
		if !route.Type.Reliable {
			normal = append(normal, route)
			continue
		}
		name, stream := "service_"+route.Service, c.stream("GLOBAL")
		if route.Type.Scope == event.TargetedScope {
			name, stream = "gateway", c.stream("TARGET")
		}
		p := plans[name]
		if p == nil {
			p = &plan{kind: owner(route), stream: stream, name: name, routes: make(map[string]actor.EventRoute)}
			plans[name] = p
		}
		p.routes[c.subject(route.Type)] = route
	}
	// 所有持久消费者校验通过后才开放消息入口。
	consumers := make(map[*plan]jetstream.Consumer)
	for _, p := range plans {
		filters := make([]string, 0, len(p.routes))
		for s := range p.routes {
			filters = append(filters, s)
		}
		slices.Sort(filters)
		cfg := jetstream.ConsumerConfig{Durable: p.name, AckPolicy: jetstream.AckExplicitPolicy, AckWait: 2 * c.cfg.Timeout, MaxAckPending: c.cfg.MaxPending, MaxDeliver: -1}
		if p.name == "gateway" {
			cfg.FilterSubject = c.cfg.Namespace + ".target.reliable.>"
		} else if len(filters) == 1 {
			cfg.FilterSubject = filters[0]
		} else {
			cfg.FilterSubjects = filters
		}
		consumer, err := c.js.CreateConsumer(ctx, p.stream, cfg)
		if err != nil {
			return fmt.Errorf("mq: consumer %s: %w", p.name, err)
		}
		consumers[p] = consumer
	}
	for _, route := range normal {
		subject := c.subject(route.Type)
		done := c.r.EventServiceDone(owner(route))
		handler := func(msg *nats.Msg) {
			select {
			case <-c.nodeReady:
				c.process(done, route, msg.Data, msg.Header, nil)
			case <-c.stop:
			case <-done:
			}
		}
		var sub *nats.Subscription
		var err error
		if route.Type.Scope == event.TargetedScope {
			sub, err = c.nc.QueueSubscribe(subject, "gateway", handler)
		} else {
			sub, err = c.nc.Subscribe(subject, handler)
		}
		if err != nil {
			return err
		}
		stops[done] = append(stops[done], func() { _ = sub.Unsubscribe() })
	}
	for p, consumer := range consumers {
		c.wg.Add(1)
		go c.consume(p, consumer, fail)
	}
	return c.nc.FlushWithContext(ctx)
}

// 就绪前只创建并验证持久消费者，不占用投递次数和确认窗口。
func (c *client) consume(p *plan, consumer jetstream.Consumer, fail func(error)) {
	defer c.wg.Done()
	done := c.r.EventServiceDone(p.kind)
	select {
	case <-c.nodeReady:
	case <-c.stop:
		return
	case <-done:
		return
	}
	for range c.cfg.Workers {
		select {
		case <-c.stop:
			return
		case <-done:
			return
		default:
		}
		worker, err := consumer.Consume(func(msg jetstream.Msg) {
			c.process(done, p.routes[msg.Subject()], msg.Data(), msg.Headers(), msg)
		}, jetstream.PullMaxMessages(1), jetstream.ConsumeErrHandler(func(_ jetstream.ConsumeContext, err error) {
			if errors.Is(err, jetstream.ErrConsumerDeleted) || errors.Is(err, jetstream.ErrStreamNotFound) {
				fail(err)
				return
			}
			slog.Warn("MQ 拉取异常", "consumer", p.name, "error", err)
		}))
		if err != nil {
			fail(fmt.Errorf("mq: start consumer %s: %w", p.name, err))
			return
		}
		defer worker.Stop()
	}
	select {
	case <-done:
	case <-c.stop:
	}
}

// Seal 停止拉取并拒绝新回调，仍允许在途业务发布事件。
func (c *client) Seal() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.closed {
		c.closed = true
		if c.stop != nil {
			close(c.stop)
		}
		c.done = make(chan struct{})
		go func() {
			c.wg.Wait()
			close(c.done)
		}()
	}
}

// Quiesce 仅停止当前节点的订阅，未确认的消息由存活节点接管。
func (c *client) Quiesce(ctx context.Context) error {
	c.Seal()
	select {
	case <-c.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (c *client) Stop(ctx context.Context) error {
	err := c.Quiesce(ctx)
	c.ready.Store(false)
	if c.nc != nil {
		if c.nc.IsConnected() {
			flush, cancel := context.WithTimeout(ctx, 2*time.Second)
			err = errors.Join(err, c.nc.FlushWithContext(flush))
			cancel()
		}
		c.nc.Close()
	}
	return err
}
