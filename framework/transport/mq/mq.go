// Package mq 使用 Core NATS 广播普通事件，使用 JetStream 分组处理可靠事件。
package mq

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/mimis-s/mote/framework/actor"
	"github.com/mimis-s/mote/framework/app"
	"github.com/mimis-s/mote/framework/clock"
	"github.com/mimis-s/mote/framework/config"
	"github.com/mimis-s/mote/framework/di"
	"github.com/mimis-s/mote/framework/event"
	"github.com/mimis-s/mote/framework/tracing"
	"github.com/mimis-s/mote/framework/uid"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"go.opentelemetry.io/otel/trace"
)

// Config 在节点启动时读取。共享同一命名空间的节点必须使用一致的持久化配置。
type Config struct {
	URL        string        `yaml:"url"`         // NATS 地址，可用逗号分隔多个节点。
	Namespace  string        `yaml:"namespace"`   // Subject 前缀，如 mote.prod.c1。
	Replicas   int           `yaml:"replicas"`    // 每个 Stream 的副本数。
	Workers    int           `yaml:"workers"`     // 每个持久消费者在本机的并发拉取数。
	MaxPending int           `yaml:"max_pending"` // 同一持久消费者跨节点共享的未确认上限。
	Timeout    time.Duration `yaml:"timeout"`     // 单次投递的业务时限。
	RetryDelay time.Duration `yaml:"retry_delay"` // 失败后的重投间隔。
	Attempts   int           `yaml:"attempts"`    // 转存失败队列前允许的总投递次数。
	GlobalAge  time.Duration `yaml:"global_age"`  // 全局事件保留时长。
}

func (cfg Config) defaults(mode app.Mode) Config {
	if cfg.URL == "" {
		cfg.URL = nats.DefaultURL
	}
	if cfg.Namespace == "" {
		cfg.Namespace = "mote.default"
	}
	if cfg.Replicas == 0 {
		cfg.Replicas = 1
		if mode == app.Cluster {
			cfg.Replicas = 3
		}
	}
	if cfg.Workers == 0 {
		cfg.Workers = 4
	}
	if cfg.MaxPending == 0 {
		cfg.MaxPending = 256
	}
	if cfg.Timeout == 0 {
		cfg.Timeout = 10 * time.Second
	}
	if cfg.RetryDelay == 0 {
		cfg.RetryDelay = time.Second
	}
	if cfg.Attempts == 0 {
		cfg.Attempts = 5
	}
	if cfg.GlobalAge == 0 {
		cfg.GlobalAge = 7 * 24 * time.Hour
	}
	return cfg
}

var namespace = regexp.MustCompile("^[a-zA-Z0-9_]+([.][a-zA-Z0-9_]+)*$")

func (cfg Config) Validate() error {
	switch {
	case !namespace.MatchString(cfg.Namespace) || cfg.URL == "":
		return errors.New("mq: invalid namespace or URL")
	case cfg.Replicas < 1 || cfg.Replicas > 5 || cfg.GlobalAge <= 0:
		return errors.New("mq: invalid replicas or global_age")
	case cfg.Workers < 1 || cfg.Workers > 1024 || cfg.MaxPending < cfg.Workers:
		return errors.New("mq: invalid workers or max_pending")
	case cfg.Timeout < time.Millisecond || cfg.Timeout > 24*time.Hour || cfg.RetryDelay <= 0 || cfg.Attempts < 1:
		return errors.New("mq: invalid timeout or retry settings")
	}
	return nil
}

// GatewayDispatch 由集群网关注入。只在完成业务提交或确认重复后返回 nil。
type GatewayDispatch func(context.Context, actor.EventRoute, event.Message) error

type factory struct {
	cfg Config // 节点配置默认值。
}

// Register 在节点上调用一次。可选的配置文件 mq 段覆盖传入的默认值。
func Register(b *app.Builder, cfg Config) {
	b.Add(di.SingleProvide(factory{cfg}), di.SingleProvide(senderFactory{}), di.SingleProvide(statsFactory{}),
		di.Bind[clock.Notifier, *client]())
}

func (f factory) Constructor(mode app.Mode, r *actor.Runtime, ready app.ReadySignal, file di.Optional[*config.Config], gateway di.Optional[GatewayDispatch], tr di.Optional[tracing.Provider]) (*client, error) {
	live, err := config.Section[Config]("mq").WithDefaults(file.Value, func() Config { return f.cfg.defaults(mode) })
	if err != nil {
		return nil, err
	}
	defer live.Close()
	cfg := *live.Get()
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return &client{cfg: cfg, mode: mode, r: r, gateway: gateway.Value, tracer: tr.Value, nodeReady: ready}, nil
}

type senderFactory struct{}

func (senderFactory) Constructor(c *client) (event.Publisher, error) { return c.publish, nil }

type Stats struct {
	Published uint64 // 已发出的普通事件及收到发布确认的可靠事件。
	Handled   uint64 // 成功处理次数。
	Failed    uint64 // 处理失败次数，含后续成功重试的投递。
	Retried   uint64 // 实际收到的重复投递次数。
	Dead      uint64 // 已得到失败流写入确认的次数。
	InFlight  int64  // 当前业务处理数量。
}

// Snapshot 可通过 DI 获取，只读统计不会向业务暴露底层连接。
type Snapshot func() Stats
type statsFactory struct{}

func (statsFactory) Constructor(c *client) (Snapshot, error) {
	return func() Stats {
		return Stats{Published: c.published.Load(), Handled: c.handled.Load(), Failed: c.failed.Load(), Retried: c.retried.Load(), Dead: c.dead.Load(), InFlight: c.inFlight.Load()}
	}, nil
}

type counters struct {
	published atomic.Uint64 // 已发布。
	handled   atomic.Uint64 // 已处理。
	failed    atomic.Uint64 // 处理失败。
	retried   atomic.Uint64 // 重投。
	dead      atomic.Uint64 // 已转存。
	inFlight  atomic.Int64  // 处理中。
}

// WithPublisher 供 Actor 以外的组件绑定由 DI 注入的发布函数。
func WithPublisher(ctx context.Context, p event.Publisher) context.Context {
	return context.WithValue(ctx, event.PublisherKey{}, p)
}

// PublishGlobal 默认从 UID 获取编号。重发待发记录时，最后一个参数传入原始事件编号。
func PublishGlobal[E event.Global](ctx context.Context, v E, id ...int64) error {
	return publish(ctx, 0, v, id)
}

// PublishTargeted 为每名接收玩家发布一条消息，重投同一玩家时复用原始编号。
func PublishTargeted[E event.Targeted](ctx context.Context, playerID int64, v E, id ...int64) error {
	if playerID <= 0 {
		return event.ErrInvalid
	}
	return publish(ctx, playerID, v, id)
}

func publish[E event.Value](ctx context.Context, player int64, v E, ids []int64) error {
	if ctx == nil || len(ids) > 1 {
		return event.ErrInvalid
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	send, _ := ctx.Value(event.PublisherKey{}).(event.Publisher)
	if send == nil {
		return errors.New("mq: publisher unavailable")
	}
	d, err := event.Describe[E]()
	if err != nil {
		return err
	}
	m := event.Message{Name: d.Name, PlayerID: player}
	if len(ids) > 0 {
		m.ID = ids[0]
	} else {
		id, err := uid.New()
		if err != nil {
			return err
		}
		m.ID = int64(id)
	}
	if m.ID <= 0 {
		return event.ErrInvalid
	}
	m.Data, err = event.Encode(v)
	if err != nil {
		return err
	}
	return send(ctx, d, m)
}

func (c *client) subject(d event.Type) string {
	delivery := "normal"
	if d.Reliable {
		delivery = "reliable"
	}
	return c.cfg.Namespace + "." + string(d.Scope) + "." + delivery + "." + d.Name
}
func (c *client) stream(suffix string) string {
	return strings.ReplaceAll(c.cfg.Namespace, ".", "-") + "_" + suffix
}
func (c *client) publish(ctx context.Context, d event.Type, m event.Message) (err error) {
	if !c.ready.Load() {
		return actor.ErrClosed
	}
	if err := m.Validate(d); err != nil {
		return err
	}
	data, err := json.Marshal(m)
	if err != nil {
		return err
	}
	msg := &nats.Msg{Subject: c.subject(d), Data: data}
	if c.tracer != nil {
		var span trace.Span
		ctx, span = tracing.StartTransport(ctx, c.tracer, "mq.publish ", d.Name, trace.SpanKindProducer)
		defer func() { tracing.Finish(span, err) }()
		msg.Header = make(nats.Header)
		c.tracer.Propagator().Inject(ctx, tracing.Carrier(msg.Header))
	}
	if d.Reliable {
		key := d.Name + ":" + strconv.FormatInt(m.PlayerID, 10) + ":" + strconv.FormatInt(m.ID, 10)
		_, err = c.js.PublishMsg(ctx, msg, jetstream.WithMsgID(key))
	} else {
		err = c.nc.PublishMsg(msg)
	}
	if err != nil {
		return fmt.Errorf("mq: publish %s: %w", msg.Subject, err)
	}
	c.published.Add(1)
	return nil
}
