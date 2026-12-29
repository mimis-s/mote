package mq

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/mimis-s/mote/framework/actor"
	"github.com/mimis-s/mote/framework/event"
	"github.com/mimis-s/mote/framework/tracing"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"go.opentelemetry.io/otel/trace"
)

// process 在 NATS 的订阅回调内同步执行。只允许拿到原始消息的消费者确认。
func (c *client) process(route actor.EventRoute, data []byte, headers nats.Header, msg jetstream.Msg) {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return
	}
	c.wg.Add(1)
	c.mu.Unlock()
	defer c.wg.Done()
	c.inFlight.Add(1)
	defer c.inFlight.Add(-1)
	parent := context.Background()
	var span trace.Span
	if c.tracer != nil {
		parent = c.tracer.Propagator().Extract(parent, tracing.Carrier(headers))
		parent, span = tracing.StartTransport(parent, c.tracer, "mq.consume ", route.Type.Name, trace.SpanKindConsumer)
	}
	err := c.deliver(parent, route, data)
	if span != nil {
		tracing.Finish(span, err)
	}
	if err != nil {
		c.failed.Add(1)
		slog.WarnContext(parent, "MQ 事件处理失败", "event", route.Type.Name, "service", route.Service, "error", err)
	} else {
		c.handled.Add(1)
	}
	if msg == nil {
		return
	}
	meta, metaErr := msg.Metadata()
	if metaErr != nil {
		slog.Error("MQ 投递元数据异常", "error", metaErr)
		return
	}
	if meta.NumDelivered > 1 {
		c.retried.Add(1)
	}
	if err != nil {
		// 停服引发的关闭错误不直接转存，交给仍在线的节点重新投递。
		if errors.Is(err, actor.ErrClosed) || meta.NumDelivered < uint64(c.cfg.Attempts) {
			if nakErr := msg.NakWithDelay(c.cfg.RetryDelay); nakErr != nil {
				slog.Warn("MQ 请求重投失败", "error", nakErr)
			}
			return
		}
		if saveErr := c.saveFailed(msg, meta, err); saveErr != nil {
			slog.Error("MQ 失败消息转存失败，保留原消息", "error", saveErr)
			_ = msg.NakWithDelay(c.cfg.RetryDelay)
			return
		}
		c.dead.Add(1)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if ackErr := msg.DoubleAck(ctx); ackErr != nil {
		slog.Warn("MQ 确认结果未知", "error", ackErr)
	}
}

func (c *client) deliver(parent context.Context, route actor.EventRoute, data []byte) (err error) {
	defer func() {
		if v := recover(); v != nil {
			err = fmt.Errorf("%w: %v", actor.ErrPanic, v)
		}
	}()
	var m event.Message
	if err = json.Unmarshal(data, &m); err != nil {
		return err
	}
	if route.Kind == "" {
		return actor.ErrNotFound
	}
	if err = m.Validate(route.Type); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(parent, c.cfg.Timeout)
	defer cancel()
	if route.Type.Scope == event.TargetedScope {
		return c.gateway(ctx, route, m)
	}
	return c.r.DeliverGlobal(ctx, route.Kind, m)
}

// 使用原始字节保存坏消息，即使 JSON 损坏也可以人工排查、补投。
type failedMessage struct {
	Subject  string `json:"subject"`  // 首次发布的 Subject。
	Consumer string `json:"consumer"` // 失败的逻辑订阅方。
	Sequence uint64 `json:"sequence"` // 来源流的消息序号。
	Reason   string `json:"reason"`   // 最后一次处理错误。
	Payload  []byte `json:"payload"`  // 原始信封，JSON 中按 Base64 保存。
}

func (c *client) saveFailed(msg jetstream.Msg, meta *jetstream.MsgMetadata, cause error) error {
	data, err := json.Marshal(failedMessage{msg.Subject(), meta.Consumer, meta.Sequence.Stream, cause.Error(), msg.Data()})
	if err != nil {
		return err
	}
	key := fmt.Sprintf("%s:%s:%d", meta.Stream, meta.Consumer, meta.Sequence.Stream)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_, err = c.js.Publish(ctx, c.cfg.Namespace+".failed."+meta.Consumer, data, jetstream.WithMsgID(key))
	return err
}
