package mq

import (
	"context"
	"strconv"

	"github.com/mimis-s/mote/framework/actor"
	"github.com/mimis-s/mote/framework/clock"
	"github.com/nats-io/nats.go"
)

// Publish 用 Core NATS 发送时钟版本。计划仍由 Redis 保存，不进入业务事件流。
func (c *client) Publish(ctx context.Context, s clock.Snapshot) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !c.ready.Load() {
		return actor.ErrClosed
	}
	return c.nc.Publish(c.cfg.Namespace+".clock.revision", strconv.AppendUint(nil, s.Revision, 10))
}

// Subscribe 每个节点独立订阅，收到通知后由 GameClock 合并刷新请求。
func (c *client) Subscribe(ctx context.Context, notify func(clock.Snapshot)) (func(), error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !c.ready.Load() {
		return nil, actor.ErrClosed
	}
	sub, err := c.nc.Subscribe(c.cfg.Namespace+".clock.revision", func(msg *nats.Msg) {
		if ctx.Err() != nil || len(msg.Data) > 20 {
			return
		}
		if rev, err := strconv.ParseUint(string(msg.Data), 10, 64); err == nil && rev > 0 {
			notify(clock.Snapshot{Revision: rev})
		}
	})
	if err != nil {
		return nil, err
	}
	unsubscribe := func() { _ = sub.Unsubscribe() }
	// 首次读 Redis 前确认订阅已生效，避免错过读库与订阅之间的调时。
	flush, cancel := context.WithTimeout(ctx, c.cfg.Timeout)
	defer cancel()
	if err := c.nc.FlushWithContext(flush); err != nil {
		unsubscribe()
		return nil, err
	}
	return unsubscribe, nil
}
