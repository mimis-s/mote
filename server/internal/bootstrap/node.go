// Package bootstrap 装配游戏服务。单点和集群共用同一组声明。
package bootstrap

import (
	"os"

	"github.com/mimis-s/mote/framework/actor"
	"github.com/mimis-s/mote/framework/app"
	"github.com/mimis-s/mote/framework/config"
	"github.com/mimis-s/mote/framework/di"
	"github.com/mimis-s/mote/framework/logger"
	"github.com/mimis-s/mote/framework/registry"
	"github.com/mimis-s/mote/framework/router"
	"github.com/mimis-s/mote/framework/transport/mq"
	"github.com/mimis-s/mote/framework/transport/rpc"
	"github.com/mimis-s/mote/server/internal/battle"
	"github.com/mimis-s/mote/server/internal/contest"
	"github.com/mimis-s/mote/server/internal/gateway"
	"github.com/mimis-s/mote/server/internal/match"
	"github.com/mimis-s/mote/server/internal/player"
)

func Build(args []string) (*app.Application, error) {
	b, err := app.NewBuilderFromArgs(args)
	if err != nil {
		return nil, err
	}
	b.Add(di.SingleProvide(config.Section[logger.Config]("logger")), di.Single[*logger.Logger](), di.Single[*actor.Runtime](), di.Single[*contest.Store]())
	registry.RegisterFromConfig(b, registry.WithLogger())
	router.Register(b)
	rpc.RegisterFromConfig(b)
	// 未启用消息时保留原来的本地启动方式。重试窗口覆盖网关宕机后的在线键过期时间。
	if url := os.Getenv("MOTE_NATS_URL"); url != "" {
		b.Add(di.SingleProvide(gateway.DispatchProvider{}))
		mq.Register(b, mq.Config{URL: url, Attempts: 210})
	}
	if err := registerRPC(b); err != nil {
		return nil, err
	}
	// 依赖先启动，停服时先关闭网关。
	return b.AddService(battle.Service{}, match.Service{}, player.Service{}, gateway.Service{}).Build()
}
