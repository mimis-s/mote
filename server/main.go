// Command server 是单点和集群共用的游戏服入口。
package main

import (
	"context"
	"os"

	"github.com/mimis-s/mote/framework/logger"
	"github.com/mimis-s/mote/server/internal/bootstrap"
)

func main() {
	args := os.Args[1:]
	if os.Getenv("MOTE_CONFIG") == "" {
		args = append([]string{"--config", "server/config/standalone.yaml"}, args...)
	}
	node, err := bootstrap.Build(args)
	if err == nil {
		err = node.RunWithSignals(context.Background())
	}
	if err != nil {
		logger.Bootstrap().Error("游戏服退出", "error", err)
		os.Exit(1)
	}
}
