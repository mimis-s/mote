package registry

import (
	"context"
	"errors"
	"math/rand/v2"
	"time"
)

// 后端只负责远端所有权与目录。申请返回请求发出前的本地时刻，避免网络延迟延长授权。
type backend interface {
	acquire(context.Context, Config, *Node) (time.Time, error)
	renew(context.Context, Node) error
	publish(context.Context, Node) error
	release(context.Context, Node) error
	follow(context.Context, *directory) error
	close() error
}

func connect(c Config) (backend, error) {
	switch c.Backend {
	case "redis":
		return connectRedis(c), nil
	case "kubernetes":
		return connectKubernetes(c)
	case "etcd":
		return connectEtcd(c)
	default:
		return nil, errors.New("registry: unknown backend")
	}
}

// 多个节点同时启动时分散候选编号。最终所有权由后端条件写入决定。
func candidates(c Config) []uint16 {
	ids := make([]uint16, int(c.MachineID.Max-c.MachineID.Min)+1)
	for i := range ids {
		ids[i] = c.MachineID.Min + uint16(i)
	}
	rand.Shuffle(len(ids), func(i, j int) { ids[i], ids[j] = ids[j], ids[i] })
	return ids
}
