// Package redisx 在 DI 构建阶段创建并验证原生 go-redis 客户端。
package redisx

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/mimis-s/mote/framework/config"
	"github.com/redis/go-redis/v9"
)

type factory[T redis.UniversalClient] string

// New 按配置路径注册为 redis.UniversalClient，配合 di.SingleProvide 使用。
func New(path string) factory[redis.UniversalClient] {
	return NewAs[redis.UniversalClient](path)
}

// NewAs 用不同的具名接口区分同一节点上的多个连接池。
func NewAs[T redis.UniversalClient](path string) factory[T] {
	return factory[T](path)
}

// Constructor 只读取一次配置。成功后由 DI 关闭客户端，失败时由工厂自行释放。
func (f factory[T]) Constructor(file *config.Config) (T, error) {
	var zero T
	cfg, err := config.Read[Config](file, string(f))
	if err != nil {
		return zero, err
	}
	client := redis.NewUniversalClient(cfg.options())
	typed, ok := client.(T)
	if !ok {
		err := fmt.Errorf("redisx: %s: %T does not implement the requested client type", f, client)
		return zero, errors.Join(err, client.Close())
	}
	timeout := cfg.PingTimeout
	if timeout == 0 {
		timeout = 5 * time.Second
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	if err := client.Ping(ctx).Err(); err != nil {
		return zero, errors.Join(fmt.Errorf("redisx: %s: ping: %w", f, err), client.Close())
	}
	return typed, nil
}
