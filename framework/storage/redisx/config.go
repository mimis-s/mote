package redisx

import (
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

// Config 对应一个独立连接池的启动配置。除启动探测外，零值沿用 go-redis 默认值。
type Config struct {
	Mode             string        `yaml:"mode"`              // 部署模式，默认 standalone，也支持 sentinel 和 cluster。
	Addrs            []string      `yaml:"addrs"`             // 单机地址、哨兵地址或集群种子地址。
	Username         string        `yaml:"username"`          // 数据节点 ACL 用户名。
	Password         string        `yaml:"password"`          // 数据节点密码。
	DB               int           `yaml:"db"`                // 数据库编号，集群只支持 0。
	MasterName       string        `yaml:"master_name"`       // 哨兵监控的主节点名称。
	SentinelUsername string        `yaml:"sentinel_username"` // 哨兵 ACL 用户名。
	SentinelPassword string        `yaml:"sentinel_password"` // 哨兵密码，独立于数据节点。
	PoolSize         int           `yaml:"pool_size"`         // 每个数据节点的基础连接池大小。
	MinIdleConns     int           `yaml:"min_idle_conns"`    // 每个池维持的最少空闲连接数。
	MaxActiveConns   int           `yaml:"max_active_conns"`  // 每个池的连接总数上限，0 表示不额外限制。
	PoolTimeout      time.Duration `yaml:"pool_timeout"`      // 等待连接的超时时间。
	DialTimeout      time.Duration `yaml:"dial_timeout"`      // 建立连接的超时时间。
	ReadTimeout      time.Duration `yaml:"read_timeout"`      // 单次网络读取的超时时间。
	WriteTimeout     time.Duration `yaml:"write_timeout"`     // 单次网络写入的超时时间。
	PingTimeout      time.Duration `yaml:"ping_timeout"`      // 启动时 PING 的超时时间，默认 5 秒。
}

// Validate 在创建连接前检查模式和参数，错误中不包含认证信息。
func (c Config) Validate() error {
	if len(c.Addrs) == 0 {
		return errors.New("redisx: addrs is required")
	}
	for i, addr := range c.Addrs {
		host, port, err := net.SplitHostPort(addr)
		n, parseErr := strconv.ParseUint(port, 10, 16)
		if err != nil || host == "" || strings.ContainsAny(host, "@/ \t\r\n") || parseErr != nil || n == 0 {
			return fmt.Errorf("redisx: addrs[%d] must be host:port", i)
		}
	}
	switch c.Mode {
	case "", "standalone":
		if len(c.Addrs) != 1 {
			return errors.New("redisx: standalone requires exactly one address")
		}
	case "sentinel":
		if strings.TrimSpace(c.MasterName) == "" {
			return errors.New("redisx: sentinel requires master_name")
		}
	case "cluster":
		if c.DB != 0 {
			return errors.New("redisx: cluster requires db 0")
		}
	default:
		return errors.New("redisx: mode must be standalone, sentinel or cluster")
	}
	if c.Mode != "sentinel" && (c.MasterName != "" || c.SentinelUsername != "" || c.SentinelPassword != "") {
		return errors.New("redisx: sentinel options require sentinel mode")
	}
	if c.DB < 0 || c.PoolSize < 0 || c.MinIdleConns < 0 || c.MaxActiveConns < 0 {
		return errors.New("redisx: db and pool sizes cannot be negative")
	}
	if (c.PoolSize > 0 && c.MinIdleConns > c.PoolSize) || (c.MaxActiveConns > 0 && c.MinIdleConns > c.MaxActiveConns) {
		return errors.New("redisx: min_idle_conns exceeds pool capacity")
	}
	if c.PoolTimeout < 0 || c.DialTimeout < 0 || c.ReadTimeout < 0 || c.WriteTimeout < 0 || c.PingTimeout < 0 {
		return errors.New("redisx: timeouts cannot be negative")
	}
	return nil
}

func (c Config) options() *redis.UniversalOptions {
	return &redis.UniversalOptions{
		Addrs: c.Addrs, Username: c.Username, Password: c.Password, DB: c.DB,
		MasterName: c.MasterName, SentinelUsername: c.SentinelUsername, SentinelPassword: c.SentinelPassword,
		// 单个种子地址也必须使用集群客户端，不能依赖地址数量推断模式。
		IsClusterMode: c.Mode == "cluster", ContextTimeoutEnabled: true,
		PoolSize: c.PoolSize, MinIdleConns: c.MinIdleConns, MaxActiveConns: c.MaxActiveConns,
		PoolTimeout: c.PoolTimeout, DialTimeout: c.DialTimeout, ReadTimeout: c.ReadTimeout, WriteTimeout: c.WriteTimeout,
	}
}
