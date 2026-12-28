package rpc

import (
	"errors"
	"math"
	"time"

	"github.com/mimis-s/mote/framework/app"
	"github.com/mimis-s/mote/framework/config"
	"github.com/mimis-s/mote/framework/di"
)

// Config 是一个节点共享的 RPC 配置。监听端口不改变注册中心公布的地址。
type Config struct {
	Port        int           `yaml:"port"`          // 本节点 TCP 监听端口。
	Connections int           `yaml:"connections"`   // 每个远端节点的连接数。
	MaxInFlight int           `yaml:"max_in_flight"` // 同一目标的并发一元请求上限。
	Timeout     time.Duration `yaml:"timeout"`       // 一元请求超时上限。
	Breaker     BreakerConfig `yaml:"breaker"`       // 每个隔离键的熔断策略。
	Push        PushConfig    `yaml:"push"`          // 每条推送流的背压参数。
	Batch       BatchConfig   `yaml:"batch"`         // 推送批次的刷新条件。
}

type BreakerConfig struct {
	Window              time.Duration `yaml:"window"`               // 滚动统计窗口，分为十个等长时间桶。
	MinRequests         int           `yaml:"min_requests"`         // 按故障比例熔断的最少样本数。
	FailureRate         float64       `yaml:"failure_rate"`         // 触发熔断的故障比例。
	ConsecutiveFailures int           `yaml:"consecutive_failures"` // 独立触发熔断的连续故障数。
	Cooldown            time.Duration `yaml:"cooldown"`             // 首次熔断冷却时间。
	MaxCooldown         time.Duration `yaml:"max_cooldown"`         // 探测失败时的退避上限。
	RecoverySuccesses   int           `yaml:"recovery_successes"`   // 关闭熔断器所需的连续成功探测数。
}

type BatchConfig struct {
	MaxCount int           `yaml:"max_count"` // 单批条目数，不能超过网关协议上限。
	MaxBytes int           `yaml:"max_bytes"` // 目标编码字节数，超限单条单独发送。
	MaxDelay time.Duration `yaml:"max_delay"` // 从首条入队起算的组批时间预算。
}

// DefaultConfig 返回独立的默认配置，可直接用于无文件启动。
func DefaultConfig() Config {
	c := Config{
		Port: 9100, Connections: 1, MaxInFlight: 256, Timeout: 3 * time.Second,
		Breaker: BreakerConfig{
			Window: 10 * time.Second, MinRequests: 20, FailureRate: 0.5, ConsecutiveFailures: 5,
			Cooldown: 3 * time.Second, MaxCooldown: 30 * time.Second, RecoverySuccesses: 2,
		},
		Batch: BatchConfig{MaxCount: batchLimit, MaxBytes: byteLimit, MaxDelay: time.Millisecond},
	}
	_ = c.Push.defaults()
	return c
}

func (c Config) Validate() error {
	if c.Port < 1 || c.Port > 65535 {
		return errors.New("rpc: port must be in [1, 65535]")
	}
	if c.Connections < 1 || c.MaxInFlight < 1 || c.Timeout <= 0 {
		return errors.New("rpc: connections, max_in_flight and timeout must be positive")
	}
	b := c.Breaker
	if b.Window < 10*time.Nanosecond || b.MinRequests < 1 || math.IsNaN(b.FailureRate) ||
		b.FailureRate <= 0 || b.FailureRate > 1 || b.ConsecutiveFailures < 1 || b.RecoverySuccesses < 1 ||
		b.Cooldown <= 0 || b.MaxCooldown < b.Cooldown || b.MaxCooldown > math.MaxInt64-200*time.Millisecond {
		return errors.New("rpc: invalid breaker thresholds, window or cooldown")
	}
	p := c.Push
	if p.QueueSize < 1 || p.QueueBytes < 1 || p.MaxPending < 1 || p.AckTimeout <= 0 {
		return errors.New("rpc: push limits must be positive")
	}
	if c.Batch.MaxCount < 1 || c.Batch.MaxCount > batchLimit || c.Batch.MaxBytes < 1 || c.Batch.MaxDelay <= 0 {
		return errors.New("rpc: batch.max_count must be in [1, 64], max_bytes and max_delay must be positive")
	}
	return nil
}

// RegisterFromConfig 登记节点共享的 *config.Live[Config]，未提供配置文件时使用默认值。
func RegisterFromConfig(b *app.Builder) {
	b.Add(di.SingleProvide(configFactory{}))
}

var defaults = DefaultConfig()

// 无文件的直接调用复用只读默认值。
func current(live *config.Live[Config]) *Config {
	if live != nil {
		if c := live.Get(); c != nil {
			return c
		}
	}
	return &defaults
}

type configFactory struct{}

func (configFactory) Constructor(file di.Optional[*config.Config]) (*config.Live[Config], error) {
	return config.Section[Config]("rpc").WithDefaults(file.Value, DefaultConfig)
}
