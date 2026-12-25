// registry 包统一管理节点身份、机器编号租约和可用服务目录。
package registry

import (
	"context"
	"errors"
	"log/slog"
	"math"
	"net/url"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/util/validation"

	"github.com/mimis-s/mote/framework/app"
	"github.com/mimis-s/mote/framework/config"
	"github.com/mimis-s/mote/framework/di"
	"github.com/mimis-s/mote/framework/logger"
	"github.com/mimis-s/mote/framework/uid"
)

// Config 是节点启动时的配置快照。运行期间变更身份或编号范围需要重新启动。
type Config struct {
	Backend       string           `yaml:"backend"`        // 集群选 redis、kubernetes 或 etcd。单点始终使用内存。
	Namespace     string           `yaml:"namespace"`      // 同一注册域的节点必须共享前缀。
	Endpoint      string           `yaml:"endpoint"`       // 节点对其他进程公布的直连地址。
	MachineID     uid.Cluster      `yaml:"machine_id"`     // 集群允许分配的编号闭区间。
	LeaseTTL      time.Duration    `yaml:"lease_ttl"`      // 节点租约有效期，默认 30 秒。
	RenewInterval time.Duration    `yaml:"renew_interval"` // 续租周期，默认有效期的三分之一。
	SafetyMargin  time.Duration    `yaml:"safety_margin"`  // 本地提前失效的余量，默认有效期的六分之一。
	Redis         RedisConfig      `yaml:"redis"`          // Redis 连接配置。
	Kubernetes    KubernetesConfig `yaml:"kubernetes"`     // Kubernetes API 访问配置。
	Etcd          EtcdConfig       `yaml:"etcd"`           // 独立 etcd 集群连接配置。
}

type KubernetesConfig struct {
	Namespace  string `yaml:"namespace"`  // 存放 Lease 的 Kubernetes 命名空间，默认使用 Pod 所在命名空间。
	Kubeconfig string `yaml:"kubeconfig"` // 集群外使用的可信配置文件，默认使用 Pod 身份。
}

type EtcdConfig struct {
	Endpoints []string `yaml:"endpoints"` // 独立 etcd 的客户端地址，需显式指定 http 或 https。
	Username  string   `yaml:"username"`  // 可选的 etcd 用户名。
	Password  string   `yaml:"password"`  // 对应用户的密码。
	CAFile    string   `yaml:"ca_file"`   // 自签根证书路径，留空使用系统根证书。
	CertFile  string   `yaml:"cert_file"` // 双向 TLS 客户端证书路径。
	KeyFile   string   `yaml:"key_file"`  // 双向 TLS 客户端私钥路径。
}

// RedisConfig 只包含注册中心需要的连接参数。
type RedisConfig struct {
	Addrs    []string `yaml:"addrs"`    // 一个单机地址或多个 Redis Cluster 种子地址。
	Username string   `yaml:"username"` // Redis 用户名。
	Password string   `yaml:"password"` // Redis 密码。
	DB       int      `yaml:"db"`       // 单机数据库编号，Redis Cluster 只使用 0。
}

func (c *Config) defaults() {
	if c.Backend == "" {
		c.Backend = "redis"
	}
	if c.Namespace == "" {
		c.Namespace = "mote"
	}
	if c.LeaseTTL == 0 {
		c.LeaseTTL = 30 * time.Second
	}
	if c.RenewInterval == 0 {
		c.RenewInterval = c.LeaseTTL / 3
	}
	if c.SafetyMargin == 0 {
		c.SafetyMargin = c.LeaseTTL / 6
	}
	if c.MachineID == (uid.Cluster{}) {
		c.MachineID = uid.Cluster{Min: 1, Max: uid.MaxMachineID}
	}
}

// Validate 校验通用选项。集群专用的必填项由构造器根据运行模式检查。
func (c Config) Validate() error {
	c.defaults()
	if strings.ContainsAny(c.Namespace, "{}") || strings.TrimSpace(c.Namespace) == "" {
		return errors.New("registry: invalid namespace")
	}
	if c.LeaseTTL < 10*time.Millisecond || c.LeaseTTL%time.Millisecond != 0 ||
		c.SafetyMargin < time.Millisecond || c.SafetyMargin >= c.LeaseTTL ||
		c.RenewInterval < time.Millisecond || c.RenewInterval >= c.LeaseTTL-c.SafetyMargin {
		return errors.New("registry: invalid lease duration, renewal interval or safety margin")
	}
	switch c.Backend {
	case "kubernetes", "etcd":
		if c.LeaseTTL%time.Second != 0 || c.LeaseTTL/time.Second > math.MaxInt32 {
			return errors.New("registry: lease_ttl must be a positive whole number of seconds")
		}
		if c.Backend == "kubernetes" {
			if len(validation.IsDNS1123Label(c.Namespace)) != 0 ||
				(c.Kubernetes.Namespace != "" && len(validation.IsDNS1123Label(c.Kubernetes.Namespace)) != 0) {
				return errors.New("registry: invalid Kubernetes namespace or registry label")
			}
		} else if strings.Contains(c.Namespace, "/") || c.Namespace == "." || c.Namespace == ".." {
			return errors.New("registry: invalid etcd namespace")
		}
	case "redis":
		for _, addr := range c.Redis.Addrs {
			if strings.TrimSpace(addr) == "" {
				return errors.New("registry: empty Redis address")
			}
		}
		if c.Redis.DB < 0 || len(c.Redis.Addrs) > 1 && c.Redis.DB != 0 {
			return errors.New("registry: invalid Redis database")
		}
	default:
		return errors.New("registry: backend must be redis, kubernetes or etcd")
	}
	return c.MachineID.Validate()
}

func (c Config) validateCluster() error {
	if strings.TrimSpace(c.Endpoint) == "" {
		return errors.New("registry: cluster requires endpoint")
	}
	switch c.Backend {
	case "redis":
		if len(c.Redis.Addrs) == 0 {
			return errors.New("registry: missing redis.addrs")
		}
	case "etcd":
		e := c.Etcd
		if len(e.Endpoints) == 0 || (e.CertFile == "") != (e.KeyFile == "") || (e.Username == "") != (e.Password == "") {
			return errors.New("registry: missing etcd endpoints or incomplete credentials")
		}
		scheme := ""
		for _, addr := range e.Endpoints {
			u, err := url.Parse(addr)
			if err != nil || !strings.HasPrefix(addr, u.Scheme+"://") || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || u.Path != "" ||
				(u.Scheme != "https" && u.Scheme != "http") || (scheme != "" && scheme != u.Scheme) {
				return errors.New("registry: invalid or mixed etcd endpoint schemes")
			}
			scheme = u.Scheme
		}
		if scheme == "http" && (e.CAFile != "" || e.CertFile != "" || e.Password != "") {
			return errors.New("registry: etcd credentials require https")
		}
	}
	return nil
}

// TimeWindowStore 原子预留 [start, end) 发号刻度。只有持久化成功后才能返回 nil。
// start 小于历史预留上界时必须拒绝，禁止回收旧窗口或向后移动上界。
type TimeWindowStore interface {
	Reserve(ctx context.Context, machineID uint16, start, end int64) error
}

// Option 选择注册中心复用的节点日志和时间窗口存储。
type Option struct {
	bind      di.Provider // 将持久化实现绑定到可选的时间窗口接口。
	useLogger bool        // 从节点注入共享日志，未指定时使用启动日志。
}

// WithLogger 使用节点已登记的 *logger.Logger，继承输出、级别和热更新。
func WithLogger() Option { return Option{useLogger: true} }

// WithTimeWindowStore 复用已登记的节点单例。缺少该依赖时 Build 直接失败。
func WithTimeWindowStore[T TimeWindowStore]() Option {
	return Option{bind: di.Bind[TimeWindowStore, T]()}
}

// Register 一次登记注册中心、只读租约接口和共享的 UID 发号器。
func Register(b *app.Builder, cfg Config, options ...Option) {
	b.Add(di.Supply(cfg))
	register(b, options)
}

// RegisterFromConfig 从 Config 组件的 registry 段读取节点配置。
func RegisterFromConfig(b *app.Builder, options ...Option) {
	b.Add(di.SingleProvide(config.Section[Config]("registry")), di.SingleProvide(snapshotFactory{}))
	register(b, options)
}

func register(b *app.Builder, options []Option) {
	var logged, protected bool
	for _, opt := range options {
		if opt.useLogger {
			logged = true
			continue
		}
		b.Add(opt.bind)
		protected = true
	}
	if logged {
		b.Add(di.Provide(logFactory{}))
	} else {
		b.Add(di.Supply(logSink{}))
	}
	if protected {
		b.Add(di.SingleProvide(protectedFactory{}))
	} else {
		b.Add(di.SingleProvide(factory{}))
	}
	b.Add(di.Bind[uid.LeaseSource, *Registry](), di.SingleProvide(generatorFactory{}))
}

// 只借用节点日志的结构化接口，注册中心不拥有输出和关闭权限。
type logSink struct {
	log *slog.Logger // 为空时使用启动日志。
}

type logFactory struct{}

func (logFactory) Constructor(l *logger.Logger) (logSink, error) {
	return logSink{log: l.Logger}, nil
}

type snapshotFactory struct{}

func (snapshotFactory) Constructor(live *config.Live[Config]) (Config, error) {
	return *live.Get(), nil
}

type factory struct{}

func (factory) Constructor(mode app.Mode, cfg Config, sink logSink) (*Registry, error) {
	return newRegistry(mode, cfg, nil, sink.log)
}

type protectedFactory struct{}

func (protectedFactory) Constructor(mode app.Mode, cfg Config, store TimeWindowStore, sink logSink) (*Registry, error) {
	if store == nil {
		return nil, errors.New("registry: missing time window store")
	}
	return newRegistry(mode, cfg, store, sink.log)
}

type generatorFactory struct{}

func (generatorFactory) Constructor(mode app.Mode, r *Registry) (*uid.Generator, error) {
	if mode == app.Cluster {
		return r.cfg.MachineID.Constructor(mode, r)
	}
	return (uid.Standalone{Source: r}).Constructor(mode)
}
