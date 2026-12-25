package registry

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/mimis-s/mote/framework/app"
	"github.com/mimis-s/mote/framework/logger"
	"github.com/mimis-s/mote/framework/uid"
)

var (
	ErrLost      = errors.New("registry: node lease lost")
	ErrExhausted = errors.New("registry: no available machine ID")
	ErrClosed    = errors.New("registry: not running")
)

// Node 用于直连寻址。机器编号可以复用，缓存地址时必须同时记录实例和代次。
type Node struct {
	InstanceID string   `json:"instance_id"` // 每次启动随机生成的进程身份。
	MachineID  uint16   `json:"machine_id"`  // 当前租用的发号机器编号。
	Generation uint64   `json:"generation"`  // 本次分配的代次，续租不会变化。
	Endpoint   string   `json:"endpoint"`    // 节点直连地址，单点可为空。
	Services   []string `json:"services"`    // 经应用确认可接受请求的服务。
}

// Registry 由节点单例持有。业务发号只读原子快照，无需远端请求。
type Registry struct {
	log       *slog.Logger              // 仅在启动发布前绑定节点身份，生命周期由调用方管理。
	directory directory                 // 单进程共享的服务目录。
	stats     counters                  // 本实例内的监控数据。
	cfg       Config                    // 构造时校验的配置快照。
	mode      app.Mode                  // 节点启动模式。
	store     TimeWindowStore           // 可选的持久化时间窗口保护。
	remote    backend                   // 仅集群创建，启动后保持不变。
	self      Node                      // 启动时取得的不可变身份。
	anchor    time.Time                 // 申请编号前的本地时间，续租和窗口推进使用单调时钟。
	lease     atomic.Pointer[uid.Lease] // 当前可用的发号授权。
	published atomic.Pointer[Node]      // 本节点最近一次成功发布的服务。
	lost      chan error                // 永久失去身份时通知应用停服。
	mu        sync.Mutex                // 串行化启动、目录变更和释放。
	started   bool                      // 防止同一实例重复启动或换代。
	stopped   bool                      // 停止后不可重启或重复释放连接。
	cancel    context.CancelFunc        // 取消后台续租和服务发现。
	wg        sync.WaitGroup            // 关闭客户端前等待后台任务退出。
}

var _ app.Directory = (*Registry)(nil)
var _ uid.LeaseSource = (*Registry)(nil)

func newRegistry(mode app.Mode, cfg Config, store TimeWindowStore, log *slog.Logger) (*Registry, error) {
	cfg.defaults()
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if mode != app.Cluster && mode != app.Standalone {
		return nil, fmt.Errorf("registry: unsupported mode %q", mode)
	}
	if mode == app.Cluster {
		if err := cfg.validateCluster(); err != nil {
			return nil, err
		}
	}
	cfg.Redis.Addrs = slices.Clone(cfg.Redis.Addrs)
	cfg.Etcd.Endpoints = slices.Clone(cfg.Etcd.Endpoints)
	if log == nil {
		log = logger.Bootstrap().With("mode", string(mode))
	}
	name := cfg.Backend
	if mode == app.Standalone {
		name = "local"
	}
	log = log.With("service", "registry", "namespace", cfg.Namespace, "backend", name)
	return &Registry{cfg: cfg, mode: mode, store: store, lost: make(chan error, 1), log: log}, nil
}

func (r *Registry) Init(context.Context) error { return nil }

// Start 申请身份并等待初始目录。Application 在所有组件启动后才会发布当前服务。
func (r *Registry) Start(ctx context.Context) (err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.started || r.stopped {
		return errors.New("registry: already started")
	}
	r.started = true
	defer func() {
		if err != nil {
			r.stopBackground()
			r.stats.mu.Lock()
			r.stats.totals.StartErrors++
			r.stats.mu.Unlock()
			r.log.Error("注册中心启动失败", "reason", failureKind(err))
			return
		}
		r.log.Info("注册中心已取得节点身份", "endpoint", r.self.Endpoint, "window_protected", r.store != nil)
	}()
	var token [16]byte
	if _, err := rand.Read(token[:]); err != nil {
		return err
	}
	r.self = Node{InstanceID: hex.EncodeToString(token[:]), Generation: 1, Endpoint: r.cfg.Endpoint}
	r.anchor = time.Now()
	if r.mode == app.Cluster {
		remote, e := connect(r.cfg)
		if e != nil {
			return e
		}
		r.remote = remote
		r.self.Generation = 0
		if r.anchor, err = r.remote.acquire(ctx, r.cfg, &r.self); err != nil {
			return err
		}
	}
	r.log = r.log.With("machine_id", r.self.MachineID, "generation", r.self.Generation)
	l := uid.Lease{MachineID: r.self.MachineID, Generation: r.self.Generation}
	run := context.Background()
	maintain := r.remote != nil || r.store != nil
	if maintain {
		l.Deadline = r.anchor.Add(r.cfg.LeaseTTL - r.cfg.SafetyMargin)
		if err := r.reserve(ctx, &l, r.anchor); err != nil {
			return err
		}
		// 启动上下文在 Ready 前取消，后台任务需要独立的运行期上下文。
		run, r.cancel = context.WithCancel(run)
	} else {
		// 单点独占编号 0，无续租任务，授权持续至 UID 可表示的时间上界。
		l.Deadline = time.UnixMilli(uid.EpochMillis + uid.TickLimit*uid.Tick.Milliseconds())
	}
	if err := r.startDirectory(ctx, run); err != nil {
		return err
	}
	if !time.Now().Before(l.Deadline) {
		return ErrLost
	}
	r.lease.Store(&l)
	if maintain {
		r.wg.Add(1)
		go r.maintain(run)
	}
	return nil
}

func (r *Registry) stopBackground() {
	if r.cancel != nil {
		r.cancel()
		r.wg.Wait()
		r.cancel = nil
	}
	r.directory.close()
}

// UIDLease 实现 uid.LeaseSource，授权撤销后返回空快照。
func (r *Registry) UIDLease() uid.Lease {
	if l := r.lease.Load(); l != nil {
		return *l
	}
	return uid.Lease{}
}

// Lost 由 Application 订阅。旧实例失权后必须重新启动才能申请新身份。
func (r *Registry) Lost() <-chan error { return r.lost }

func (r *Registry) revoke(reason error) {
	if r.lease.Swap(nil) != nil {
		r.stats.mu.Lock()
		r.stats.totals.LeaseLosses++
		r.stats.mu.Unlock()
		r.lost <- errors.Join(ErrLost, reason)
		r.log.Error("节点授权已撤销，已通知应用停服", "reason", failureKind(reason))
	}
}

// Self 返回当前身份与已发布服务的独立副本。
func (r *Registry) Self() (Node, error) {
	l := r.lease.Load()
	if l == nil {
		return Node{}, ErrClosed
	}
	if !time.Now().Before(l.Deadline) {
		return Node{}, ErrLost
	}
	n := r.self
	if p := r.published.Load(); p != nil {
		n = *p
		n.Services = slices.Clone(n.Services)
	}
	return n, nil
}

// PublishServices 替换整个服务集合。撤下节点时仍保留发号权，供在途请求排空。
func (r *Registry) PublishServices(ctx context.Context, services []string) (err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	n, err := r.Self()
	if err != nil && len(services) == 0 && r.lease.Load() == nil {
		return nil
	}
	defer func() {
		r.stats.mu.Lock()
		if err != nil {
			r.stats.totals.PublishErrors++
		} else {
			r.stats.totals.Publishes++
		}
		r.stats.mu.Unlock()
		if err != nil {
			r.log.Error("服务目录更新失败", "reason", failureKind(err), "service_count", len(services))
		} else if len(services) == 0 {
			r.log.Info("节点服务已撤下")
		} else {
			r.log.Info("节点服务已发布", "services", services)
		}
	}()
	if err != nil {
		return err
	}
	n.Services = slices.Clone(services)
	if r.remote != nil {
		err = r.remote.publish(ctx, n)
		if err != nil {
			// 发布结果未知时不再续租，避免目录一直保留已停服务。
			r.revoke(err)
			return err
		}
		if _, err = r.Self(); err != nil {
			return err
		}
	}
	r.published.Store(&n)
	r.directory.local(n)
	return nil
}

// Stop 先撤销本地权限，再停止续租，最后仅释放本实例仍持有的编号。
func (r *Registry) Stop(ctx context.Context) (err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.stopped {
		return nil
	}
	r.stopped = true
	r.stats.closed.Store(true)
	defer func() {
		if err != nil {
			r.stats.mu.Lock()
			r.stats.totals.StopErrors++
			r.stats.mu.Unlock()
			r.log.Error("注册中心关闭失败", "reason", failureKind(err))
		} else if r.started {
			r.log.Info("注册中心已停止")
		}
	}()
	r.lease.Store(nil)
	r.stopBackground()
	r.published.Store(nil)
	if r.remote == nil || !r.started {
		return nil
	}
	err = r.remote.release(ctx, r.self)
	if errors.Is(err, ErrLost) {
		err = nil
	}
	return errors.Join(err, r.remote.close())
}
