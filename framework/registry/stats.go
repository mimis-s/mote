package registry

import (
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/mimis-s/mote/framework/app"
)

// Stats 是当前进程内单个 Registry 实例的快照，累计值在失权和停服后仍可读取。
type Stats struct {
	MachineID         uint16        // 当前机器编号，单点或未持有租约时为 0。
	Generation        uint64        // 当前租约代次，没有租约时为 0。
	LeaseValid        bool          // 本地租约尚未撤销或到期，不代表远端实时状态。
	LeaseRemaining    time.Duration // 到本地安全截止时间的剩余时长，无续租的单点为 0。
	PublishedServices int           // 本地租约有效时已成功发布的服务数量。

	StartErrors            uint64        // 启动申请身份或预留初始窗口失败次数。
	Renewals               uint64        // 成功更新本地租约的次数，不含启动。
	RenewErrors            uint64        // 续租失败次数，含重试和扩展时间窗口失败。
	ConsecutiveRenewErrors uint64        // 连续失败次数，成功续租后归零。
	LastRenewAt            time.Time     // 最近一次成功续租的时间，尚未成功时为零值。
	LastRenewDuration      time.Duration // 最近一次续租尝试耗时，含时间窗口扩展。
	LeaseLosses            uint64        // 运行中永久撤销本地授权的次数，不含正常停服。
	WindowReservations     uint64        // 持久化时间窗口成功预留次数，含启动。
	WindowErrors           uint64        // 持久化时间窗口预留失败次数。
	Publishes              uint64        // 完成服务发布、更新或撤下的次数。
	PublishErrors          uint64        // 发布或撤下失败次数。
	StopErrors             uint64        // 停服释放编号或关闭连接失败次数。

	Discoveries      uint64        // 已完成的查询总数，含失败。
	DiscoverErrors   uint64        // 查询失败次数，含调用方取消。
	EmptyDiscoveries uint64        // 查询成功但没有匹配节点的次数。
	DiscoverDuration time.Duration // 已完成查询的累计耗时。
	DiscoveryState   string        // 目录状态，初始化、正常、陈旧、不可用或关闭。
	CachedNodes      int           // 上次完整快照中的节点数。
	LastSyncAt       time.Time     // 最近一次全量读取、事件或同步进度确认时间。
	FullSyncs        uint64        // 全量同步成功次数。
	SyncErrors       uint64        // 同步或监听失败次数。
	SnapshotUpdates  uint64        // 重建索引次数，不含单纯续租。
}

type counters struct {
	mu         sync.Mutex    // 只保护低频状态更新，锁内不做 I/O。
	totals     Stats         // 启停、续租、窗口与服务发布的累计值。
	queries    atomic.Uint64 // 已完成的发现请求。
	failures   atomic.Uint64 // 失败请求。
	empty      atomic.Uint64 // 成功的空结果。
	elapsed    atomic.Int64  // 累计查询耗时，单位为纳秒。
	loads      atomic.Uint64 // 成功全量同步次数。
	syncErrors atomic.Uint64 // 同步失败次数。
	rebuilds   atomic.Uint64 // 索引重建次数。
	closed     atomic.Bool   // 节点已停止。
}

// Stats 只读本地数据，不等待续租、发布等网络请求。
func (r *Registry) Stats() Stats {
	c := &r.stats
	c.mu.Lock()
	s := c.totals
	c.mu.Unlock()
	s.Discoveries = c.queries.Load()
	s.DiscoverErrors = c.failures.Load()
	s.EmptyDiscoveries = c.empty.Load()
	s.DiscoverDuration = time.Duration(c.elapsed.Load())
	s.FullSyncs, s.SyncErrors, s.SnapshotUpdates = c.loads.Load(), c.syncErrors.Load(), c.rebuilds.Load()
	s.DiscoveryState = "initializing"
	if v := r.directory.view.Load(); v != nil {
		s.LastSyncAt = v.confirmed
		s.CachedNodes = len(v.snapshot.byID)
		s.DiscoveryState = "healthy"
		if v.stale {
			s.DiscoveryState = "stale"
		}
		if r.mode == app.Cluster && time.Since(v.confirmed) >= maxStale {
			s.DiscoveryState = "unavailable"
		}
	}
	if c.closed.Load() {
		s.DiscoveryState = "closed"
	}
	if l := r.lease.Load(); l != nil {
		s.MachineID, s.Generation = l.MachineID, l.Generation
		left := time.Until(l.Deadline)
		s.LeaseValid = left > 0
		if r.mode == app.Cluster || r.store != nil {
			s.LeaseRemaining = max(0, left)
		}
		if p := r.published.Load(); s.LeaseValid && p != nil {
			s.PublishedServices = len(p.Services)
		}
	}
	return s
}

// 只记录已知故障类别，避免将连接凭据、脚本和存储返回的敏感文本带入日志。
// 完整错误仍通过原有返回值和 Lost 通知调用方。
func failureKind(err error) string {
	var network net.Error
	switch {
	case errors.Is(err, errReserve):
		return "window_reservation"
	case errors.Is(err, ErrExhausted):
		return "machine_id_exhausted"
	case errors.Is(err, ErrLost):
		return "lease_lost"
	case errors.Is(err, ErrClosed):
		return "closed"
	case errors.Is(err, context.Canceled):
		return "canceled"
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case errors.As(err, &network):
		return "network"
	default:
		return "backend"
	}
}

func (r *Registry) recordRenew(start time.Time, err error) {
	c := &r.stats
	now := time.Now()
	c.mu.Lock()
	c.totals.LastRenewDuration = now.Sub(start)
	previous := c.totals.ConsecutiveRenewErrors
	if err == nil {
		c.totals.Renewals++
		c.totals.LastRenewAt = now
		c.totals.ConsecutiveRenewErrors = 0
	} else {
		c.totals.RenewErrors++
		c.totals.ConsecutiveRenewErrors++
	}
	c.mu.Unlock()
	if err == nil && previous != 0 {
		r.log.Info("注册中心续租恢复", "failures", previous)
	} else if err != nil && previous == 0 && !errors.Is(err, ErrLost) {
		r.log.Warn("注册中心续租失败", "reason", failureKind(err), "remaining", r.Stats().LeaseRemaining)
	}
}

func (r *Registry) recordDiscovery(start time.Time, count int, err error) {
	c := &r.stats
	c.elapsed.Add(int64(time.Since(start)))
	c.queries.Add(1)
	if err != nil {
		c.failures.Add(1)
	} else if count == 0 {
		c.empty.Add(1)
	}
}
