package uid

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/mimis-s/mote/framework/app"
)

// Lease 是注册中心发布的本地授权快照。时间窗口使用相对 EpochMillis 的刻度。
type Lease struct {
	MachineID  uint16    // 已分配的机器编号。
	Generation uint64    // 本次分配的代次，续租时保持不变。
	Deadline   time.Time // 本地安全截止时间，应保留单调时钟信息。
	StartTick  int64     // 授权窗口起点，包含该刻度。
	EndTick    int64     // 授权窗口终点，不包含该刻度。两端均为零表示未启用窗口保护。
}

// LeaseSource 由注册中心实现。每次调用只读取本地快照，禁止访问网络或递归发号。
// 失去所有权后应立即撤销本代授权，不能通过迟到的续租响应复活。
type LeaseSource interface {
	UIDLease() Lease
}

// Standalone 仅用于独占机器编号 0 的单点进程。
type Standalone struct {
	Source LeaseSource // 可选的本地注册中心，提供编号 0 的时间窗口。
}

func (f Standalone) Constructor(mode app.Mode) (*Generator, error) {
	if mode != app.Standalone {
		return nil, errors.New("uid: machine 0 requires standalone mode")
	}
	return &Generator{local: true, source: f.Source}, nil
}

// Cluster 校验注册中心分配的机器编号是否在本集群的闭区间内。
type Cluster struct {
	Min uint16 // 可分配的最小机器编号，至少为 1。
	Max uint16 // 可分配的最大机器编号，至多为 MaxMachineID。
}

// Validate 供注册中心与发号器共用范围校验。编号 0 始终保留给单点。
func (c Cluster) Validate() error {
	if c.Min == 0 || c.Min > c.Max || c.Max > MaxMachineID {
		return fmt.Errorf("uid: invalid machine range [%d, %d]", c.Min, c.Max)
	}
	return nil
}

func (c Cluster) Constructor(mode app.Mode, source LeaseSource) (*Generator, error) {
	if mode != app.Cluster || source == nil {
		return nil, errors.New("uid: cluster mode and lease source required")
	}
	if err := c.Validate(); err != nil {
		return nil, err
	}
	return &Generator{cluster: c, source: source}, nil
}

// Generator 由节点单例持有。应用启动时发布，依赖它的服务全部停止后撤下。
type Generator struct {
	local   bool        // 单点模式没有集群租约。
	cluster Cluster     // 构建节点时确定的编号范围。
	source  LeaseSource // 注册中心的进程内只读视图。
}

// 同一进程内再次构建 Application 时，仍须延续同一机器的序列。
// 发号、换代和停服共用一个临界区，等待下一刻度时释放锁。
type issuer struct {
	mu      sync.Mutex           // 串行化发号及当前节点的启停。
	active  *Generator           // 当前占有进程发号入口的节点。
	anchor  time.Time            // 启动时同时保存系统时间与单调时间。
	initial Lease                // 首次获批的身份和时间窗口保护模式。
	revoked bool                 // 租约失效后保持关闭，等待应用停服。
	last    [MaxMachineID + 1]ID // 每个机器编号在本进程内最后发出的 ID。
}

var process issuer

func (g *Generator) Init(context.Context) error { return nil }

func (g *Generator) Start(context.Context) error {
	return process.start(g, time.Now)
}

func (s *issuer) start(g *Generator, clock func() time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.active != nil {
		return errors.New("uid: another generator is already running")
	}
	var lease Lease
	if !g.local || g.source != nil {
		if g.source == nil {
			return ErrLease
		}
		lease = g.source.UIDLease()
		if lease.MachineID < g.cluster.Min || lease.MachineID > g.cluster.Max || lease.Generation == 0 {
			return ErrLease
		}
	}
	s.anchor, s.initial, s.revoked = clock(), lease, false
	if _, err := s.checkedTick(g, lease, s.anchor); err != nil {
		return err
	}
	s.active = g
	return nil
}

func (g *Generator) Stop(context.Context) error {
	process.mu.Lock()
	defer process.mu.Unlock()
	// 启动冲突时，另一个应用的回滚不能撤销当前节点的授权。
	if process.active == g {
		process.active = nil
	}
	return nil
}

// Next 与 New 共享同一条序列，注入的旧实例不能借用新节点的权限。
func (g *Generator) Next() (ID, error) {
	if g == nil {
		return 0, ErrNotReady
	}
	return process.next(g)
}

func (s *issuer) next(owner *Generator) (ID, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if owner == nil {
		owner = s.active
	}
	for owner != nil && owner == s.active {
		var lease Lease
		if owner.source != nil {
			lease = owner.source.UIDLease()
		}
		now := time.Now()
		id, err := s.issue(owner, lease, now)
		if err != nil || id != 0 {
			return id, err
		}
		// 只等到下一个刻度边界。等待期间停服不受阻，醒来后重新校验授权。
		elapsed := s.anchor.Add(now.Sub(s.anchor)).UnixNano() % int64(Tick)
		s.mu.Unlock()
		time.Sleep(Tick - time.Duration(elapsed))
		s.mu.Lock()
	}
	return 0, ErrNotReady
}

// 以启动时间加单调时长推进时间。系统校时和游戏内调时均不能回退已用刻度。
func (s *issuer) checkedTick(g *Generator, lease Lease, now time.Time) (int64, error) {
	if (!g.local || g.source != nil) && (s.revoked || lease.MachineID != s.initial.MachineID ||
		lease.Generation != s.initial.Generation || !now.Before(lease.Deadline)) {
		s.revoked = true
		return 0, ErrLease
	}
	ms := s.anchor.Add(now.Sub(s.anchor)).UnixMilli() - EpochMillis
	if ms < 0 || ms >= TickLimit*Tick.Milliseconds() {
		return 0, ErrTime
	}
	tick := max(ms/Tick.Milliseconds(), int64(s.last[lease.MachineID])>>timeShift)
	// 启用了时间窗口的节点不能在存储异常时退回无保护模式。
	if s.initial.EndTick != 0 || lease.StartTick != 0 || lease.EndTick != 0 {
		if lease.StartTick < 0 || lease.EndTick > TickLimit || tick < lease.StartTick || tick >= lease.EndTick {
			return 0, ErrWindow
		}
	}
	return tick, nil
}

// 调用方持锁。返回 (0, nil) 仅表示需要等待下一刻度，绝不让序列进位到机器编号。
func (s *issuer) issue(g *Generator, lease Lease, now time.Time) (ID, error) {
	tick, err := s.checkedTick(g, lease, now)
	if err != nil {
		return 0, err
	}
	// 每次接管都跳过交接刻度。即使本进程留有历史序列，期间也可能有其他进程持有该编号。
	if s.anchor.UnixMilli() >= EpochMillis+tick*Tick.Milliseconds() {
		return 0, nil
	}
	last := s.last[lease.MachineID]
	id := ID(tick<<timeShift | int64(lease.MachineID)<<sequenceBits)
	if id <= last {
		if last.Sequence() == maxSequence {
			return 0, nil
		}
		id = last + 1
	}
	s.last[lease.MachineID] = id
	return id, nil
}
