package registry

import (
	"context"
	"errors"
	"log/slog"
	"math/rand/v2"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

const maxStale = 15 * time.Second

var errNoProgress = errors.New("registry: discovery stream made no progress")

// ErrUnavailable 表示目录尚未初始化或已超过陈旧期限，不能解释成服务没有节点。
var ErrUnavailable = errors.New("registry: discovery unavailable")

// Target 只包含按值返回的路由信息，不暴露共享切片。
type Target struct {
	InstanceID string // 进程身份。
	MachineID  uint16 // 机器编号。
	Generation uint64 // 机器编号本次分配的代次。
	Endpoint   string // 节点直连地址。
}

// Snapshot 是一次选址使用的不可变目录。下一次选址应重新取得快照。
type Snapshot struct {
	self     uint16                // 当前租约的机器编号，单点为 0。
	byID     map[uint16]*Node      // 两种索引引用同一份不可变节点数据。
	services map[string]*nodeGroup // 服务索引，空名称包含全部节点。
}

type nodeGroup struct {
	nodes []*Node // 按机器编号排序的候选列表。
	names int     // 复制整组节点时需分配的服务名称总数。
}

func (g *nodeGroup) add(n *Node) {
	g.nodes = append(g.nodes, n)
	g.names += len(n.Services)
}

func target(n Node) Target { return Target{n.InstanceID, n.MachineID, n.Generation, n.Endpoint} }

// Count 返回服务的候选数，空名称表示全部节点。
func (s Snapshot) Count(service string) int {
	if group := s.services[service]; group != nil {
		return len(group.nodes)
	}
	return 0
}

// At 按机器编号升序读取候选节点，索引越界时返回 false。
func (s Snapshot) At(service string, index int) (Target, bool) {
	group := s.services[service]
	if group == nil || index < 0 || index >= len(group.nodes) {
		return Target{}, false
	}
	return target(*group.nodes[index]), true
}

// Lookup 查询指定编号当前的实例身份，调用方仍须校验代次。
func (s Snapshot) Lookup(id uint16) (Target, bool) {
	n := s.byID[id]
	if n == nil {
		return Target{}, false
	}
	return target(*n), true
}

// LocalID 返回本进程的机器编号，仅用于判断同一快照中的候选是否在本地。
func (s Snapshot) LocalID() uint16 { return s.self }

// Match 校验服务和完整进程身份。地址以目录为准，不能沿用会话中的旧地址。
func (s Snapshot) Match(service string, want Target) (Target, bool) {
	n := s.byID[want.MachineID]
	if n == nil || n.Generation != want.Generation || n.InstanceID != want.InstanceID ||
		!slices.Contains(n.Services, service) {
		return Target{}, false
	}
	return target(*n), true
}

// Snapshot 只读原子快照。租约失效与目录过旧是两个独立错误。
func (r *Registry) Snapshot() (Snapshot, error) {
	l := r.lease.Load()
	if l == nil {
		return Snapshot{}, ErrClosed
	}
	s := r.directory.view.Load()
	now := time.Now()
	if !now.Before(l.Deadline) {
		return Snapshot{}, ErrLost
	}
	if s == nil || r.remote != nil && now.Sub(s.confirmed) >= maxStale {
		return Snapshot{}, ErrUnavailable
	}
	return s.snapshot, nil
}

// Discover 为普通调用方返回可修改的独立副本。所有服务切片共享本次查询分配的底层数组。
func (r *Registry) Discover(ctx context.Context, service string) (nodes []Node, err error) {
	start := time.Now()
	defer func() { r.recordDiscovery(start, len(nodes), err) }()
	if err = ctx.Err(); err != nil {
		return nil, err
	}
	s, err := r.Snapshot()
	if err != nil {
		return nil, err
	}
	group := s.services[service]
	if group == nil {
		return nil, nil
	}
	nodes = make([]Node, len(group.nodes))
	names := make([]string, group.names)
	for i, node := range group.nodes {
		nodes[i] = *node
		n := copy(names, node.Services)
		nodes[i].Services = names[:n:n]
		names = names[n:]
	}
	return nodes, nil
}

type entry struct {
	node    Node      // 空服务集合表示移除该编号。
	expires time.Time // 本地剔除时间，etcd 由删除事件驱动。
}

type directoryView struct {
	snapshot  Snapshot  // 已发布的共享索引。
	confirmed time.Time // 最近一次确认同步进度的时间。
	stale     bool      // 同步失败，尚在容忍期内。
}

// 超过容忍期后必须先全量同步，避免把断线前积压的单条事件当成最新目录。
func (d *directory) needsReload() bool {
	v := d.view.Load()
	return v != nil && time.Since(v.confirmed) >= maxStale
}

type directory struct {
	view       atomic.Pointer[directoryView] // 查询路径只读此指针。
	mu         sync.Mutex                    // 串行处理同步、过期和本地发布，锁内不做网络请求。
	records    map[uint16]entry              // 写端维护的目录和过期信息。
	expiry     *time.Timer                   // 有带期限的节点时才调度过期检查。
	nextExpiry time.Time                     // 最迟需要检查的时间，续租后允许提前唤醒一次。
	self       uint16                        // 本机发布以本地已确认的结果为准，屏蔽迟到的事件。
	stats      *counters                     // 同步统计与 Registry 共用。
	log        *slog.Logger                  // 记录同步恢复。
	ready      chan error                    // 首次全量读取结果，仅在同步协程中发送一次。
}

func (d *directory) publish(confirmed time.Time, stale bool) {
	// 按批分配节点，只排序指针。一个节点发布多个服务也只存一份。
	nodes := make([]Node, len(d.records))
	all := &nodeGroup{nodes: make([]*Node, 0, len(nodes))}
	byID := make(map[uint16]*Node, len(nodes))
	for _, e := range d.records {
		n := &nodes[len(all.nodes)]
		*n = e.node
		byID[n.MachineID] = n
		all.add(n)
	}
	slices.SortFunc(all.nodes, func(a, b *Node) int { return int(a.MachineID) - int(b.MachineID) })
	s := Snapshot{self: d.self, byID: byID, services: map[string]*nodeGroup{"": all}}
	for _, n := range all.nodes {
		for _, name := range n.Services {
			if name == "" {
				continue
			}
			group := s.services[name]
			if group == nil {
				group = &nodeGroup{}
				s.services[name] = group
			} else if group.nodes[len(group.nodes)-1] == n {
				continue
			}
			group.add(n)
		}
	}
	d.view.Store(&directoryView{snapshot: s, confirmed: confirmed, stale: stale})
	d.stats.rebuilds.Add(1)
}

func sameNode(a, b Node) bool { return target(a) == target(b) && slices.Equal(a.Services, b.Services) }

// apply 一次提交完整批次。只更新续租时间时沿用旧索引。
func (d *directory) apply(batch []entry, full bool) {
	d.mu.Lock()
	now := time.Now()
	prev := d.view.Load()
	changed := prev == nil
	next := d.records
	deadline := d.nextExpiry
	if full {
		deadline = time.Time{}
		next = make(map[uint16]entry, len(batch)+1)
		if own, ok := d.records[d.self]; ok {
			next[d.self] = own
		}
		d.stats.loads.Add(1)
	}
	for _, e := range batch {
		id := e.node.MachineID
		if id == d.self {
			continue
		}
		old, ok := d.records[id]
		if len(e.node.Services) == 0 || !e.expires.IsZero() && !now.Before(e.expires) {
			delete(next, id)
			changed = changed || ok
			continue
		}
		changed = changed || !ok || !sameNode(old.node, e.node)
		next[id] = e
		if !e.expires.IsZero() && (deadline.IsZero() || e.expires.Before(deadline)) {
			deadline = e.expires
		}
	}
	changed = changed || len(next) != len(d.records)
	d.records = next
	d.scheduleExpiry(deadline)
	if changed {
		d.publish(now, false)
	} else {
		d.view.Store(&directoryView{snapshot: prev.snapshot, confirmed: now})
	}
	if d.ready != nil {
		d.ready <- nil
		d.ready = nil
	}
	d.mu.Unlock()
	if prev != nil && prev.stale {
		d.log.Info("服务目录读取恢复")
	}
}

// 本机发布成功后立即可见，无需等待后端回送；不延长远端同步的有效期。
func (d *directory) local(n Node) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if len(n.Services) == 0 {
		delete(d.records, d.self)
	} else {
		d.records[d.self] = entry{node: n}
	}
	prev := d.view.Load()
	d.publish(prev.confirmed, prev.stale)
}

// 调用方持锁。续租只推迟到期时间，增量事件无需为此遍历整个目录。
func (d *directory) scheduleExpiry(deadline time.Time) {
	if deadline.Equal(d.nextExpiry) {
		return
	}
	d.nextExpiry = deadline
	if deadline.IsZero() {
		d.expiry.Stop()
	} else if d.expiry == nil {
		d.expiry = time.AfterFunc(time.Until(deadline), func() { d.expire(time.Now()) })
	} else {
		d.expiry.Reset(time.Until(deadline))
	}
}

func (d *directory) expire(now time.Time) {
	d.mu.Lock()
	defer d.mu.Unlock()
	// 定时器重置或停服前，旧回调可能已经开始等待锁。
	if d.nextExpiry.IsZero() {
		return
	}
	if now.Before(d.nextExpiry) {
		d.expiry.Reset(time.Until(d.nextExpiry))
		return
	}
	var deadline time.Time
	changed := false
	for id, e := range d.records {
		if e.expires.IsZero() {
			continue
		}
		if !now.Before(e.expires) {
			delete(d.records, id)
			changed = true
		} else if deadline.IsZero() || e.expires.Before(deadline) {
			deadline = e.expires
		}
	}
	d.scheduleExpiry(deadline)
	if changed {
		prev := d.view.Load()
		d.publish(prev.confirmed, prev.stale)
	}
}

func (d *directory) close() {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.scheduleExpiry(time.Time{})
	d.records = nil
	d.view.Store(nil)
}

// fail 不替换已有路由，时间上限始终以最后确认进度为准。
func (d *directory) fail(err error) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.stats.syncErrors.Add(1)
	if d.ready != nil {
		d.ready <- err
		d.ready = nil
		return true
	}
	prev := d.view.Load()
	if prev != nil && !prev.stale {
		v := *prev
		v.stale = true
		d.view.Store(&v)
	}
	return false
}

func jitter(base time.Duration) time.Duration { return base*9/10 + rand.N(base/5+1) }

func (r *Registry) startDirectory(ctx, run context.Context) error {
	d := &r.directory
	d.self, d.stats = r.self.MachineID, &r.stats
	d.log = r.log
	if r.remote == nil {
		d.apply(nil, true)
		return nil
	}
	ready := make(chan error, 1)
	d.ready = ready
	r.wg.Add(1)
	go r.synchronize(run)
	select {
	case err := <-ready:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (r *Registry) synchronize(ctx context.Context) {
	defer r.wg.Done()
	d := &r.directory
	delay := 200 * time.Millisecond
	for ctx.Err() == nil {
		start := time.Now()
		err := r.remote.follow(ctx, d)
		if ctx.Err() != nil {
			return
		}
		if err == nil {
			err = errors.New("registry: discovery stream closed")
		}
		prev := d.view.Load()
		if d.fail(err) {
			return
		}
		if prev != nil && !prev.stale {
			r.log.Warn("服务目录读取失败", "reason", failureKind(err))
		}
		if time.Since(start) > 5*time.Second {
			delay = 200 * time.Millisecond
		}
		timer := time.NewTimer(min(jitter(delay), 5*time.Second))
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
		delay = min(delay*2, 5*time.Second)
	}
}
