package actor

import (
	"context"
	"errors"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"
)

// table 按执行组类型管理实例，注册时选择分片表或固定实例池。
type table struct {
	globals    []EventRoute                     // 供本机 MQ 订阅的公共服务事件。
	handlers   map[remoteKey]decoder            // 按成员与名称定位网络事件处理器。
	events     eventTable                       // 按成员声明顺序装配的本地事件订阅表。
	Definition                                  // 不可变注册信息。
	service    *serviceRuntime                  // 所属服务。
	factories  []creator                        // 启动时按成员顺序装配的强类型工厂。
	shards     []shard                          // Keyed 专用分片，首次插入时分配各自的索引。
	slots      []atomic.Pointer[ExecutionGroup] // Spread 专用槽位，故障恢复时替换指针。
}

// Keyed 每个业务编号只有一个激活占位，关闭完成后才能重新创建。
const shardCount = 64

type shard struct {
	sync.RWMutex                  // 仅保护索引与生命周期状态，绝不持锁运行工厂或业务。
	entries      map[int64]*entry // 同一类型下每个业务编号仅有一个占位。
}

type entry struct {
	group    *ExecutionGroup // 激活成功后才对查询方可见。
	ready    chan struct{}   // 激活中按需等待，发布后清空。
	err      error           // 失败结果由同批等待者共享。
	removing bool            // 关闭钩子执行期间继续保留占位。
}

func (t *table) shard(id int64) *shard {
	// 混合时间位和序列位，避免同一机器低频发号时总是命中同一分片。
	return &t.shards[uint64(id)*0x9e3779b97f4a7c15>>58]
}

func (t *table) get(ctx context.Context, id int64, create, wait bool) (*ExecutionGroup, error) {
	sh := t.shard(id)
	sh.RLock()
	e := sh.entries[id]
	if e != nil && e.group != nil && !e.removing && !create {
		g := e.group
		sh.RUnlock()
		return g, nil
	}
	sh.RUnlock()
	sh.Lock()
	e = sh.entries[id]
	if e == nil {
		if t.Explicit && !create {
			sh.Unlock()
			return nil, ErrNotFound
		}
		permit := t.service.limiter.acquire(false)
		if permit == nil {
			sh.Unlock()
			return nil, ErrBusy
		}
		e = &entry{}
		if sh.entries == nil {
			sh.entries = make(map[int64]*entry)
		}
		sh.entries[id] = e
		sh.Unlock()
		g, err := t.build(ctx, id)
		permit.Add(-1)
		sh.Lock()
		e.group, e.err = g, err
		if err != nil {
			delete(sh.entries, id)
		}
		if e.ready != nil {
			close(e.ready)
			e.ready = nil
		}
		sh.Unlock()
		return g, err
	}
	if create {
		sh.Unlock()
		return nil, ErrExists
	}
	if e.removing {
		sh.Unlock()
		return nil, ErrClosed
	}
	if e.group != nil {
		sh.Unlock()
		return e.group, nil
	}
	l := t.service.limiter
	if !wait || !l.enqueue(false) {
		sh.Unlock()
		return nil, ErrBusy
	}
	// 只有出现并发等待时，才为本次激活分配通知通道。
	if e.ready == nil {
		e.ready = make(chan struct{})
	}
	ready := e.ready
	sh.Unlock()
	defer l.pending.Add(-1)
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-ready:
		return e.group, e.err
	}
}

// remove 只能在执行组已排空后调用。并发回收、主动销毁和异常隔离只有一个清理者。
func (t *table) remove(g *ExecutionGroup) error {
	id := g.key.ID
	sh := t.shard(id)
	sh.Lock()
	e := sh.entries[id]
	if e == nil || e.group != g || e.removing {
		sh.Unlock()
		return ErrClosed
	}
	e.removing = true
	sh.Unlock()
	err := t.release(g)
	sh.Lock()
	if sh.entries[id] == e {
		delete(sh.entries, id)
	}
	sh.Unlock()
	return err
}

func (t *table) sweep(index int) error {
	sh := &t.shards[index]
	ttl := int64((t.IdleTimeout-1)/time.Second) + 1
	cutoff := t.service.runtime.seconds.Load() - ttl
	var idle []*ExecutionGroup
	sh.RLock()
	for _, e := range sh.entries {
		if g := e.group; g != nil && !e.removing && g.tryDrainIdle(cutoff) {
			idle = append(idle, g)
		}
	}
	sh.RUnlock()
	var err error
	for _, g := range idle {
		if e := t.remove(g); e != ErrClosed {
			err = errors.Join(err, e)
		}
	}
	return err
}

// Spread 预建公共实例，按槽位独立隔离与恢复。
// refill 由启动流程或节点唯一的维护协程调用，隔离的槽在旧实例完成释放后才置空。
func (t *table) refill(ctx context.Context) error {
	for i := range t.slots {
		if t.slots[i].Load() != nil {
			continue
		}
		permit := t.service.limiter.acquire(false)
		if permit == nil {
			return ErrBusy
		}
		var g *ExecutionGroup
		var err error
		if t.service.started {
			// 只在后台遇到空槽时创建超时器。预热沿用应用的启动预算。
			build, cancel := context.WithTimeout(ctx, 30*time.Second)
			stop := context.AfterFunc(t.service.maintenance, cancel)
			g, err = t.build(build, int64(i+1))
			stop()
			cancel()
		} else {
			g, err = t.build(ctx, int64(i+1))
		}
		permit.Add(-1)
		if err != nil {
			return err
		}
		t.slots[i].Store(g)
	}
	return nil
}

func ancestor(e *execution, g *ExecutionGroup) bool {
	for ; e != nil; e = e.previous {
		if e.group == g {
			return true
		}
	}
	return false
}

// pick 抽两个不同的槽。遇到隔离槽、祖先组或不允许等待的忙组时有限补选。
func (t *table) pick(previous *execution, immediate bool) (first, second *ExecutionGroup) {
	n := len(t.slots)
	start, swap := 0, 0
	if n > 1 {
		start, swap = rand.IntN(n), 1+rand.IntN(n-1)
	}
	var best int64
	for i := 0; i < min(n, 8); i++ {
		offset := i
		if i == 1 {
			offset = swap
		} else if i == swap && i != 0 {
			offset = 1
		}
		index := start + offset
		if index >= n {
			index -= n
		}
		g := t.slots[index].Load()
		if g == nil || ancestor(previous, g) {
			continue
		}
		load := g.load.Load()
		if load < 0 || immediate && load != 0 {
			continue
		}
		if first == nil {
			first, best = g, load
			continue
		}
		if load < best {
			return g, first
		}
		return first, g
	}
	return first, nil
}

func (t *table) spreadCall(m message, immediate bool) error {
	first, second := t.pick(m.previous, immediate)
	if first == nil {
		return ErrBusy
	}
	accepted, err := first.submit(m, false, immediate)
	if !accepted && second != nil && (err == ErrMailboxFull || err == ErrClosed || immediate && err == ErrBusy) {
		first = second
		accepted, err = first.submit(m, false, immediate)
	}
	if accepted && errors.Is(err, ErrPanic) && first.load.CompareAndSwap(-1, -2) {
		closeErr := t.release(first)
		t.slots[first.key.ID-1].CompareAndSwap(first, nil)
		if closeErr != nil {
			return errors.Join(err, closeErr)
		}
	}
	return err
}
