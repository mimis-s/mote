package rpc

import (
	"bytes"
	"errors"
	"sync"
	"time"

	"github.com/mimis-s/mote/framework/transport/rpc/wire"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

var (
	ErrGap           = errors.New("rpc: need snapshot")
	ErrInvalidUpdate = errors.New("rpc: invalid update")
)

// PushConfig 按目标网关配置。零值使用默认限制。
type PushConfig struct {
	QueueSize  int                 `yaml:"queue_size"`  // 包括在途条目的容量。
	QueueBytes int                 `yaml:"queue_bytes"` // 包括在途条目的编码大小上限。
	MaxPending int                 `yaml:"max_pending"` // 最多未确认批次数。
	AckTimeout time.Duration       `yaml:"ack_timeout"` // 有在途批次时的确认进度超时。
	OnGap      func(*wire.Binding) `yaml:"-"`           // 标记需要补快照的绑定。必须并发安全且不可阻塞。
	Observe    func(BatchSample)   `yaml:"-"`           // 每批确认后在锁外调用。
}

func (cfg *PushConfig) defaults() error {
	if cfg.QueueSize < 0 || cfg.QueueBytes < 0 || cfg.MaxPending < 0 || cfg.AckTimeout < 0 {
		return errors.New("rpc: invalid push limits")
	}
	if cfg.QueueSize == 0 {
		cfg.QueueSize = 1024
	}
	if cfg.QueueBytes == 0 {
		cfg.QueueBytes = 8 << 20
	}
	if cfg.MaxPending == 0 {
		cfg.MaxPending = 8
	}
	if cfg.AckTimeout == 0 {
		cfg.AckTimeout = 3 * time.Second
	}
	return nil
}

// BatchSample 对应一批真实确认的数据。
type BatchSample struct {
	Count  int           // 批内条目数。
	Bytes  int           // 编码后大小。
	Reason string        // 刷新原因。
	Wait   time.Duration // 首条排队时间。
	Ack    time.Duration // 从提交到确认的耗时。
}

// PushStats 是一条流的累计数据。
type PushStats struct {
	Items    int    // 待发和在途条目总数。
	Bytes    int    // 待发和在途条目编码大小。
	Pending  int    // 等待确认的批次数。
	Batches  uint64 // 已提交批次数。
	Acked    uint64 // 连续确认到的批次。
	Expired  uint64 // 已经失效的条目数。
	Rejected uint64 // 拒绝入队次数。
	Gaps     uint64 // 需要重新同步的次数。
}

type bindingKey struct {
	session    int64  // 会话编号。
	epoch      uint64 // 会话代次。
	instance   int64  // 地图实例。
	generation uint64 // 地图代次。
}

func keyOf(b *wire.Binding) bindingKey {
	return bindingKey{b.SessionId, b.SessionEpoch, b.InstanceId, b.MapEpoch}
}

type entry struct {
	update   *wire.Update // 发送器拥有的不可变副本。
	size     int          // 含重复字段标签和长度前缀。
	queued   time.Time    // 入队时刻。
	deadline time.Time    // 允许提交的最晚时间。
	id       uint64       // 本地刷新边界。
}

type flight struct {
	batch  *wire.PushBatch // 等待确认的批次。
	sent   time.Time       // 提交时刻。
	sample BatchSample     // 批次观测数据。
	charge int             // 占用的队列字节数。
}

type queue struct {
	mu       sync.Mutex          // 保护待发条目、确认窗口和关闭状态。
	cfg      PushConfig          // 队列锁内更新数值限制，回调保持不变。
	batch    BatchConfig         // 下一批使用的刷新条件。
	gapLimit int                 // 缩容时允许旧缺口和在途数据自然消化。
	stats    PushStats           // 受同一把锁保护的统计。
	entries  []entry             // 待发环形队列，按需扩容，出队即清除引用。
	unused   []byte              // 连续小包共享内存块中尚未写入的尾部，队列锁保护。
	head     int                 // 最早待发条目的下标。
	queued   int                 // 未提交到流的条目数。
	pending  []flight            // 按序号排序的在途批次。
	gaps     map[bindingKey]bool // 已失去基准、等待完整快照的绑定。
	tail     uint64              // 入队序号。
	flush    uint64              // 最近一次主动刷新位置。
	closing  bool                // 排空后拒绝新条目。
	wake     chan struct{}       // 合并发送唤醒通知。
}

const (
	batchLimit = 64
	byteLimit  = 64 << 10
	chunkSize  = 1 << 20
	reserve    = 100 * time.Microsecond
)

func (q *queue) signal() {
	select {
	case q.wake <- struct{}{}:
	default:
	}
}

// at 以队首为起点寻址，逻辑下标最多跨越一次数组末尾。
func (q *queue) at(i int) *entry {
	i += q.head
	if i >= len(q.entries) {
		i -= len(q.entries)
	}
	return &q.entries[i]
}

func (q *queue) add(items []entry) {
	if needed := q.queued + len(items); needed > len(q.entries) {
		buf := make([]entry, min(q.cfg.QueueSize, max(batchLimit, needed, len(q.entries)*2)))
		for i := 0; i < q.queued; i++ {
			buf[i] = *q.at(i)
		}
		q.entries, q.head = buf, 0
	}
	for _, item := range items {
		*q.at(q.queued) = item
		q.queued++
	}
}

// 将消息和绑定放在同一块内存中，载荷仍由队列独占。
type ownedUpdate struct {
	update  wire.Update  // 提交给 gRPC 的消息。
	binding wire.Binding // 固定本次入队时的会话与地图代次。
}

func (q *queue) copyUpdate(u *wire.Update) *wire.Update {
	b := u.Binding
	// 滚动升级期间仍保留新版本写入的未知字段。
	if len(u.ProtoReflect().GetUnknown()) != 0 || len(b.ProtoReflect().GetUnknown()) != 0 {
		return proto.Clone(u).(*wire.Update)
	}
	v := &ownedUpdate{
		binding: wire.Binding{SessionId: b.SessionId, SessionEpoch: b.SessionEpoch, InstanceId: b.InstanceId, MapEpoch: b.MapEpoch},
		update:  wire.Update{Tick: u.Tick, BaseTick: u.BaseTick, Payload: q.copyPayload(u.Payload), Parts: u.Parts, Part: u.Part},
	}
	v.update.Binding = &v.binding
	return &v.update
}

// 突发小包顺序写入同一块内存。切片容量止于本条末尾，发送和确认后也不会覆盖旧数据。
// 稀疏推送不预分配整块，大包独立分配，避免少量未确认消息长期占用大块内存。
func (q *queue) copyPayload(src []byte) []byte {
	n := len(src)
	if n == 0 || n > 256 {
		return bytes.Clone(src)
	}
	if len(q.unused) < n {
		if q.queued == 0 {
			return bytes.Clone(src)
		}
		q.unused = make([]byte, 2048)
	}
	dst := q.unused[:n:n]
	q.unused = q.unused[n:]
	copy(dst, src)
	return dst
}

// gap 丢弃仍在队列中的失效增量，后续由完整快照恢复。
func (q *queue) gap(b *wire.Binding) bool {
	key := keyOf(b)
	if q.gaps[key] {
		return false
	}
	q.stats.Gaps++
	q.gaps[key] = true
	remaining := 0
	for i := 0; i < q.queued; i++ {
		e := q.at(i)
		if keyOf(e.update.Binding) == key {
			q.stats.Items--
			q.stats.Bytes -= e.size
		} else {
			if remaining != i {
				*q.at(remaining) = *e
			}
			remaining++
		}
	}
	for i := remaining; i < q.queued; i++ {
		*q.at(i) = entry{}
	}
	q.queued = remaining
	return true
}

func (q *queue) appendUpdate(u *wire.Update, now, deadline time.Time) error {
	if q.closing {
		return ErrClosed
	}
	key := keyOf(u.Binding)
	if q.gaps[key] && u.Parts == 0 {
		return ErrGap
	}
	parts := 1
	if len(u.Payload) > chunkSize {
		if u.Parts == 0 {
			return ErrInvalidUpdate
		}
		parts = (len(u.Payload)-1)/chunkSize + 1
	}
	if q.stats.Items+parts > q.cfg.QueueSize || len(u.Payload) > q.cfg.QueueBytes-q.stats.Bytes {
		return ErrBusy
	}
	if !deadline.IsZero() && !deadline.After(now) {
		q.stats.Expired++
		return ErrGap
	}
	// 先检查整份快照的预算，避免只排入快照的一部分。
	data := u.Payload
	var single [1]entry
	items := single[:0]
	if parts > 1 {
		items = make([]entry, 0, parts)
	}
	charge := 0
	for i := 0; i < parts; i++ {
		part := u
		if parts > 1 {
			end := min(len(data), chunkSize)
			part = &wire.Update{Binding: u.Binding, Tick: u.Tick, Payload: data[:end], Parts: uint32(parts), Part: uint32(i)}
			data = data[end:]
		}
		size := protowire.SizeTag(2) + protowire.SizeBytes(proto.Size(part))
		charge += size
		if charge > q.cfg.QueueBytes-q.stats.Bytes {
			return ErrBusy
		}
		items = append(items, entry{q.copyUpdate(part), size, now, deadline, q.tail + uint64(i) + 1})
	}
	delete(q.gaps, key)
	q.tail += uint64(parts)
	wasEmpty := q.queued == 0
	q.add(items)
	q.stats.Items += parts
	q.stats.Bytes += charge
	if wasEmpty {
		q.signal()
	}
	return nil
}

// take 只取已经就绪的条目。调用期间持锁，不进行网络操作。
func (q *queue) take(clock func() time.Time) (*wire.PushBatch, *wire.Binding) {
	if q.queued == 0 || len(q.pending) >= q.cfg.MaxPending {
		return nil, nil
	}
	first := *q.at(0)
	now := clock()
	limits := q.batch
	if limits.MaxCount == 0 {
		limits = defaults.Batch
	}
	cutoff := first.queued.Add(limits.MaxDelay)
	backlogged := !now.Before(cutoff)
	// 已到条数阈值或组批时间已用尽时直接提交现有数据。业务截止时间仍逐条检查。
	ready := backlogged || q.queued >= limits.MaxCount
	var earliest time.Time
	batch := &wire.PushBatch{Sequence: q.stats.Batches + 1, Updates: make([]*wire.Update, 0, min(q.queued, limits.MaxCount))}
	header := protowire.SizeTag(1) + protowire.SizeVarint(batch.Sequence)
	size := header
	reason := "empty"
	for i := 0; i < q.queued; i++ {
		e := q.at(i)
		if !ready || !e.deadline.IsZero() || !earliest.IsZero() {
			now = clock()
		}
		if len(batch.Updates) != 0 && !backlogged && !now.Before(cutoff) {
			reason = "age"
			break
		}
		if !e.deadline.IsZero() && !now.Before(e.deadline) {
			// 同一绑定中若有过期项，重新选择本批，避免发送已失效的前序状态。
			q.stats.Expired++
			binding := e.update.Binding
			q.gap(binding)
			return nil, binding
		}
		if size+e.size > limits.MaxBytes && len(batch.Updates) > 0 {
			reason = "bytes"
			break
		}
		batch.Updates = append(batch.Updates, e.update)
		size += e.size
		if !e.deadline.IsZero() && (earliest.IsZero() || e.deadline.Before(earliest)) {
			earliest = e.deadline
		}
		switch {
		case e.id == q.flush:
			reason = "flush"
		case !earliest.IsZero() && !now.Add(reserve).Before(earliest):
			reason = "deadline"
		case len(batch.Updates) == limits.MaxCount:
			reason = "count"
		case size >= limits.MaxBytes:
			reason = "bytes"
		default:
			continue
		}
		break
	}
	// 已超过组批时间预算的积压按条数和字节取批，不再等待新数据。
	if reason == "empty" && backlogged {
		reason = "age"
	}
	n := len(batch.Updates)
	if !earliest.IsZero() && !now.Before(earliest) {
		for i := 0; i < n; i++ {
			e := *q.at(i)
			if e.deadline.Equal(earliest) {
				q.stats.Expired++
				q.gap(e.update.Binding)
				return nil, e.update.Binding
			}
		}
	}
	// 环形队列最多跨一次尾部，批量清除引用。
	end := min(q.head+n, len(q.entries))
	clear(q.entries[q.head:end])
	clear(q.entries[:q.head+n-end])
	q.queued -= n
	q.head = (q.head + n) % len(q.entries)
	q.pending = append(q.pending, flight{batch, now, BatchSample{Count: n, Bytes: size, Reason: reason, Wait: now.Sub(first.queued)}, size - header})
	q.stats.Pending++
	q.stats.Batches++
	return batch, nil
}
