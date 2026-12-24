package logger

import (
	"bytes"
	"log/slog"
	"sync"
	"time"
)

// 只限制对象池保留的容量，超大日志仍正常入队和写出。
const maxPooledCapacity = 64 << 10

var buffers = sync.Pool{New: func() any { return new(bytes.Buffer) }}

func recycle(b *bytes.Buffer) {
	if b.Cap() <= maxPooledCapacity {
		b.Reset()
		buffers.Put(b)
	}
}

type priority uint8

const (
	debug priority = iota
	info
	warn
	fault
	priorities
)

func priorityOf(level slog.Level) priority {
	switch {
	case level >= slog.LevelError:
		return fault
	case level >= slog.LevelWarn:
		return warn
	case level >= slog.LevelInfo:
		return info
	default:
		return debug
	}
}

type admission uint8

const (
	accepted admission = iota
	dropped
	fallback
	closed
)

// 所有级别共用一个先进先出的队列。预留容量只影响入队，不改变写出顺序。
type queue struct {
	mu               sync.Mutex
	ready            chan struct{}
	timer            *time.Timer // 仅由单个 Worker 使用。
	ring             []*bytes.Buffer
	head, size, peak int
	wakeAt           int // 0 表示 Worker 未等待，空闲时为 1，合批时为目标条数。
	urgent           int // 从队首到最后一条 WARN 或 ERROR 的条数。
	limits           [priorities]int
	drops            [priorities]uint64
	closed           bool

	// 仅在错误日志也无法入队时限频。关闭入口后等待已接收的降级写入返回。
	window    time.Time
	used      int
	emergency sync.WaitGroup
}

func newQueue(capacity int) *queue {
	// 默认容量下为 WARN 及以上预留 1/8，其中 1/32 专供 ERROR。
	warnLimit := max(1, capacity-max(1, capacity/32))
	normalLimit := max(1, min(capacity-capacity/8, warnLimit-1))
	q := &queue{
		ready:  make(chan struct{}, 1),
		ring:   make([]*bytes.Buffer, capacity),
		limits: [priorities]int{normalLimit, normalLimit, warnLimit, capacity},
	}
	return q
}

const emergencyPerSecond = 10

// push 只有在返回 accepted 时才接管缓冲区，锁内不做任何输出。
func (q *queue) push(level priority, b *bytes.Buffer) admission {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		return closed
	}
	if q.size >= q.limits[level] {
		if level == fault {
			now := time.Now()
			if now.Sub(q.window) >= time.Second {
				q.window, q.used = now, 0
			}
			if q.used < emergencyPerSecond {
				q.used++
				q.emergency.Add(1)
				return fallback
			}
		}
		q.drops[level]++
		return dropped
	}
	q.ring[(q.head+q.size)%len(q.ring)] = b
	q.size++
	q.peak = max(q.peak, q.size)
	if level >= warn {
		// 记录最后一条高优先级日志的位置，之前的批次也不等。
		q.urgent = q.size
	}
	if q.wakeAt > 0 && (q.size >= q.wakeAt || level >= warn) {
		// 每次等待只通知一次，单槽通道始终有空位。
		q.wakeAt = 0
		q.ready <- struct{}{}
	}
	return accepted
}

// waitForBatch 在持锁状态下进入和返回。等待期间释放锁，生产者可以继续入队。
func (q *queue) waitForBatch(target int, wait time.Duration) {
	q.wakeAt = target
	q.mu.Unlock()
	if q.timer == nil {
		q.timer = time.NewTimer(wait)
	} else {
		q.timer.Reset(wait)
	}
	select {
	case <-q.ready:
		// 兼容 Go 1.22，复用前必须取走可能已经到达的计时信号。
		if !q.timer.Stop() {
			<-q.timer.C
		}
		q.mu.Lock()
	case <-q.timer.C:
		q.mu.Lock()
		// 若超时与入队同时发生，清掉属于本批的通知。
		select {
		case <-q.ready:
		default:
		}
		q.wakeAt = 0
	}
}

// popBatch 只在持续写入且不足一批时短暂合批。返回空批表示排空结束。
func (q *queue) popBatch(dst []*bytes.Buffer, batchSize func() int, wait time.Duration) []*bytes.Buffer {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.size == 0 && !q.closed {
		q.wakeAt = 1
		q.mu.Unlock()
		<-q.ready
		q.mu.Lock()
	}
	// 空闲期间可能发生热更新，唤醒后再读取批次大小。
	limit := batchSize()
	// 给生产者留出余量，避免小队列为了凑批触发丢弃。
	target := min(limit, len(q.ring)/4)
	if wait > 0 && !q.closed && q.urgent == 0 && q.size < target {
		q.waitForBatch(target, wait)
		limit = batchSize()
	}
	n := min(q.size, limit)
	// 环形队列最多分成两段，按段复制并清理引用。
	for left := n; left > 0; {
		part := q.ring[q.head : q.head+min(left, len(q.ring)-q.head)]
		dst = append(dst, part...)
		clear(part)
		left -= len(part)
		q.head += len(part)
		if q.head == len(q.ring) {
			q.head = 0
		}
	}
	q.size -= n
	q.urgent = max(0, q.urgent-n)
	return dst
}

func (q *queue) idle() bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.size == 0
}

func (q *queue) close() {
	q.mu.Lock()
	if !q.closed {
		q.closed = true
		close(q.ready)
	}
	q.mu.Unlock()
}
