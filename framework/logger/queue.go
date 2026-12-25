package logger

import (
	"bytes"
	"log/slog"
	"sync"
	"time"
)

const (
	defaultQueueSize = 24576
	baseBatchSize    = 1024
	// 只限制对象池保留的容量，超大日志仍正常入队和写出。
	maxPooledCapacity = 64 << 10
)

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

// 配置变更只记录切换位置，不占用日志槽位，也不需要给每条日志附加配置。
type queueUpdate struct {
	at    uint64 // 取出多少条日志之后执行变更。
	apply func() // 由写入 Worker 在队列锁外执行。
}

// 所有级别共用一个先进先出的队列。预留容量只影响入队，不改变写出顺序。
type queue struct {
	mu      sync.Mutex         // 保护队列读写、唤醒条件和应急限频状态。
	ready   chan struct{}      // 通知 Worker 开始取批，关闭通道可中断等待。
	timer   *time.Timer        // 单个 Worker 复用的合批等待计时器。
	ring    []*bytes.Buffer    // 按入队顺序循环存放已格式化的日志字节。
	head    int                // 下一条待取日志的槽位下标。
	size    int                // 当前尚未出队的日志条数。
	peak    int                // 队列曾经达到的最大积压条数。
	wakeAt  int                // 0 表示 Worker 未等待，空闲时为 1，合批时为目标条数。
	urgent  int                // 从队首到最后一条 WARN 或 ERROR 的条数。
	limits  [priorities]int    // 各优先级停止接收入队的积压阈值。
	drops   [priorities]uint64 // 各优先级累计丢弃的日志条数。
	closed  bool               // 关闭后拒绝新日志，允许取完剩余记录。
	popped  uint64             // 累计出队条数，用于定位文件切换边界。
	updates []queueUpdate      // 等待生效的文件配置，按入队顺序排列。

	window    time.Time      // 队列满时 ERROR 应急写入的当前限频窗口起点。
	used      int            // 当前窗口内已使用的应急写入次数。
	emergency sync.WaitGroup // 关闭时等待已获准的应急写入全部返回。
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

// updateAfterPending 保证变更前入队的日志先写完。同一位置只保留最后一次变更。
func (q *queue) updateAfterPending(apply func()) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		return
	}
	at := q.popped + uint64(q.size)
	if last := len(q.updates) - 1; last >= 0 && q.updates[last].at == at {
		q.updates[last].apply = apply
	} else {
		q.updates = append(q.updates, queueUpdate{at: at, apply: apply})
	}
	if q.wakeAt > 0 {
		q.wakeAt = 0
		q.ready <- struct{}{}
	}
}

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

// batchLimit 在队列锁内根据当前积压选择上限。显式配置的批次大小始终优先。
func (q *queue) batchLimit(configured int) int {
	if configured > 0 {
		return configured
	}
	switch {
	case q.size*4 >= len(q.ring)*3:
		return baseBatchSize * 4
	case q.size*2 >= len(q.ring):
		return baseBatchSize * 2
	default:
		return baseBatchSize
	}
}

// popBatch 只在持续写入且不足一批时短暂合批。返回空批表示排空结束。
func (q *queue) popBatch(dst []*bytes.Buffer, batchSize func() int, wait time.Duration) []*bytes.Buffer {
	q.mu.Lock()
	for {
		if len(q.updates) > 0 && q.updates[0].at == q.popped {
			apply := q.updates[0].apply
			q.updates[0] = queueUpdate{}
			q.updates = q.updates[1:]
			q.mu.Unlock()
			apply()
			q.mu.Lock()
			wait = 0
			continue
		}
		if q.size > 0 || q.closed {
			break
		}
		q.wakeAt = 1
		q.mu.Unlock()
		<-q.ready
		q.mu.Lock()
	}
	defer q.mu.Unlock()
	// 空闲期间可能发生热更新，唤醒后再读取批次大小。
	limit := q.batchLimit(batchSize())
	// 到达四分之一容量就立即出队，不为扩大批次等待更多日志。
	target := min(limit, len(q.ring)/4)
	if wait > 0 && !q.closed && q.urgent == 0 && len(q.updates) == 0 && q.size < target {
		q.waitForBatch(target, wait)
		// 等待期间可能越过多个积压阈值，也可能收到新的批次配置。
		limit = q.batchLimit(batchSize())
	}
	n := min(q.size, limit)
	if len(q.updates) > 0 {
		n = min(n, int(q.updates[0].at-q.popped))
	}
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
	q.popped += uint64(n)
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
