package logger

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"time"
)

// Stats 是单个输出实例的监控快照。只在采集时读取，不依赖特定的监控库。
type Stats struct {
	QueueSize     int // 当前排队条数，不含 Worker 已取出的批次。
	QueueCapacity int // 队列最多容纳的日志条数，同步模式为 0。
	HighWatermark int // 实例启动以来的最大排队条数。

	Written     uint64 // 主输出累计成功写入的日志条数。
	Batches     uint64 // 主输出累计成功写入的批次数，同步模式每条算一批。
	WriteErrors uint64 // 主输出写入、应急写入和缓冲刷新累计失败次数。
	Fallback    uint64 // 累计尝试转写标准错误的日志条数。
	FileWritten uint64 // 文件副本完整写入的批次所包含的日志条数。
	FileErrors  uint64 // 文件打开、写入、轮转、维护或关闭失败次数。

	DroppedDebug uint64 // 达到普通日志入队上限后丢弃的 DEBUG 条数。
	DroppedInfo  uint64 // 达到普通日志入队上限后丢弃的 INFO 条数。
	DroppedWarn  uint64 // 仅剩 ERROR 预留容量或队列已满时丢弃的 WARN 条数。
	DroppedError uint64 // 队列已满且应急写入受限时丢弃的 ERROR 条数。
}

// Stats 采集时只短暂持有队列锁，不等待底层写入。
func (l *Logger) Stats() Stats {
	o := l.out
	if o == nil {
		return Stats{}
	}
	s := Stats{
		Written: o.written.Load(), Batches: o.batches.Load(),
		WriteErrors: o.writeErrors.Load(), Fallback: o.fallbacks.Load(),
		FileWritten: o.fileWritten.Load(), FileErrors: o.fileErrors.Load(),
	}
	if q := o.queue; q != nil {
		q.mu.Lock()
		s.QueueSize, s.QueueCapacity, s.HighWatermark = q.size, len(q.ring), q.peak
		s.DroppedDebug, s.DroppedInfo = q.drops[debug], q.drops[info]
		s.DroppedWarn, s.DroppedError = q.drops[warn], q.drops[fault]
		q.mu.Unlock()
	}
	return s
}

type output struct {
	current atomic.Pointer[Config] // 最近一次生效的只读日志配置。
	writer  io.Writer              // 正常写入的目标，默认使用标准输出。
	file    *fileWriter            // 可选文件副本，由同步写入锁或唯一的异步 Worker 管理。
	stderr  io.Writer              // 主输出失败或队列满时的应急输出目标。
	queue   *queue                 // 异步模式的环形队列，同步模式为 nil。
	writeMu sync.Mutex             // 同步模式下串行化写入和关闭时的刷新。
	closed  atomic.Bool            // 标记关闭已开始，阻止新的日志调用。
	stop    sync.Once              // 保证只取消一次订阅并启动一次排空流程。
	done    chan struct{}          // 写入、排空和刷新结束后关闭，允许多个调用方等待。

	written     atomic.Uint64 // 主输出成功写入的日志总条数。
	batches     atomic.Uint64 // 主输出成功写入的总批次数。
	writeErrors atomic.Uint64 // 所有输出写入或刷新失败的总次数。
	fallbacks   atomic.Uint64 // 尝试应急写入的日志总条数。
	fileWritten atomic.Uint64 // 文件完整写入的日志条数。
	fileErrors  atomic.Uint64 // 文件写入和后台维护失败次数。
	errMu       sync.Mutex    // 保护首次写入错误和首次刷新错误的记录。
	writeErr    error         // 首次写入失败的原因，关闭时返回。
	flushErr    error         // 首次刷新失败的原因，关闭时返回。
	fileErr     error         // 首次文件错误，关闭时返回。
}

func (o *output) configureFile(cfg FileConfig) error {
	if o.file == nil {
		if cfg.Path == "" {
			return nil
		}
		o.file = &fileWriter{report: o.fileFailure}
	}
	return o.file.configure(cfg, time.Now())
}

func (o *output) reloadFile(cfg FileConfig) {
	apply := func() {
		if err := o.configureFile(cfg); err != nil {
			o.fileFailure(err)
		}
	}
	if o.queue != nil {
		o.queue.updateAfterPending(apply)
		return
	}
	o.writeMu.Lock()
	defer o.writeMu.Unlock()
	if !o.closed.Load() {
		apply()
	}
}

func (o *output) fileFailure(err error) {
	o.fileErrors.Add(1)
	o.errMu.Lock()
	first := o.fileErr == nil
	if first {
		o.fileErr = fmt.Errorf("logger: file: %w", err)
	}
	o.errMu.Unlock()
	if first && o.stderr != nil {
		fmt.Fprintln(o.stderr, "logger: file:", err)
	}
}

// submit 接管已格式化的缓冲区。只有成功入队时才交给 Worker 回收。
func (o *output) submit(level priority, b *bytes.Buffer) error {
	if o.queue == nil {
		defer recycle(b)
		o.writeMu.Lock()
		defer o.writeMu.Unlock()
		if o.closed.Load() {
			return io.ErrClosedPipe
		}
		_, err := o.write(b.Bytes(), 1)
		return err
	}

	status := o.queue.push(level, b)
	if status == accepted {
		return nil
	}
	defer recycle(b)
	switch status {
	case closed:
		return io.ErrClosedPipe
	case fallback:
		defer o.queue.emergency.Done()
		_, err := o.fallback(b.Bytes(), 1)
		return err
	default:
		// 丢弃已按级别计数，不能在这里递归写日志。
		return nil
	}
}

func (o *output) failure(err error, flush bool) {
	o.writeErrors.Add(1)
	o.errMu.Lock()
	defer o.errMu.Unlock()
	if flush {
		if o.flushErr == nil {
			o.flushErr = fmt.Errorf("logger: flush: %w", err)
		}
	} else if o.writeErr == nil {
		o.writeErr = fmt.Errorf("logger: write: %w", err)
	}
}

func writeFull(w io.Writer, p []byte) (int, error) {
	n, err := w.Write(p)
	if err == nil && n != len(p) {
		err = io.ErrShortWrite
	}
	return n, err
}

// 文件副本和应急输出不继承终端颜色，普通文本和 JSON 直接复用原始字节。
func plainBytes(p []byte) []byte {
	if bytes.IndexByte(p, '\x1b') >= 0 {
		for _, color := range levelColors {
			if bytes.Contains(p, []byte(color)) {
				p = bytes.ReplaceAll(p, []byte(color), nil)
			}
		}
		p = bytes.ReplaceAll(p, []byte(resetColor), nil)
	}
	return p
}

func (o *output) fallback(p []byte, count int) (int, error) {
	o.fallbacks.Add(uint64(count))
	n, err := writeFull(o.stderr, plainBytes(p))
	if err != nil {
		o.failure(err, false)
	}
	return n, err
}

func (o *output) write(p []byte, count int) (int, error) {
	n, err := writeFull(o.writer, p)
	if o.file != nil && o.file.policy != nil {
		if fileErr := o.file.write(plainBytes(p), time.Now()); fileErr != nil {
			o.fileFailure(fileErr)
		} else {
			o.fileWritten.Add(uint64(count))
		}
	}
	if err != nil {
		o.failure(err, false)
		if o.stderr != nil {
			_, _ = o.fallback(p, count)
		}
		return n, err
	}
	o.written.Add(uint64(count))
	o.batches.Add(1)
	return n, nil
}

func (o *output) flush() {
	if f, ok := o.writer.(interface{ Flush() error }); ok {
		if err := f.Flush(); err != nil {
			o.failure(err, true)
		}
	}
}

func (o *output) batchSize() int {
	return o.current.Load().BatchSize
}

const (
	batchWindow    = 200 * time.Microsecond
	burstThreshold = 16
)

// writeBatch 在队列锁外拼接。单条直接写出，多条共用 Worker 的缓冲区。
func (o *output) writeBatch(batch *bytes.Buffer, entries []*bytes.Buffer) {
	batch.Reset()
	if len(entries) == 1 {
		_, _ = o.write(entries[0].Bytes(), 1)
		recycle(entries[0])
		entries[0] = nil
		return
	}
	for i, b := range entries {
		batch.Write(b.Bytes())
		entries[i] = nil
		recycle(b)
	}
	_, _ = o.write(batch.Bytes(), len(entries))
}

// run 空闲后的首批立即写出，只有写完仍有积压时才合批。
func (o *output) run(now func() time.Time) {
	defer o.finish()
	q := o.queue
	var entries []*bytes.Buffer
	var batch bytes.Buffer
	var wait time.Duration
	var burst int
	last := now()
	dirty := true
	for {
		entries = q.popBatch(entries[:0], o.batchSize, wait)
		if len(entries) == 0 {
			if dirty {
				o.flush()
			}
			q.emergency.Wait()
			return
		}
		o.writeBatch(&batch, entries)
		dirty = true
		interval := o.current.Load().FlushInterval
		if interval == 0 {
			interval = 50 * time.Millisecond
		}
		idle := q.idle()
		// 持续写入时复用大缓冲，空闲或批次明显缩小时释放。
		if batch.Cap() > maxPooledCapacity && (idle || batch.Len() < batch.Cap()/8) {
			batch = bytes.Buffer{}
		}
		if idle {
			burst = 0
		} else {
			burst = min(burstThreshold, burst+len(entries))
		}
		remaining := interval - now().Sub(last)
		wait = 0
		if idle || remaining <= 0 {
			o.flush()
			dirty = false
			last = now()
		} else if burst == burstThreshold {
			wait = min(batchWindow, remaining)
		}
	}
}

// 所有已接收的批次处理完后，关闭文件并等后台维护完成。
func (o *output) finish() {
	if o.file != nil {
		o.file.close()
	}
	close(o.done)
}

// Shutdown 关闭入口并等待排空。上下文超时只结束本次等待，允许稍后继续等待。
func (l *Logger) Shutdown(ctx context.Context) error {
	o := l.out
	if o == nil {
		return nil
	}
	o.stop.Do(func() {
		o.closed.Store(true)
		l.cancel()
		if o.queue != nil {
			o.queue.close()
		} else {
			// 同步写入也可能阻塞。等已开始的写入完成后再刷新。
			go func() {
				o.writeMu.Lock()
				defer o.writeMu.Unlock()
				defer o.finish()
				o.flush()
			}()
		}
	})
	select {
	case <-o.done:
	case <-ctx.Done():
		select {
		case <-o.done:
		default:
			return fmt.Errorf("logger: shutdown: %w", ctx.Err())
		}
	}
	return errors.Join(o.writeErr, o.flushErr, o.fileErr)
}

// Close 供 DI 调用。超时后外部 Writer 仍可能被使用，须等 Shutdown 完成再释放。
func (l *Logger) Close() error {
	if l.out == nil {
		return nil
	}
	timeout := l.out.current.Load().ShutdownTimeout
	if timeout == 0 {
		timeout = 5 * time.Second
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	return l.Shutdown(ctx)
}
