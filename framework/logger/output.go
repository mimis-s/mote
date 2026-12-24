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
	QueueSize, QueueCapacity, HighWatermark              int
	Written, Batches, WriteErrors, Fallback              uint64
	DroppedDebug, DroppedInfo, DroppedWarn, DroppedError uint64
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
	current        atomic.Pointer[Config]
	writer, stderr io.Writer
	queue          *queue
	writeMu        sync.Mutex // 仅同步模式使用，异步模式只有一个消费者。
	closed         atomic.Bool
	stop           sync.Once
	done           chan struct{}

	written, batches, writeErrors, fallbacks atomic.Uint64
	errMu                                    sync.Mutex
	writeErr, flushErr                       error
}

type levelWriter struct {
	out   *output
	level priority
}

func (w levelWriter) Write(p []byte) (int, error) {
	o := w.out
	if o.queue == nil {
		o.writeMu.Lock()
		defer o.writeMu.Unlock()
		if o.closed.Load() {
			return 0, io.ErrClosedPipe
		}
		return o.write(p, 1)
	}

	// slog 返回后会复用 p，队列只持有自己的字节副本。
	b := buffers.Get().(*bytes.Buffer)
	b.Write(p)
	status := o.queue.push(w.level, b)
	if status == accepted {
		return len(p), nil
	}
	recycle(b)
	switch status {
	case closed:
		return 0, io.ErrClosedPipe
	case fallback:
		defer o.queue.emergency.Done()
		return o.fallback(p, 1)
	default:
		// 丢弃已按级别计数，不能在这里递归写日志。
		return len(p), nil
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

func (o *output) fallback(p []byte, count int) (int, error) {
	o.fallbacks.Add(uint64(count))
	n, err := writeFull(o.stderr, p)
	if err != nil {
		o.failure(err, false)
	}
	return n, err
}

func (o *output) write(p []byte, count int) (int, error) {
	n, err := writeFull(o.writer, p)
	if err != nil {
		o.failure(err, false)
		_, _ = o.fallback(p, count)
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
	if n := o.current.Load().BatchSize; n > 0 {
		return n
	}
	return 256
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
	defer close(o.done)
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
				defer close(o.done)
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
	return errors.Join(o.writeErr, o.flushErr)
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
