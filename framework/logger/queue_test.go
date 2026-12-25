package logger

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"testing"
	"time"
)

func TestRingFIFOAndClose(t *testing.T) {
	q := newQueue(4)
	add := func(values ...string) {
		for _, v := range values {
			if q.push(fault, bytes.NewBufferString(v)) != accepted {
				t.Fatalf("入队失败 %s", v)
			}
		}
	}
	pop := func(limit int, want string) {
		t.Helper()
		var got string
		for _, b := range q.popBatch(nil, func() int { return limit }, 0) {
			got += b.String()
		}
		if got != want {
			t.Fatalf("期望 %q，得到 %q", want, got)
		}
	}
	add("a", "b", "c", "d")
	pop(3, "abc")
	add("e", "f", "g")
	q.close()
	q.close()
	if q.push(info, new(bytes.Buffer)) != closed {
		t.Fatal("关闭后不应接受日志")
	}
	pop(2, "de")
	pop(10, "fg")
	pop(1, "")
	for _, b := range q.ring {
		if b != nil {
			t.Fatal("消费后队列仍引用缓冲区")
		}
	}
}

func TestAdaptiveBatch(t *testing.T) {
	for _, tc := range []struct {
		size int // 出队前的积压条数。
		want int // 默认容量下本批应取走的条数。
	}{
		{1, 1}, {6143, 1024}, {6144, 1024},
		{12287, 1024}, {12288, 2048},
		{18431, 2048}, {18432, 4096}, {24576, 4096},
	} {
		q := newQueue(defaultQueueSize)
		record := bytes.NewBufferString("a")
		for range tc.size {
			q.push(fault, record)
		}
		batch := q.popBatch(nil, func() int { return 0 }, 0)
		if len(batch) != tc.want || q.size != tc.size-tc.want {
			t.Fatalf("积压 %d 条，取出 %d 条，剩余 %d 条", tc.size, len(batch), q.size)
		}
	}
}

func TestAdaptiveBatchReloadAndDrain(t *testing.T) {
	q := newQueue(defaultQueueSize)
	o := &output{queue: q}
	o.current.Store(&Config{})
	for i := range 20000 {
		if q.push(info, bytes.NewBufferString(fmt.Sprint(i))) != accepted {
			t.Fatalf("默认空队列无法容纳 20000 条普通日志，第 %d 条被丢弃", i)
		}
	}
	var seen int
	pop := func(want int) {
		t.Helper()
		batch := q.popBatch(nil, o.batchSize, 0)
		if len(batch) != want {
			t.Fatalf("已消费 %d 条，本批期望 %d 条，得到 %d 条", seen, want, len(batch))
		}
		for _, b := range batch {
			if b.String() != fmt.Sprint(seen) {
				t.Fatalf("日志乱序，期望 %d，得到 %s", seen, b)
			}
			seen++
		}
	}
	pop(4096)
	o.current.Store(&Config{BatchSize: 256})
	pop(256)
	o.current.Store(&Config{})
	q.close()
	pop(2048)
	pop(2048)
	for seen < 20000 {
		pop(min(1024, 20000-seen))
	}
	pop(0)
}

func TestBatchWake(t *testing.T) {
	for _, tc := range []struct {
		name  string   // 触发合批等待结束的场景名称。
		level priority // 后续入队记录的优先级。
		want  string   // 预期按顺序取出的日志内容。
	}{
		{"达到目标", info, "abcd"},
		{"等待期间热更", info, "ab"},
		{"告警", warn, "ab"},
		{"错误", fault, "ab"},
		{"关闭", info, "a"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q := newQueue(16)
			defer q.close()
			o := &output{queue: q}
			o.current.Store(&Config{})
			q.push(info, bytes.NewBufferString("a"))
			result := make(chan string, 1)
			go func() {
				var got string
				for _, b := range q.popBatch(nil, o.batchSize, time.Hour) {
					got += b.String()
				}
				result <- got
			}()
			// 确认 Worker 已进入合批等待，避免把预先入队误判为唤醒。
			deadline := time.After(2 * time.Second)
			for {
				q.mu.Lock()
				target := q.wakeAt
				q.mu.Unlock()
				if target == 4 {
					break
				}
				select {
				case <-deadline:
					t.Fatal("未按队列容量的四分之一设置合批目标")
				default:
					time.Sleep(time.Millisecond)
				}
			}
			switch tc.name {
			case "关闭":
				q.close()
			case "等待期间热更":
				o.current.Store(&Config{BatchSize: 2})
				for _, v := range []string{"b", "c", "d"} {
					q.push(info, bytes.NewBufferString(v))
				}
			default:
				for _, c := range tc.want[1:] {
					q.push(tc.level, bytes.NewBufferString(string(c)))
				}
			}
			select {
			case got := <-result:
				if got != tc.want {
					t.Fatalf("期望 %q，得到 %q", tc.want, got)
				}
			case <-deadline:
				t.Fatal("未提前结束合批等待")
			}
		})
	}
}

func TestBatchTimeoutAndUrgentFIFO(t *testing.T) {
	q := newQueue(64)
	defer q.close()
	limit := func() int { return 2 }
	for range 3 {
		q.push(info, bytes.NewBufferString("a"))
		if got := q.popBatch(nil, limit, time.Millisecond); len(got) != 1 {
			t.Fatalf("超时后应写出不足一批的日志，得到 %d 条", len(got))
		}
	}
	q.push(info, bytes.NewBufferString("b"))
	q.push(info, bytes.NewBufferString("c"))
	q.push(warn, bytes.NewBufferString("d"))
	first := q.popBatch(nil, limit, 0)
	if len(first) != 2 || first[0].String() != "b" || first[1].String() != "c" || q.urgent != 1 {
		t.Fatal("告警不应越过之前的记录")
	}
	// 告警在上次出队时已经存在，无需等待下一次入队通知。
	next := make(chan []*bytes.Buffer, 1)
	go func() { next <- q.popBatch(nil, limit, time.Hour) }()
	select {
	case got := <-next:
		if len(got) != 1 || got[0].String() != "d" || q.urgent != 0 {
			t.Fatal("告警出队后未清除标记")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("已入队的告警不应等待合批")
	}
}

func TestReservedCapacityAndFallback(t *testing.T) {
	var stderr bytes.Buffer
	o := &output{queue: newQueue(defaultQueueSize), stderr: &stderr}
	l := &Logger{out: o}
	send := func(level priority, count int) {
		for i := range count {
			b := buffers.Get().(*bytes.Buffer)
			fmt.Fprintf(b, "record-%d\n", i)
			if err := o.submit(level, b); err != nil {
				t.Fatal(err)
			}
		}
	}
	send(info, 21504)
	send(info, 1)
	send(debug, 1)
	send(warn, 2305)
	send(fault, 768)
	send(fault, emergencyPerSecond+1)
	s := l.Stats()
	if s.QueueSize != 24576 || s.HighWatermark != 24576 || s.QueueCapacity != 24576 ||
		s.DroppedInfo != 1 || s.DroppedDebug != 1 || s.DroppedWarn != 1 || s.DroppedError != 1 ||
		s.Fallback != emergencyPerSecond || bytes.Count(stderr.Bytes(), []byte("\n")) != emergencyPerSecond {
		t.Fatalf("分级容量或降级计数错误 %+v", s)
	}
	o.queue.window = time.Now().Add(-time.Second)
	send(fault, 1)
	if l.Stats().Fallback != emergencyPerSecond+1 {
		t.Fatal("下个时间窗口应允许应急输出")
	}
	o.queue.close()
	for _, b := range o.queue.popBatch(nil, func() int { return defaultQueueSize }, 0) {
		recycle(b)
	}
}

type batchSink struct {
	bytes.Buffer     // 保存各批次拼接后的日志内容。
	flushes      int // 用于验证持续积压和空闲时的刷新次数。
}

func (w *batchSink) Flush() error {
	w.flushes++
	return nil
}

func TestFlushWhileBusyAndOnIdle(t *testing.T) {
	for _, tc := range []struct {
		interval time.Duration // 本轮设置的缓冲区刷新间隔。
		want     int           // 本轮预期的刷新次数。
	}{{time.Hour, 1}, {50 * time.Millisecond, 3}} {
		w := new(batchSink)
		o := &output{writer: w, queue: newQueue(16), done: make(chan struct{})}
		o.current.Store(&Config{BatchSize: 2, FlushInterval: tc.interval})
		for _, s := range []string{"a", "b", "c", "d", "e"} {
			o.queue.push(info, bytes.NewBufferString(s))
		}
		o.queue.close()
		// 每次读时钟推进 50ms，不依赖操作系统计时精度。
		var clock time.Time
		o.run(func() time.Time {
			clock = clock.Add(50 * time.Millisecond)
			return clock
		})
		if w.String() != "abcde" || o.batches.Load() != 3 || w.flushes != tc.want {
			t.Fatalf("间隔 %s，输出 %q，写入 %d 批，刷新 %d 次", tc.interval, w.String(), o.batches.Load(), w.flushes)
		}
	}
}

type shortWriter struct{}

func (shortWriter) Write(p []byte) (int, error) { return len(p) - 1, nil }

func TestAsyncShortWrite(t *testing.T) {
	var stderr bytes.Buffer
	o := &output{writer: shortWriter{}, stderr: &stderr, queue: newQueue(8), done: make(chan struct{})}
	o.current.Store(&Config{})
	o.queue.push(info, bytes.NewBufferString("first\n"))
	o.queue.push(info, bytes.NewBufferString("second\n"))
	o.queue.close()
	o.run(time.Now)
	log := &Logger{out: o, cancel: func() {}}
	stats := log.Stats()
	if stats.WriteErrors != 1 || stats.Fallback != 2 || stats.Written != 0 || stderr.String() != "first\nsecond\n" {
		t.Fatalf("短写后的整批降级错误 %+v，输出 %q", stats, stderr.String())
	}
	if err := log.Close(); !errors.Is(err, io.ErrShortWrite) {
		t.Fatalf("未返回短写错误 %v", err)
	}
}
