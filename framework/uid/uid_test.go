package uid

import (
	"context"
	"errors"
	"math"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mimis-s/mote/framework/app"
	"github.com/mimis-s/mote/framework/di"
)

func TestLayout(t *testing.T) {
	if time.UnixMilli(EpochMillis).UTC() != time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC) {
		t.Fatal("纪元发生变化")
	}
	start := time.UnixMilli(EpochMillis)
	for _, tc := range []struct {
		ms      int64  // 相对纪元的毫秒数。
		machine uint16 // 授权的机器编号。
		want    ID     // 预期的首个编号。
	}{
		{-1, 1, 0},
		{0, 0, 1},
		{3, 1, 4096},
		{4, 0, 1 << 24},
		{7, 4095, 1<<24 | 4095<<12},
		{1<<41 - 1, 4095, math.MaxInt64 - 4095},
		{1 << 41, 1, 0},
	} {
		now := start.Add(time.Duration(tc.ms) * time.Millisecond)
		g := &Generator{local: tc.machine == 0}
		lease := Lease{MachineID: tc.machine, Deadline: now.Add(time.Minute)}
		s := issuer{anchor: now.Add(-Tick), initial: lease}
		id, err := s.issue(g, lease, now)
		if tc.want == 0 {
			if !errors.Is(err, ErrTime) || id != 0 {
				t.Fatalf("时间越界 %d 得到 %d, %v", tc.ms, id, err)
			}
			continue
		}
		if err != nil || id != tc.want || id.MachineID() != tc.machine ||
			id.Timestamp().UnixMilli() != EpochMillis+tc.ms/4*4 {
			t.Fatalf("编码不匹配 %+v，得到 %d, %v", tc, id, err)
		}
	}
	maxID := ID(math.MaxInt64)
	if maxID.String() != "9223372036854775807" || maxID.MachineID() != 4095 || maxID.Sequence() != 4095 {
		t.Fatal("最大编号解析错误")
	}
}

func TestSequenceAndRollback(t *testing.T) {
	now := time.UnixMilli(EpochMillis + 39)
	g := &Generator{local: true}
	var s issuer
	if err := s.start(g, func() time.Time { return now }); err != nil {
		t.Fatal(err)
	}
	if id, err := s.issue(g, Lease{}, now); id != 0 || err != nil {
		t.Fatalf("新进程使用了交接刻度 %v, %v", id, err)
	}
	now = now.Add(time.Millisecond)
	for n := 0; n <= maxSequence; n++ {
		id, err := s.issue(g, Lease{}, now)
		if err != nil || id.Sequence() != uint16(n) || id.MachineID() != 0 {
			t.Fatalf("序列 %d 得到 %v, %v", n, id, err)
		}
	}
	if id, err := s.issue(g, Lease{}, now); id != 0 || err != nil {
		t.Fatalf("序列耗尽时应等待，得到 %v, %v", id, err)
	}
	next, err := s.issue(g, Lease{}, now.Add(Tick))
	if err != nil || next.Sequence() != 0 || next.Timestamp().UnixMilli() != EpochMillis+44 {
		t.Fatalf("新刻度异常 %v, %v", next, err)
	}
	// 模拟本进程内新应用重新取得同一编号，此时系统时钟已经回退。
	s.active = nil
	now = now.Add(-Tick)
	if err := s.start(g, func() time.Time { return now }); err != nil {
		t.Fatal(err)
	}
	id, err := s.issue(g, Lease{}, now)
	if err != nil || id != next+1 {
		t.Fatalf("回拨时重复使用了旧序列 %v, %v", id, err)
	}
}

// 测试只发布本地快照，不依赖外部注册中心。
type leaseSource struct {
	current atomic.Pointer[Lease] // 最近一次发布的不可变租约。
}

func (l *leaseSource) UIDLease() Lease { return *l.current.Load() }

func TestReacquireSkipsHandoverTick(t *testing.T) {
	now := time.UnixMilli(EpochMillis + 40)
	lease := Lease{MachineID: 7, Generation: 3, Deadline: now.Add(time.Minute)}
	source := new(leaseSource)
	source.current.Store(&lease)
	g, err := (Cluster{Min: 7, Max: 7}).Constructor(app.Cluster, source)
	if err != nil {
		t.Fatal(err)
	}
	var s issuer
	// 第一代在本进程发号，第二代在另一进程使用了当前刻度。
	s.last[7] = ID(9<<timeShift | 7<<sequenceBits)
	if err := s.start(g, func() time.Time { return now }); err != nil {
		t.Fatal(err)
	}
	if id, err := s.issue(g, lease, now); err != nil || id != 0 {
		t.Fatalf("重新接管时复用了交接刻度 %v, %v", id, err)
	}
	if id, err := s.issue(g, lease, now.Add(Tick)); err != nil || id != ID(11<<timeShift|7<<sequenceBits) {
		t.Fatalf("新刻度首个编号错误 %v, %v", id, err)
	}
}

func TestLeaseAndWindow(t *testing.T) {
	now := time.UnixMilli(EpochMillis + 40)
	source := new(leaseSource)
	g, err := (Cluster{Min: 10, Max: 20}).Constructor(app.Cluster, source)
	if err != nil {
		t.Fatal(err)
	}
	lease := Lease{MachineID: 10, Generation: 1, Deadline: now.Add(time.Minute), StartTick: 10, EndTick: 12}
	source.current.Store(&lease)
	var s issuer
	if err := s.start(g, func() time.Time { return now }); err != nil {
		t.Fatal(err)
	}
	if id, err := s.issue(g, lease, now.Add(Tick)); err != nil || id.MachineID() != 10 {
		t.Fatalf("授权范围内发号失败 %v, %v", id, err)
	}
	now = now.Add(2 * Tick)
	if _, err := s.issue(g, lease, now); !errors.Is(err, ErrWindow) {
		t.Fatalf("允许使用窗口终点 %v", err)
	}
	bypass := lease
	bypass.StartTick, bypass.EndTick = 0, 0
	if _, err := s.issue(g, bypass, now); !errors.Is(err, ErrWindow) {
		t.Fatalf("窗口保护被关闭 %v", err)
	}
	lease.StartTick, lease.EndTick = 12, 14
	if _, err := s.issue(g, lease, now); err != nil {
		t.Fatalf("新窗口发号失败 %v", err)
	}
	lease.Deadline = now
	if _, err := s.issue(g, lease, now); !errors.Is(err, ErrLease) {
		t.Fatalf("截止时刻仍允许发号 %v", err)
	}
	lease.Deadline = now.Add(time.Minute)
	if _, err := s.issue(g, lease, now); !errors.Is(err, ErrLease) {
		t.Fatalf("迟到的续租重新开启发号 %v", err)
	}
}

func TestRejectInvalidRegistration(t *testing.T) {
	source := new(leaseSource)
	for _, c := range []Cluster{{0, 100}, {101, 100}, {1, 4096}} {
		if _, err := c.Constructor(app.Cluster, source); err == nil {
			t.Fatalf("范围未校验 %+v", c)
		}
	}
	if _, err := (Standalone{}).Constructor(app.Cluster); err == nil {
		t.Fatal("集群不能使用单点编号")
	}
	c := Cluster{Min: 10, Max: 20}
	g, err := c.Constructor(app.Cluster, source)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	for _, lease := range []Lease{
		{MachineID: 9, Generation: 1, Deadline: now.Add(time.Minute)},
		{MachineID: 21, Generation: 1, Deadline: now.Add(time.Minute)},
		{MachineID: 10, Deadline: now.Add(time.Minute)},
		{MachineID: 10, Generation: 1, Deadline: now},
		{MachineID: 10, Generation: 1, Deadline: now.Add(time.Minute), EndTick: 1},
	} {
		source.current.Store(&lease)
		var s issuer
		if err := s.start(g, func() time.Time { return now }); err == nil || s.active != nil {
			t.Fatalf("错误的租约通过校验 %+v", lease)
		}
	}
}

func TestApplication(t *testing.T) {
	ctx := context.Background()
	build := func() *app.Application {
		t.Helper()
		a, err := app.NewBuilder().Add(di.SingleProvide(Standalone{})).Build()
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = a.Stop(ctx) })
		return a
	}
	a := build()
	if _, err := New(); !errors.Is(err, ErrNotReady) {
		t.Fatalf("未启动时发号 %v", err)
	}
	if err := a.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if err := build().Start(ctx); err == nil {
		t.Fatal("重复启动成功")
	}
	id, err := New()
	if err != nil || id <= 0 || id.MachineID() != 0 {
		t.Fatalf("回滚影响原有发号器 %v, %v", id, err)
	}
	if err := a.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := New(); !errors.Is(err, ErrNotReady) {
		t.Fatalf("停服后发号 %v", err)
	}
}

func TestClusterRegistration(t *testing.T) {
	ctx := context.Background()
	source := new(leaseSource)
	lease := Lease{MachineID: 511, Generation: 1, Deadline: time.Now().Add(time.Minute)}
	source.current.Store(&lease)
	node := di.NewNode()
	if err := node.Add(di.Supply(app.Cluster), di.Supply[LeaseSource](source),
		di.SingleProvide(Cluster{Min: 1, Max: 511})); err != nil {
		t.Fatal(err)
	}
	a := app.New(node)
	if err := a.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer a.Stop(ctx)
	g, err := di.Resolve[*Generator](node)
	if err != nil {
		t.Fatal(err)
	}
	first, err := New()
	if err != nil || first.MachineID() != 511 {
		t.Fatalf("机器编号错误 %v, %v", first, err)
	}
	renewed := lease
	renewed.Deadline = lease.Deadline.Add(time.Minute)
	source.current.Store(&renewed)
	second, err := g.Next()
	if err != nil || second <= first {
		t.Fatalf("续租中断序列 %v, %v", second, err)
	}
	changed := renewed
	changed.Generation++
	source.current.Store(&changed)
	if _, err := New(); !errors.Is(err, ErrLease) {
		t.Fatalf("分配代次变更后仍在发号 %v", err)
	}
}

func TestConcurrentNew(t *testing.T) {
	g, err := (Standalone{}).Constructor(app.Standalone)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := g.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer g.Stop(ctx)
	const workers, count = 32, 1024
	ids := make([]ID, workers*count)
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(batch []ID) {
			defer wg.Done()
			for j := range batch {
				id, err := New()
				if err != nil || j > 0 && id <= batch[j-1] {
					t.Errorf("并发发号顺序异常 %v, %v", id, err)
					return
				}
				batch[j] = id
			}
		}(ids[i*count : (i+1)*count])
	}
	wg.Wait()
	seen := make(map[ID]bool, len(ids))
	for _, id := range ids {
		if seen[id] || id <= 0 || id.MachineID() != 0 {
			t.Fatalf("重复或非法 ID %v", id)
		}
		seen[id] = true
	}
}

func TestStopWhileWaiting(t *testing.T) {
	ctx := context.Background()
	g, err := (Standalone{}).Constructor(app.Standalone)
	if err != nil {
		t.Fatal(err)
	}
	if err := g.Start(ctx); err != nil {
		t.Fatal(err)
	}
	// 模拟刻度耗尽且时间回拨，等待中的调用只能在节点关闭后退出。
	process.mu.Lock()
	previous := process.last[0]
	process.last[0] = ID((TickLimit-1)<<timeShift | maxSequence)
	process.mu.Unlock()
	defer func() {
		_ = g.Stop(ctx)
		process.mu.Lock()
		process.last[0] = previous
		process.mu.Unlock()
	}()
	done := make(chan error, 1)
	go func() {
		_, err := g.Next()
		done <- err
	}()
	select {
	case err := <-done:
		t.Fatalf("序列耗尽后提前返回 %v", err)
	case <-time.After(2 * Tick):
	}
	if err := g.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if !errors.Is(err, ErrNotReady) {
			t.Fatalf("停服时等待中的调用返回 %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("停服后发号仍然阻塞")
	}
}

func BenchmarkNew(b *testing.B) {
	g, err := (Standalone{}).Constructor(app.Standalone)
	if err != nil {
		b.Fatal(err)
	}
	ctx := context.Background()
	if err := g.Start(ctx); err != nil {
		b.Fatal(err)
	}
	defer g.Stop(ctx)
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if _, err := New(); err != nil {
				b.Error(err)
				return
			}
		}
	})
}
