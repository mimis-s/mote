package clock

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"

	"github.com/mimis-s/mote/framework/app"
	"github.com/mimis-s/mote/framework/di"
)

func testStore(t *testing.T, addr string) *RedisStore {
	t.Helper()
	client := redis.NewClient(&redis.Options{Addr: addr, ContextTimeoutEnabled: true, MaxRetries: -1})
	t.Cleanup(func() { _ = client.Close() })
	store, err := NewRedisStore(client, fmt.Sprintf("clock-test-%d", time.Now().UnixNano()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Del(context.Background(), store.key).Err() })
	if err := store.Initialize(context.Background()); err != nil {
		t.Fatal(err)
	}
	return store
}

func startCluster(t *testing.T, store Store, opts Options) *Cluster {
	t.Helper()
	c, err := NewCluster(store, opts)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := c.Stop(context.Background()); err != nil {
			t.Error(err)
		}
	})
	return c
}

func waitFor(t *testing.T, ready func() bool) {
	t.Helper()
	end := time.Now().Add(3 * time.Second)
	for !ready() {
		if time.Now().After(end) {
			t.Fatal("等待时间状态同步超时")
		}
		time.Sleep(2 * time.Millisecond)
	}
}

func TestRedisClusterClock(t *testing.T) {
	checkRedisClock(t, miniredis.RunT(t).Addr())
}

func TestExternalRedisClock(t *testing.T) {
	addr := os.Getenv("MOTE_TEST_REDIS")
	if addr == "" {
		t.Skip("设置 MOTE_TEST_REDIS 以连接独立测试实例")
	}
	checkRedisClock(t, addr)
}

func checkRedisClock(t *testing.T, addr string) {
	t.Helper()
	ctx := context.Background()
	store := testStore(t, addr)
	if err := store.Initialize(ctx); !errors.Is(err, ErrConflict) {
		t.Fatal("重复初始化覆盖了已有记录", err)
	}
	if ttl, err := store.client.TTL(ctx, store.key).Result(); err != nil || ttl != -1 {
		t.Fatal("时钟不能随节点租约过期", ttl, err)
	}
	opts := Options{PollInterval: 60 * time.Millisecond, AllowChanges: true}
	a := startCluster(t, store, opts)
	b := startCluster(t, store, opts)
	changes := make(chan uint64, 16)
	reader := startCluster(t, store, Options{PollInterval: 10 * time.Millisecond, OnChange: func(s Snapshot) {
		changes <- s.Revision
	}})
	if err := reader.Pause(ctx, 1); !errors.Is(err, ErrReadOnly) {
		t.Fatal("默认节点可以修改游戏时间", err)
	}
	// 两个管理节点使用同一版本提交同一操作，只有一次能成功。
	results := make(chan error, 2)
	for _, admin := range []*Cluster{a, b} {
		go func() { results <- admin.Advance(ctx, 1, 24*time.Hour) }()
	}
	x, y := <-results, <-results
	if !((x == nil && errors.Is(y, ErrConflict)) || (y == nil && errors.Is(x, ErrConflict))) {
		t.Fatal(x, y)
	}
	if err := a.Refresh(ctx); err != nil {
		t.Fatal(err)
	}
	plan := a.Snapshot()
	if plan.Revision != 2 || plan.Next.GameMillis-plan.Next.RealMillis != 86400000 {
		t.Fatal(plan)
	}
	if err := a.Pause(ctx, 2); !errors.Is(err, ErrPending) {
		t.Fatal("覆盖了未生效的调时", err)
	}
	// 在变更生效前启动的新节点也要从同一时刻切换。
	restarted := startCluster(t, store, Options{})
	if restarted.Snapshot() != plan {
		t.Fatal(restarted.Snapshot())
	}
	waitFor(t, func() bool {
		return reader.Clock().Now().After(time.Now().Add(23*time.Hour)) &&
			restarted.Clock().Now().After(time.Now().Add(23*time.Hour))
	})
	waitFor(t, func() bool {
		select {
		case rev := <-changes:
			return rev == 2
		default:
			return false
		}
	})
	if err := a.Advance(ctx, 1, 24*time.Hour); !errors.Is(err, ErrConflict) {
		t.Fatal("重试导致重复快进", err)
	}
	if err := b.SetRate(ctx, 2, 2500); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool { return reader.Clock().Rate() == 2500 })
	if err := a.Pause(ctx, 3); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool { return reader.Clock().Rate() == 0 })
	frozen := reader.Clock().Now()
	late := startCluster(t, store, opts)
	if late.Clock().Now() != frozen || late.Clock().Rate() != 0 {
		t.Fatal("重启丢失暂停时间", late.Clock().Now(), frozen)
	}
	if err := late.Resume(ctx, 4); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool { return reader.Clock().Rate() == 2500 && reader.Clock().Now().After(frozen) })
	if n := testing.AllocsPerRun(1000, func() { _ = reader.Clock().Now() }); n != 0 {
		t.Fatalf("集群读取发生 %v 次分配", n)
	}
}

func TestRedisLossAndInvalidSnapshot(t *testing.T) {
	ctx := context.Background()
	m := miniredis.RunT(t)
	store := testStore(t, m.Addr())
	c := startCluster(t, store, Options{AllowChanges: true})
	old := c.Snapshot()
	m.FlushAll()
	if err := c.Advance(ctx, old.Revision, time.Hour); !errors.Is(err, ErrMissing) {
		t.Fatal("Redis 清空后仍然允许调时", err)
	}
	if c.Snapshot() != old || c.Clock().Rate() != NormalRate {
		t.Fatal("丢失最后一次有效计划")
	}
	node, err := NewCluster(store, Options{})
	if err != nil {
		t.Fatal(err)
	}
	if err := node.Start(ctx); !errors.Is(err, ErrMissing) {
		t.Fatal("新节点不应静默重建初始时间", err)
	}
	if err := store.client.HSet(ctx, store.key, "revision", "1", "snapshot", "{}").Err(); err != nil {
		t.Fatal(err)
	}
	if err := c.Refresh(ctx); !errors.Is(err, ErrInvalid) || c.Snapshot() != old {
		t.Fatal("损坏的快照未被拒绝", err)
	}
}

func TestLatePauseAndStaleSnapshot(t *testing.T) {
	c := new(Cluster)
	now := time.Now().Add(-time.Hour).UnixMilli()
	first := Snapshot{Revision: 1, Current: Anchor{now, now, 1000, 1000}}
	if err := c.install(first); err != nil {
		t.Fatal(err)
	}
	before := c.Clock().Now()
	pause := Snapshot{Revision: 2, Current: first.Current, Next: Anchor{now + 1000, now + 1000, 0, 1000}}
	if err := c.install(pause); err != nil {
		t.Fatal(err)
	}
	if c.Clock().Now().Before(before) || c.Clock().Rate() != 0 {
		t.Fatal("迟到的暂停让进程内时间回退")
	}
	if !errors.Is(c.checkTime(), ErrAhead) {
		t.Fatal("应阻止使用超前读数结算")
	}
	if err := c.install(first); !errors.Is(err, ErrConflict) || c.Snapshot() != pause {
		t.Fatal("旧版本覆盖了新计划", err)
	}
	pause.Next.GameMillis++
	if err := c.install(pause); !errors.Is(err, ErrInvalid) {
		t.Fatal("同版本快照内容不一致", err)
	}
	catchUp := Snapshot{Revision: 3, Current: Anchor{now, now + 7200000, 1000, 1000}}
	if err := c.install(catchUp); err != nil || c.checkTime() != nil {
		t.Fatal("共享时间追上后应自动恢复")
	}
}

type failingStore struct {
	Store // 读取正常，模拟提交失败。
}

func (failingStore) CompareAndSwap(context.Context, uint64, Snapshot) error {
	return context.DeadlineExceeded
}

func TestFailedWriteAndInvalidChanges(t *testing.T) {
	ctx := context.Background()
	store := testStore(t, miniredis.RunT(t).Addr())
	c := startCluster(t, failingStore{store}, Options{AllowChanges: true})
	old := c.Snapshot()
	if err := c.Advance(ctx, old.Revision, -1); !errors.Is(err, ErrBackward) {
		t.Fatal(err)
	}
	if err := c.Advance(ctx, old.Revision, time.Nanosecond); err == nil {
		t.Fatal("不应截断亚毫秒调时")
	}
	if err := c.SetRate(ctx, old.Revision, MaxRate+1); !errors.Is(err, ErrRate) {
		t.Fatal(err)
	}
	if err := c.Pause(ctx, old.Revision); !errors.Is(err, context.DeadlineExceeded) || c.Snapshot() != old {
		t.Fatal("未提交的快照影响了本地时间", err)
	}
	if err := c.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	if err := c.Resume(ctx, old.Revision); !errors.Is(err, ErrStopped) {
		t.Fatal("停服后仍允许修改时间", err)
	}
}

func TestScheduledBoundary(t *testing.T) {
	a := Anchor{1000, 3000, 500, 500}
	s := Snapshot{Revision: 2, Current: a, Next: Anchor{1001, 3001, 0, 500}}
	line := timeline{sample: time.UnixMilli(1000), snapshot: s}
	cut := time.UnixMilli(1001)
	if !s.valid() || !line.at(cut.Add(-1)).Before(line.at(cut)) || line.at(cut.Add(time.Hour)) != time.UnixMilli(3001).UTC() {
		t.Fatal("未按指定时间暂停")
	}
	s.Next.GameMillis--
	if s.valid() {
		t.Fatal("允许在亚毫秒边界倒退")
	}
}

type testNotifier struct {
	mu     sync.Mutex     // 保护订阅和取消订阅。
	notify func(Snapshot) // 模拟一个接收进程。
}

// 发送端仅模拟广播，不覆盖接收节点的订阅。
type testPublisher struct {
	*testNotifier // 复用同一测试通道。
}

func (testPublisher) Subscribe(context.Context, func(Snapshot)) (func(), error) {
	return func() {}, nil
}

func (n *testNotifier) Subscribe(_ context.Context, fn func(Snapshot)) (func(), error) {
	n.mu.Lock()
	n.notify = fn
	n.mu.Unlock()
	return func() {
		n.mu.Lock()
		n.notify = nil
		n.mu.Unlock()
	}, nil
}

func (n *testNotifier) Publish(_ context.Context, s Snapshot) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.notify != nil {
		n.notify(s)
		n.notify(s)
	}
	return errors.New("模拟广播回执丢失")
}

func TestNotificationAndStop(t *testing.T) {
	ctx := context.Background()
	store := testStore(t, miniredis.RunT(t).Addr())
	n := new(testNotifier)
	c := startCluster(t, store, Options{Notifier: n, PollInterval: time.Minute})
	admin := startCluster(t, store, Options{AllowChanges: true, Notifier: testPublisher{n}})
	if err := admin.Pause(ctx, 1); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool { return c.Snapshot().Revision == 2 })
	if err := c.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	if err := c.Refresh(ctx); !errors.Is(err, ErrStopped) {
		t.Fatal(err)
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.notify != nil {
		t.Fatal("停服后未取消订阅")
	}
}

type clockProbe struct {
	game GameClock // 启动业务时应已完成首次同步。
}

type clockService struct{}

func (clockService) Name() string { return "player" }
func (clockService) Register(scope *di.Container) error {
	return scope.Add(di.Scoped[*clockProbe]())
}

func (p *clockProbe) Constructor(game GameClock) { p.game = game }
func (*clockProbe) Init(context.Context) error   { return nil }
func (*clockProbe) Stop(context.Context) error   { return nil }
func (p *clockProbe) Start(context.Context) error {
	if p.game.Rate() != NormalRate {
		return errors.New("业务启动时未取得共享时间")
	}
	return nil
}

func TestClusterApplication(t *testing.T) {
	c, err := NewCluster(testStore(t, miniredis.RunT(t).Addr()), Options{})
	if err != nil {
		t.Fatal(err)
	}
	b := app.NewBuilder().WithMode(app.Cluster).AddService(clockService{}).WithServices("player")
	c.Register(b)
	a, err := b.Build()
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := a.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if err := a.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	if err := c.Refresh(ctx); !errors.Is(err, ErrStopped) {
		t.Fatal("应用停止后仍能刷新时钟", err)
	}
}

func BenchmarkClusterClock(b *testing.B) {
	now := time.Now().UnixMilli()
	c := new(Cluster)
	if err := c.install(Snapshot{Revision: 1, Current: Anchor{now, now, 1000, 1000}}); err != nil {
		b.Fatal(err)
	}
	game := c.Clock()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = game.Now()
	}
}
