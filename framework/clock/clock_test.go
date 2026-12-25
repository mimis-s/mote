package clock

import (
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/mimis-s/mote/framework/di"
)

func TestNew(t *testing.T) {
	before := time.Now().UTC()
	game, _ := New()
	now := game.Now()
	if now.Location() != time.UTC || now.Before(before) || now.After(time.Now()) || game.Rate() != NormalRate {
		t.Fatalf("初始时间或倍率错误 %v, %d", now, game.Rate())
	}
	if n := testing.AllocsPerRun(1000, func() { _ = game.Now() }); n != 0 {
		t.Fatalf("读取时间发生了 %v 次分配", n)
	}
}

func TestPausedAdvance(t *testing.T) {
	start := time.Date(2026, 12, 31, 23, 59, 59, 123456789, time.FixedZone("UTC+8", 8*3600))
	game, control := NewPaused(start)
	other, _ := NewPaused(start)
	if err := control.Advance(2 * time.Second); err != nil {
		t.Fatal(err)
	}
	want := start.UTC().Add(2 * time.Second)
	if game.Now() != want || game.Unix() != want.Unix() || game.UnixMilli() != want.UnixMilli() || game.Rate() != 0 {
		t.Fatalf("暂停时快进错误 %v", game.Now())
	}
	if !other.Now().Equal(start) {
		t.Fatal("调整影响了另一个游戏时钟")
	}
	if err := control.Advance(-1); !errors.Is(err, ErrBackward) {
		t.Fatal(err)
	}
	for _, rate := range []int64{-1, MaxRate + 1} {
		if err := control.SetRate(rate); !errors.Is(err, ErrRate) {
			t.Fatal(err)
		}
	}
	if game.Now() != want || game.Rate() != 0 {
		t.Fatal("非法调整改变了时钟状态")
	}
	control.Resume()
	if game.Rate() != NormalRate || game.Now().Before(want) {
		t.Fatal("初始暂停时钟未按正常倍率恢复")
	}
}

func TestScale(t *testing.T) {
	start := time.Unix(123, 990000000).UTC()
	for _, tc := range []struct {
		rate    int64         // 千分比倍率。
		elapsed time.Duration // 真实经过的时长。
		want    time.Duration // 预期游戏时长。
	}{
		{0, time.Hour, 0},
		{500, 3*time.Second + 3, 1500*time.Millisecond + 1},
		{1000, time.Hour, time.Hour},
		{1500, 1500 * time.Millisecond, 2250 * time.Millisecond},
		{10000, -time.Second, 0},
		{MaxRate, 24 * time.Hour, 1000 * 24 * time.Hour},
	} {
		s := state{real: start, game: start, rate: tc.rate}
		if got := s.at(start.Add(tc.elapsed)); got != start.Add(tc.want) {
			t.Fatalf("倍率 %d 经过 %v 得到 %v", tc.rate, tc.elapsed, got)
		}
	}
	// 1000 倍速运行一年，游戏经过的时长已经无法用单个 Duration 表示。
	s := state{real: start, game: start, rate: MaxRate}
	got := s.at(start.Add(365 * 24 * time.Hour))
	if got.Unix()-start.Unix() != 365*24*3600*1000 || got.Nanosecond() != start.Nanosecond() {
		t.Fatal("长时间倍速运行溢出", got)
	}
}

func TestRateChangeAndResume(t *testing.T) {
	game, control := New()
	if err := control.SetRate(2500); err != nil {
		t.Fatal(err)
	}
	old := control.state.Load()
	control.Pause()
	paused := control.state.Load()
	if game.Now() != old.at(paused.real) || paused.rate != 0 {
		t.Fatal("暂停时未按原倍率结算")
	}
	control.Pause()
	if err := control.Advance(time.Hour); err != nil {
		t.Fatal(err)
	}
	control.Resume()
	control.Resume()
	resumed := control.state.Load()
	if game.Rate() != 2500 || resumed.game != paused.game.Add(time.Hour) {
		t.Fatal("恢复丢失了倍率或快进时长")
	}
	if err := control.SetRate(500); err != nil {
		t.Fatal(err)
	}
	slow := control.state.Load()
	if slow.game != resumed.at(slow.real) || game.Rate() != 500 {
		t.Fatal("切换倍率时游戏时间不连续")
	}
}

func TestSharedReadOnlyClock(t *testing.T) {
	game, control := NewPaused(time.Unix(0, 0))
	node := di.NewNode()
	player, world := node.Service("player"), node.Service("world")
	if err := node.Add(di.Supply(game)); err != nil {
		t.Fatal(err)
	}
	if err := node.Build(); err != nil {
		t.Fatal(err)
	}
	defer node.Close()
	if err := control.Advance(time.Hour); err != nil {
		t.Fatal(err)
	}
	for _, scope := range []*di.Container{player, world} {
		shared, err := di.Resolve[GameClock](scope)
		if err != nil || shared.Unix() != 3600 {
			t.Fatal("服务未共享游戏时间", err)
		}
		if _, ok := shared.(interface{ Pause() }); ok {
			t.Fatal("读取接口泄露了调时权限")
		}
		if _, err := di.Resolve[*Controller](scope); err == nil {
			t.Fatal("服务不应解析到管理入口")
		}
	}
}

func TestConcurrentChanges(t *testing.T) {
	game, control := NewPaused(time.Unix(0, 0))
	var wg sync.WaitGroup
	for range 4 {
		wg.Add(2)
		go func() {
			defer wg.Done()
			last := game.Now()
			for range 5000 {
				now := game.Now()
				if now.Before(last) {
					t.Errorf("时间从 %v 回退到 %v", last, now)
					return
				}
				last = now
			}
		}()
		go func() {
			defer wg.Done()
			for range 250 {
				_ = control.SetRate(MaxRate)
				control.Pause()
				_ = control.Advance(time.Second)
				control.Resume()
			}
		}()
	}
	wg.Wait()
	if game.Unix() < 1000 {
		t.Fatal("并发快进丢失了调整")
	}
}

func BenchmarkGameClock(b *testing.B) {
	game, control := New()
	for _, rate := range []int64{NormalRate, 10000, 0} {
		if err := control.SetRate(rate); err != nil {
			b.Fatal(err)
		}
		name := map[int64]string{NormalRate: "1x", 10000: "10x", 0: "Paused"}[rate]
		b.Run(name, func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				_ = game.Now()
			}
		})
	}
}
