package actor_test

import (
	"context"
	"errors"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mimis-s/mote/framework/actor"
	"github.com/mimis-s/mote/framework/router"
)

// 每个兄弟调用都经过成员查找、重入校验、调用帧切换和实际的业务方法。
func tenCalls(c actor.Context) (int64, error) {
	var total int64
	for range 10 {
		n, err := inventory.consume(c, 1)
		if err != nil {
			return 0, err
		}
		total = n
	}
	return total, nil
}

func BenchmarkDirect(b *testing.B) {
	var target bag
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_, _ = target.consume(actor.Context{}, 1)
	}
	if target.total != int64(b.N) {
		b.Fatal(target.total)
	}
}

func (b *bag) inspect(c actor.Context, n int64) (int64, error) {
	if c.Self() != inventory.Ref() || c.Caller() != playerRef || c.Origin() != gateway || c.RequestID() != 10 {
		return 0, errors.New("调用身份异常")
	}
	return b.consume(c, n)
}

type bagHandler interface {
	consume(actor.Context, int64) (int64, error)
}

func invokeBag(c actor.Context) error {
	_, _, err := actor.Invoke(c, inventory.Ref(), router.Request{Method: "/mote.cluster.v1.BagActor/Consume"}, int64(1), bagHandler.consume, nil)
	return err
}

func BenchmarkSameGroup(b *testing.B) {
	req, first := deepRequest(actor.MaxDepth)
	cases := []struct {
		name   string                    // 压测场景。
		invoke func(actor.Context) error // 每轮执行一次完整场景。
	}{
		{"Bag", func(c actor.Context) error { _, err := inventory.consume(c, 1); return err }},
		{"Invoke", invokeBag},
		{"BagWithIdentity", func(c actor.Context) error {
			_, err := actor.Call(c, inventory.Ref(), (*bag).inspect, int64(1))
			return err
		}},
		{"HeroBag", func(c actor.Context) error { _, err := actor.Call(c, heroRef, (*hero).upgrade, int64(1)); return err }},
		{"Sibling10", func(c actor.Context) error { _, err := tenCalls(c); return err }},
		{"Depth16", func(c actor.Context) error { _, err := actor.Call(c, first, (*link).step, 1); return err }},
		{"RejectReentry", func(c actor.Context) error {
			_, err := actor.Call(c, playerRef, (*bag).consume, int64(1))
			if err != actor.ErrReentrant {
				return errors.New("没有拒绝重入")
			}
			return nil
		}},
	}
	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			err := actor.Run(context.Background(), req, func(c actor.Context) error {
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					if err := tc.invoke(c); err != nil {
						return err
					}
				}
				b.StopTimer()
				return nil
			})
			if err != nil {
				b.Fatal(err)
			}
		})
	}
}

func (b *bag) withID(c actor.Context, n int64) (int64, error) {
	id, err := c.CallID()
	if err != nil {
		return 0, err
	}
	return b.consume(c, (id&1)+n)
}

func BenchmarkRequest(b *testing.B) {
	for _, name := range []string{"KnownRequestID", "NewRequestID", "NewRequestAndCallID"} {
		b.Run(name, func(b *testing.B) {
			req := playerRequest()
			if name != "KnownRequestID" {
				startUID(b)
				req.RequestID = 0
			}
			handler := func(c actor.Context) error {
				if name == "NewRequestAndCallID" {
					_, err := actor.Call(c, inventory.Ref(), (*bag).withID, int64(1))
					return err
				}
				_, err := inventory.consume(c, 1)
				return err
			}
			if err := actor.Run(context.Background(), req, handler); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if err := actor.Run(context.Background(), req, handler); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// 每个并发工作协程拥有独立的玩家状态，单次请求同步调用十次背包。
func BenchmarkParallelPlayers(b *testing.B) {
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		req := playerRequest()
		for pb.Next() {
			if err := actor.Run(context.Background(), req, func(c actor.Context) error {
				_, err := tenCalls(c)
				return err
			}); err != nil {
				b.Error(err)
				return
			}
		}
	})
}

func TestSameGroupAllocs(t *testing.T) {
	req, first := deepRequest(actor.MaxDepth)
	if err := actor.Run(context.Background(), req, func(c actor.Context) error {
		allocs := testing.AllocsPerRun(1000, func() {
			if err := invokeBag(c); err != nil {
				t.Fatal(err)
			}
			if _, err := actor.Call(c, heroRef, (*hero).upgrade, int64(1)); err != nil {
				t.Fatal(err)
			}
			if _, err := tenCalls(c); err != nil {
				t.Fatal(err)
			}
			if _, err := actor.Call(c, first, (*link).step, 1); err != nil {
				t.Fatal(err)
			}
		})
		if allocs != 0 {
			t.Fatalf("同组调用平均分配 %.2f 次", allocs)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

// 使用独立进程单跑该测试，检查整数平均值可能掩盖的低频分配。
func TestAllocationTotals(t *testing.T) {
	if testing.Short() {
		t.Skip("跳过累计分配统计")
	}
	const count = 100000
	req := playerRequest()
	invoke := func(c actor.Context) error {
		_, err := tenCalls(c)
		return err
	}
	measure := func(name string, fn func() error) {
		t.Helper()
		if err := fn(); err != nil {
			t.Fatal(err)
		}
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		for range count {
			if err := fn(); err != nil {
				t.Fatal(err)
			}
		}
		runtime.ReadMemStats(&after)
		t.Logf("%s，共 %d 次组内调用，累计分配 %d 次、%d 字节", name, count*10, after.Mallocs-before.Mallocs, after.TotalAlloc-before.TotalAlloc)
	}
	if err := actor.Run(context.Background(), req, func(c actor.Context) error {
		measure("同一根请求", func() error { return invoke(c) })
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	measure("每十次重新进入根请求", func() error { return actor.Run(context.Background(), req, invoke) })
	if req.Members[inventory.Ref()].(*bag).total != 2*(count+1)*10 {
		t.Fatal("调用数量不一致")
	}
}

// 用真实的三个执行组模拟一次公会操作。每个会话独享英雄和背包，多个会话共享公会。
type mmoGuild struct {
	key     actor.Ref             // 公会身份。
	group   *actor.ExecutionGroup // 公会串行执行组。
	applied int64                 // 只在公会组内累加的成功次数。
}

func (g *mmoGuild) apply(actor.Context) error {
	g.applied++
	return nil
}

type mmoSession struct {
	edge   *actor.ExecutionGroup // 会话邮箱。
	player *actor.ExecutionGroup // 直接执行的玩家组。
	req    actor.Request         // 网关已验证的入口。
	self   actor.Ref             // 玩家身份。
	hero   actor.Ref             // 同组英雄。
	bag    *bag                  // 同组背包，用于核对实际执行次数。
	guild  *mmoGuild             // 本次请求访问的公会。
}

func session(t testing.TB, id int64, edge, player *actor.Limiter, guild *mmoGuild) *mmoSession {
	t.Helper()
	gatewayKey := actor.Ref{Kind: gateway.Kind, ID: id}
	s := &mmoSession{
		self: actor.Ref{Kind: playerRef.Kind, ID: id}, hero: actor.Ref{Kind: heroRef.Kind, ID: id},
		bag: new(bag), guild: guild,
		req: actor.Request{Self: gatewayKey, Origin: gatewayKey, RequestID: id},
	}
	b := bagRef{actor.TypedRef[bagKind](id)}
	s.edge = group(t, edge, actor.GroupConfig{Key: gatewayKey, Role: actor.Gateway})
	s.player = group(t, player, actor.GroupConfig{Key: s.self, Role: actor.Player, Members: map[actor.Ref]any{
		b.Ref(): s.bag, s.hero: &hero{bag: b},
	}})
	return s
}

func (s *mmoSession) upgrade(c actor.Context) error {
	_, err := actor.Call(c, s.hero, (*hero).upgrade, int64(1))
	return err
}

func (s *mmoSession) play(c actor.Context) error {
	if err := s.guild.group.Call(c, s.guild.key, s.guild.apply); err != nil {
		return err
	}
	return s.upgrade(c)
}

func (s *mmoSession) forward(c actor.Context) error { return s.player.Call(c, s.self, s.play) }

func (s *mmoSession) send() error {
	s.req.RequestID++
	return s.edge.Run(context.Background(), s.req, s.forward)
}

func BenchmarkMMO(b *testing.B) {
	b.Run("DirectHeroBag", func(b *testing.B) {
		s := session(b, 1, limiter(b, 1, 1), limiter(b, 1, 1), nil)
		req := request(s.self)
		handle := s.upgrade
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			req.RequestID++
			if err := s.player.Run(context.Background(), req, handle); err != nil {
				b.Fatal(err)
			}
		}
		if s.bag.total != int64(b.N) {
			b.Fatal(s.bag.total)
		}
	})
	for _, hot := range []bool{false, true} {
		name := "IndependentGuilds"
		if hot {
			name = "HotGuild"
		}
		b.Run(name, func(b *testing.B) {
			edge, player, public := limiter(b, 4096, 4096), limiter(b, 4096, 4096), limiter(b, 4096, 4096)
			newGuild := func(id int64) *mmoGuild {
				key := actor.Ref{Kind: guildRef.Kind, ID: id}
				return &mmoGuild{key: key, group: group(b, public, actor.GroupConfig{Key: key, Role: actor.Public, Capacity: 4096})}
			}
			shared := newGuild(1)
			var ids atomic.Int64
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				id := ids.Add(1)
				g := shared
				if !hot {
					g = newGuild(id)
				}
				s := session(b, id, edge, player, g)
				var n int64
				for pb.Next() {
					if err := s.send(); err != nil {
						b.Error(err)
						return
					}
					n++
				}
				if s.bag.total != n || (!hot && g.applied != n) {
					b.Error("实际执行次数异常")
				}
			})
			if hot && shared.applied != int64(b.N) {
				b.Fatal(shared.applied)
			}
		})
	}
}

// 固定阻塞两个公会，先填满队列再施压，使两种拒绝原因和恢复后的执行次数可重复核对。
func TestMMOBackpressure(t *testing.T) {
	if testing.Short() {
		t.Skip("跳过持续过载压测")
	}
	const workers, rounds, capPerGuild = 64, 1024, 8
	edge, player, public := limiter(t, 128, 128), limiter(t, 128, 128), limiter(t, 2, 64)
	var guilds [8]*mmoGuild
	var releases []func()
	var done []<-chan error
	var accepted []*mmoSession
	for i := range guilds {
		key := actor.Ref{Kind: guildRef.Kind, ID: int64(i + 1)}
		g := group(t, public, actor.GroupConfig{Key: key, Role: actor.Public, Capacity: capPerGuild + 1, Reserve: 1})
		guilds[i] = &mmoGuild{key: key, group: g}
		if i >= 2 {
			continue
		}
		stop, first := hold(t, func(fn func(actor.Context) error) error { return g.Run(context.Background(), request(key), fn) })
		releases = append(releases, stop)
		done = append(done, first)
		for j := range capPerGuild {
			s := session(t, int64(1+i*capPerGuild+j), edge, player, guilds[i])
			accepted = append(accepted, s)
			done = append(done, async(s.send))
		}
		waitPending(t, g, capPerGuild)
	}
	var clients [workers]*mmoSession
	for i := range clients {
		clients[i] = session(t, int64(i+100), edge, player, guilds[i%len(guilds)])
	}
	var wg sync.WaitGroup
	var busy, full, unexpected atomic.Int64
	start := time.Now()
	for _, s := range clients {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var b, f int64
			for range rounds {
				switch s.send() {
				case actor.ErrBusy:
					b++
				case actor.ErrMailboxFull:
					f++
				default:
					unexpected.Add(1)
				}
			}
			busy.Add(b)
			full.Add(f)
		}()
	}
	wg.Wait()
	elapsed := time.Since(start)
	stats := public.Stats()
	wantFull := int64(workers * rounds / 4)
	if full.Load() != wantFull || busy.Load() != 3*wantFull || unexpected.Load() != 0 || stats.Active != 2 || stats.Pending != 16 || stats.Rejected != uint64(busy.Load()) {
		t.Fatalf("队满 %d，额度拒绝 %d，意外 %d，%+v", full.Load(), busy.Load(), unexpected.Load(), stats)
	}
	for _, g := range guilds {
		if g.applied != 0 {
			t.Fatal("被拒绝的请求产生副作用")
		}
	}
	for _, stop := range releases {
		stop()
	}
	for _, ch := range done {
		result(t, ch, nil)
	}
	for _, s := range accepted {
		if s.bag.total != 1 {
			t.Fatal("已接收请求未恰好执行一次")
		}
	}
	for _, s := range clients {
		if s.bag.total != 0 {
			t.Fatal("拒绝后仍执行了背包操作")
		}
		if err := s.send(); err != nil || s.bag.total != 1 {
			t.Fatal("未恢复", err)
		}
	}
	var total int64
	for _, g := range guilds {
		total += g.applied
		if s := g.group.Stats(); s.Running || s.PeakPending > capPerGuild || s.Accepted != s.Finished {
			t.Fatal(s)
		}
	}
	if total != int64(len(accepted)+len(clients)) {
		t.Fatal(total)
	}
	for _, l := range []*actor.Limiter{edge, player, public} {
		if s := l.Stats(); s.Active != 0 || s.Pending != 0 || s.Reserved != 0 {
			t.Fatal(s)
		}
	}
	t.Logf("过载请求 %d，邮箱已满 %d，额度不足 %d，积压 %d，耗时 %v，每秒拒绝 %.0f 次，排空后已核对 %d 次业务成功", workers*rounds, full.Load(), busy.Load(), stats.Pending, elapsed, workers*rounds/elapsed.Seconds(), total)
}

// 活跃玩家连续请求，半数访问同一公会。统计实际延迟，拒绝后不重试。
func TestMMOMixed(t *testing.T) {
	if testing.Short() {
		t.Skip("跳过混合负载压测")
	}
	const workers, rounds = 128, 4096
	edge, player, public := limiter(t, workers, workers), limiter(t, workers, workers), limiter(t, 4, 64)
	var guilds [8]*mmoGuild
	for i := range guilds {
		key := actor.Ref{Kind: guildRef.Kind, ID: int64(i + 1)}
		guilds[i] = &mmoGuild{key: key, group: group(t, public, actor.GroupConfig{Key: key, Role: actor.Public, Capacity: 9, Reserve: 1})}
	}
	type sample struct {
		latency []time.Duration // 每条成功命令的端到端耗时。
		busy    int             // 服务并发额度不足。
		full    int             // 单公会普通等待位置耗尽。
	}
	var samples [workers]sample
	var sessions [workers]*mmoSession
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := range workers {
		n := 0
		if i >= workers/2 {
			n = 1 + i%(len(guilds)-1)
		}
		s := session(t, int64(i+1), edge, player, guilds[n])
		sessions[i] = s
		wg.Add(1)
		go func() {
			defer wg.Done()
			v := sample{latency: make([]time.Duration, 0, rounds)}
			<-start
			for range rounds {
				begin := time.Now()
				switch err := s.send(); err {
				case nil:
					v.latency = append(v.latency, time.Since(begin))
				case actor.ErrMailboxFull:
					v.full++
				case actor.ErrBusy:
					v.busy++
				default:
					t.Error(err)
					return
				}
			}
			samples[i] = v
		}()
	}
	begin := time.Now()
	close(start)
	wg.Wait()
	elapsed := time.Since(begin)
	latency := make([]time.Duration, 0, workers*rounds)
	full, busy, peak := 0, 0, 0
	for i, v := range samples {
		if sessions[i].bag.total != int64(len(v.latency)) {
			t.Fatal("背包次数不一致", i)
		}
		latency = append(latency, v.latency...)
		full += v.full
		busy += v.busy
	}
	var applied int64
	for _, g := range guilds {
		applied += g.applied
		s := g.group.Stats()
		peak = max(peak, s.PeakPending)
		if s.Running || s.Pending != 0 || s.Accepted != s.Finished {
			t.Fatal(s)
		}
	}
	n := len(latency)
	if n == 0 || applied != int64(n) || n+full+busy != workers*rounds || peak > 8 || public.Stats().Rejected != uint64(busy) {
		t.Fatal(applied, n, full, busy, peak, public.Stats())
	}
	slices.Sort(latency)
	t.Logf("请求 %d，成功 %d，队满 %d，额度不足 %d，最大积压 %d，成功吞吐 %.0f 次/秒，成功 P99 %v", workers*rounds, n, full, busy, peak, float64(n)/elapsed.Seconds(), latency[(99*n+99)/100-1])
}
