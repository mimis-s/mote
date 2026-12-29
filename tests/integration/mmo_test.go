package integration

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	pb "github.com/mimis-s/mote/cmd/protoc-gen-mote/testdata/bagpb"
	"github.com/mimis-s/mote/framework/actor"
	"github.com/mimis-s/mote/framework/app"
	"github.com/mimis-s/mote/framework/clock"
	"github.com/mimis-s/mote/framework/config"
	"github.com/mimis-s/mote/framework/di"
	"github.com/mimis-s/mote/framework/event"
	"github.com/mimis-s/mote/framework/logger"
	"github.com/mimis-s/mote/framework/registry"
	"github.com/mimis-s/mote/framework/router"
	"github.com/mimis-s/mote/framework/transport/mq"
	"github.com/mimis-s/mote/framework/transport/rpc"
	"github.com/mimis-s/mote/framework/transport/rpc/wire"
	"github.com/mimis-s/mote/internal/testkit"
	"github.com/mimis-s/mote/plugins/management"
	"github.com/mimis-s/mote/plugins/oteltracing"
	"github.com/mimis-s/mote/plugins/prommetrics"
	profile "github.com/mimis-s/mote/tests/integration/testdata/payloadpb"
	"github.com/redis/go-redis/v9"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// 只在显式启用时运行。计时不含启动、玩家激活、分位数排序和进程间采样。
const players = 4096

// 每个工作协程独占计时器。Windows 使用高精度计数器，避免短请求被记成零。
var newMeter = func() func() time.Duration {
	base := time.Now()
	return func() time.Duration { return time.Since(base) }
}

type loadState struct {
	up       atomic.Uint64      // gRPC 服务端累计接收字节。
	down     atomic.Uint64      // gRPC 服务端累计发送字节。
	release  chan struct{}      // 人为暂停公会处理，直到积压达到上限。
	applied  atomic.Int64       // 成功修改背包的请求数。
	received atomic.Int64       // 审计 Actor 收到的可靠事件数。
	seen     map[int64]struct{} // TPS 专用，按事件编号去重，由唯一的审计 Actor 串行访问。
}
type loadDeps struct {
	Runtime *actor.Runtime  // 调用同节点公共服务。
	Game    clock.GameClock // 每次处理读取一次游戏时间。
	Log     *logger.Logger  // 结算时记录异步日志。
	State   *loadState      // 计数与背压控制。
}
type loadBag struct {
	deps *loadDeps // 由工厂装配的依赖。
	used int64     // 当前玩家累计消耗。
}
type hero struct{}

func (*hero) cost(_ actor.Context, count int64) (int64, error) { return count, nil }

type activity struct {
	times int64 // 每个池实例串行计数。
}

func visit(v any, _ actor.Context) error { v.(*activity).times++; return nil }
func hold(v any, c actor.Context) error {
	// 混合负载让八个公会各处理一毫秒业务，观察竞争中的实际拒绝比例。
	if c.Self().ID >= 8 {
		time.Sleep(time.Millisecond)
		return nil
	}
	select {
	case <-v.(*loadState).release:
		return nil
	case <-c.Done():
		return c.Err()
	}
}
func (b *loadBag) ConsumeItem(c actor.Context, in *pb.ConsumeRequest) (*pb.ConsumeResponse, error) {
	id := c.Self().ID
	cost, err := actor.Call(c, actor.Ref{Kind: "Hero", ID: id}, (*hero).cost, in.Count)
	if err != nil {
		return nil, err
	}
	if in.Count >= 3 {
		err = b.deps.Runtime.Call(c, actor.Ref{Kind: "Guild", ID: in.Count - 2}, hold)
	} else {
		err = b.deps.Runtime.Call(c, actor.Ref{Kind: "Activity", ID: 1}, visit)
	}
	if err != nil {
		return nil, err
	}
	now := b.deps.Game.UnixMilli()
	b.used += cost
	b.deps.State.applied.Add(1)
	if in.Count == 2 {
		b.deps.Log.InfoContext(c, "道具结算", "player", id, "time", now)
		err = mq.PublishGlobal(c, consumed{Remaining: b.used, PID: os.Getpid()})
	}
	return &pb.ConsumeResponse{Remaining: b.used}, err
}
func (s *loadState) record(c actor.Context, _ consumed) error {
	if event.ID(c) <= 0 {
		return errors.New("缺少事件编号")
	}
	if s.seen != nil {
		id := event.ID(c)
		if _, ok := s.seen[id]; ok {
			return nil
		}
		s.seen[id] = struct{}{}
	}
	s.received.Add(1)
	return nil
}

type loadNode struct {
	rt    *actor.Runtime // 当前节点的执行入口。
	state *loadState     // 业务计数。
	scope *di.Container  // 用于获取本机共享依赖。
}

type loadGuild struct {
	*service // 仅公会使用小额度，方便确定性地验证背压。
}

func (g loadGuild) Register(c *di.Container) error {
	lim, err := actor.NewLimiter(actor.Limits{Concurrency: 2, Control: 1, Pending: 16})
	if err != nil {
		return err
	}
	return c.Add(di.Supply(lim))
}

func startLoad(t *testing.T, ctx context.Context, mode app.Mode, url, addr string, peer bool) *loadNode {
	t.Helper()
	state := &loadState{release: make(chan struct{})}
	if os.Getenv("MOTE_LOAD") == "tps" && !peer {
		state.seen = make(map[int64]struct{})
	}
	gate := &service{name: "gateway", def: actor.Definition{Role: actor.Gateway, Members: []actor.Member{
		actor.Factory("Session", func(context.Context, int64, *struct{}) (*struct{}, error) { return &struct{}{}, nil }),
	}}}
	player := &service{name: "player", def: actor.Definition{Role: actor.Player, Members: []actor.Member{
		pb.BagFactory(func(_ context.Context, _ int64, d *loadDeps) (*loadBag, error) { return &loadBag{deps: d}, nil }),
		actor.Factory("Hero", func(context.Context, int64, *struct{}) (*hero, error) { return &hero{}, nil }),
	}}}
	payloadMode := os.Getenv("MOTE_LOAD") == "payload"
	if payloadMode {
		player.def.Members = append(player.def.Members, profile.ProfileFactory(func(_ context.Context, _ int64, d *loadDeps) (*loadBag, error) { return &loadBag{deps: d}, nil }))
	}
	pool := &service{name: "activity", def: actor.Definition{Role: actor.Public, Strategy: actor.Spread, PoolSize: 32, Members: []actor.Member{
		actor.Factory("Activity", func(context.Context, int64, *struct{}) (*activity, error) { return &activity{}, nil }),
	}}}
	shared := func(context.Context, int64, *struct{}) (*loadState, error) { return state, nil }
	guild := loadGuild{&service{name: "guild", def: actor.Definition{Role: actor.Public, Capacity: 9, Reserve: 1, Members: []actor.Member{actor.Factory("Guild", shared)}}}}
	sink := &service{name: "audit", def: actor.Definition{Role: actor.Public, Members: []actor.Member{actor.Factory("Audit", shared, actor.On((*loadState).record))}}}
	dir := t.TempDir()
	path := filepath.Join(dir, "node.yaml")
	must(t, os.WriteFile(path, []byte("logger: {format: json, async: true}\n"), 0600))
	b, err := app.NewBuilderFromArgs([]string{"--config", path})
	must(t, err)
	b.WithMode(mode).AddService(gate, player, pool, guild, sink).Add(di.Single[*actor.Runtime](), di.Supply(state),
		di.SingleProvide(config.Section[logger.Config]("logger")), di.SingleProvide(logger.Factory{Writer: io.Discard}))
	endpoint := "127.0.0.1:0"
	opts := actor.GRPCOptions{Role: func(context.Context) actor.Role { return actor.Gateway }, Authorize: func(_ context.Context, m string, c *wire.Call) error {
		if (m != pb.BagActor_ConsumeItem_FullMethodName && (!payloadMode || m != profile.ProfileActor_Inspect_FullMethodName)) || c.TargetId < 1 || c.TargetId > players {
			return actor.ErrForbidden
		}
		return nil
	}}
	if peer {
		b.WithServices("player", "activity", "guild")
		ln, err := net.Listen("tcp", endpoint)
		must(t, err)
		t.Cleanup(func() { _ = ln.Close() })
		if payloadMode {
			ln = countedListener{ln, state}
		}
		endpoint = ln.Addr().String()
		opts.Listen = func(*config.Live[rpc.Config]) (net.Listener, error) { return ln, nil }
	} else if mode == app.Cluster {
		b.WithServices("gateway", "audit")
	}
	registry.Register(b, registry.Config{Endpoint: endpoint, Redis: registry.RedisConfig{Addrs: []string{addr}}})
	router.Register(b)
	rpc.RegisterClientCache(b, rpc.Policy{Timeout: 20 * time.Second}, grpc.WithTransportCredentials(insecure.NewCredentials()))
	actor.RegisterGRPC(b, opts)
	mq.Register(b, mq.Config{URL: url, Replicas: 1, Workers: 4})
	if mode == app.Cluster {
		client := redis.NewClient(&redis.Options{Addr: addr})
		t.Cleanup(func() { _ = client.Close() })
		store, err := clock.NewRedisStore(client, "mmo")
		must(t, err)
		if !peer {
			must(t, store.Initialize(ctx))
		}
		shared, err := clock.NewCluster(store, clock.Options{})
		must(t, err)
		shared.Register(b)
	} else {
		game, _ := clock.New()
		b.Add(di.Supply(game))
	}
	management.Register(b, management.Config{Listen: "127.0.0.1:0"})
	// 七档对照测试可关闭观测插件，Gateway 和 Player 继承同一测试环境。
	if !payloadMode || os.Getenv("MOTE_LOAD_OBSERVE") != "0" {
		prommetrics.Register(b, prommetrics.Config{})
		ratio := 0.01
		oteltracing.Register(b, oteltracing.Config{TraceFile: filepath.Join(dir, "spans.jsonl"), SampleRatio: &ratio})
	}
	a, err := b.Build()
	must(t, err)
	t.Cleanup(func() { must(t, a.Stop(context.Background())) })
	must(t, a.Start(ctx))
	scope := gate.scope
	if peer {
		scope = player.scope
	}
	file := resolve[*config.Config](t, scope)
	// 测试临时目录删除前显式停止配置轮询，避免影响下一轮。
	t.Cleanup(func() { must(t, file.SetReloadInterval(0)) })
	return &loadNode{rt: resolve[*actor.Runtime](t, scope), state: state, scope: scope}
}

// 进程间只交换测量边界的累计值，避免将两次读取之间的分配重复计入。
type loadStats struct {
	Cycles  uint32 // Go GC 累计轮数。
	Pause   uint64 // GC 累计暂停纳秒。
	Up      uint64 // Gateway 到 Player 的连接累计字节数。
	Down    uint64 // Player 到 Gateway 的连接累计字节数。
	Bytes   uint64 // 进程累计分配字节。
	Objects uint64 // 累计分配对象。
	Heap    uint64 // 在用堆字节。
	Applied int64  // 背包提交数。
	Active  int64  // 公会执行数。
	Pending int64  // 公会排队数。
	Dropped uint64 // 丢弃的结算日志数。
}

func (n *loadNode) sample(cmd string) loadStats {
	if cmd == "release" {
		close(n.state.release)
	}
	if cmd == "gc" {
		runtime.GC()
	}
	var mem runtime.MemStats
	runtime.ReadMemStats(&mem)
	log, _ := di.Resolve[*logger.Logger](n.scope)
	s := loadStats{Cycles: mem.NumGC, Pause: mem.PauseTotalNs, Up: n.state.up.Load(), Down: n.state.down.Load(), Bytes: mem.TotalAlloc, Objects: mem.Mallocs, Heap: mem.HeapAlloc, Applied: n.state.applied.Load(), Dropped: log.Stats().DroppedInfo}
	n.rt.RangeLimits(func(name string, v actor.LimiterStats) {
		if name == "guild" {
			s.Active, s.Pending = v.Active, v.Pending
		}
	})
	return s
}

// 子进程与 Gateway 分开计量，标准输入、输出仅在各轮之间同步。
func TestMMOLoadPeer(t *testing.T) {
	addr := os.Getenv("MOTE_LOAD_REDIS")
	if addr == "" {
		t.Skip("仅供双进程压测调用")
	}
	runtime.GOMAXPROCS(8)
	if os.Getenv("MOTE_LOAD") == "payload" {
		calibrate(t)
	}
	node := startLoad(t, context.Background(), app.Cluster, os.Getenv("MOTE_LOAD_NATS"), addr, true)
	enc := json.NewEncoder(os.Stdout)
	var command string
	for {
		if _, err := fmt.Fscan(os.Stdin, &command); err != nil {
			return
		}
		must(t, enc.Encode(node.sample(command)))
		if command == "stop" {
			return
		}
	}
}

func playerSampler(t *testing.T, ctx context.Context, gate *loadNode, url, addr string) func(string) loadStats {
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestMMOLoadPeer$")
	cmd.Env = append(os.Environ(), "MOTE_LOAD_REDIS="+addr, "MOTE_LOAD_NATS="+url)
	cmd.Stderr = os.Stderr
	in, err := cmd.StdinPipe()
	must(t, err)
	out, err := cmd.StdoutPipe()
	must(t, err)
	must(t, cmd.Start())
	t.Cleanup(func() { _ = in.Close(); must(t, cmd.Wait()) })
	dec := json.NewDecoder(out)
	sample := func(command string) loadStats {
		t.Helper()
		_, err := fmt.Fprintln(in, command)
		must(t, err)
		var s loadStats
		must(t, dec.Decode(&s))
		return s
	}
	sample("ready")
	waitPlayer(t, ctx, resolve[*registry.Registry](t, gate.scope), 1)
	return sample
}

// 相同玩家始终只有一个在途请求。压测客户端复用入口回调，每条命令新建 Protobuf 请求。
func command(count int64) actor.Handler {
	return func(_ any, c actor.Context) error {
		res, err := pb.NewBagRef(c.Self().ID).ConsumeItem(c, &pb.ConsumeRequest{Count: count})
		if err == nil && res.Remaining <= 0 {
			return errors.New("无效的背包响应")
		}
		return err
	}
}
func request(ctx context.Context, rt *actor.Runtime, id int, h actor.Handler) error {
	ref := actor.Ref{Kind: "Session", ID: int64(id)}
	return rt.Run(ctx, actor.Request{Self: ref, Origin: ref}, h)
}

type loadRun struct {
	gate   *loadNode              // 入口节点。
	sample func(string) loadStats // 本地或跨进程 Player 统计。
	remote bool                   // 集群额外计入 Gateway 进程的分配。
}

func (r loadRun) measure(t *testing.T, ctx context.Context, name string, n, workers int, pressure bool) {
	t.Helper()
	lat := make([]time.Duration, n)
	cmds := [3]actor.Handler{command(3), command(4), command(5)}
	normal := command(1)
	if name == "settle" {
		normal = command(2)
	}
	mixed := name == "mixed"
	var hot [8]actor.Handler
	for i := range hot {
		hot[i] = command(int64(i + 10))
	}
	var full, busy atomic.Int64
	errs := make(chan error, workers)
	ready, done := new(sync.WaitGroup), new(sync.WaitGroup)
	ready.Add(workers)
	done.Add(workers)
	run := make(chan struct{})
	for w := 0; w < workers; w++ {
		go func() {
			defer done.Done()
			now := newMeter()
			ready.Done()
			<-run
			for i := w; i < n; i += workers {
				id, h := i%players+1, normal
				if pressure {
					id = 128 + w
					h = cmds[min(i%4, 2)]
				} else if mixed {
					// 一半玩家集中在同一公会，其余均分到另外七个公会。
					index := 0
					if id%2 == 0 {
						index = 1 + (id/2)%7
					}
					h = hot[index]
				}
				start := now()
				err := request(ctx, r.gate.rt, id, h)
				lat[i] = now() - start
				if err != nil {
					if (pressure || mixed) && errors.Is(err, actor.ErrMailboxFull) {
						full.Add(1)
						continue
					}
					if (pressure || mixed) && errors.Is(err, actor.ErrBusy) {
						busy.Add(1)
						continue
					}
					errs <- err
					return
				}
			}
		}()
	}
	ready.Wait()
	received := r.gate.state.received.Load()
	before := r.sample("read")
	var local loadStats
	if r.remote {
		local = r.gate.sample("read")
	}
	meter := newMeter()
	start := meter()
	close(run)
	done.Wait()
	elapsed := meter() - start
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	if name == "settle" {
		until := time.Now().Add(10 * time.Second)
		for r.gate.state.received.Load()-received < int64(n) && time.Now().Before(until) {
			time.Sleep(time.Millisecond)
		}
		if got := r.gate.state.received.Load() - received; got != int64(n) {
			t.Fatalf("可靠事件收到 %d，预期 %d", got, n)
		}
	}
	drained := meter() - start
	var gb, goj uint64
	if r.remote {
		s := r.gate.sample("read")
		gb, goj = s.Bytes-local.Bytes, s.Objects-local.Objects
	}
	after := r.sample("read")
	pb, po := after.Bytes-before.Bytes, after.Objects-before.Objects
	success := int64(n) - full.Load() - busy.Load()
	if after.Applied-before.Applied != success || after.Dropped != before.Dropped {
		t.Fatalf("业务计数或日志丢弃异常 %+v -> %+v", before, after)
	}
	if pressure && (full.Load() != int64(n/2) || busy.Load() != int64(n/2) || after.Pending != 16 || after.Active != 2) {
		t.Fatalf("背压异常 full=%d busy=%d %+v", full.Load(), busy.Load(), after)
	}
	if mixed && (success == 0 || full.Load()+busy.Load() == 0) {
		t.Fatal("混合负载未同时产生成功和拒绝")
	}
	slices.Sort(lat)
	us := func(percent int) float64 { return float64(lat[(n*percent+99)/100-1]) / 1000 }
	t.Logf("MMO %s w=%d n=%d ok=%d full=%d busy=%d rate=%.0f completed=%.0f p50=%.2f p95=%.2f p99=%.2f bytes=%.1f allocs=%.2f gateB=%.1f gateA=%.2f drain_ms=%.2f", name, workers, n, success, full.Load(), busy.Load(), float64(n)/elapsed.Seconds(), float64(success)/drained.Seconds(), us(50), us(95), us(99), float64(pb+gb)/float64(n), float64(po+goj)/float64(n), float64(gb)/float64(n), float64(goj)/float64(n), float64(drained-elapsed)/1e6)
}

func (r loadRun) saturation(t *testing.T, ctx context.Context, n int) {
	pending := make(chan error, 18)
	for i := 0; i < 18; i++ {
		go func() { pending <- request(ctx, r.gate.rt, i+1, command(int64(3+i%2))) }()
	}
	for end := time.Now().Add(5 * time.Second); ; {
		s := r.sample("read")
		if s.Active == 2 && s.Pending == 16 {
			break
		}
		if time.Now().After(end) {
			t.Fatalf("未建立积压 %+v", s)
		}
		time.Sleep(time.Millisecond)
	}
	released := false
	defer func() {
		if !released {
			r.sample("release")
		}
	}()
	before := r.sample("read")
	r.measure(t, ctx, "reject", n, 64, true)
	now := newMeter()
	start := now()
	r.sample("release")
	released = true
	for range 18 {
		must(t, <-pending)
	}
	drain := now() - start
	for i := 0; i < 64; i++ {
		must(t, request(ctx, r.gate.rt, 128+i, command(int64(3+i%3))))
	}
	after := r.sample("read")
	if after.Applied-before.Applied != 82 || after.Active != 0 || after.Pending != 0 {
		t.Fatalf("恢复失败 %+v", after)
	}
	t.Logf("MMO recovery drain_us=%.2f accepted=18 recovered=64 active=0 pending=0", float64(drain)/1000)
}

// tps 在固定时间内循环请求。停止发压后等待在途调用返回，结算还要等待审计事件全部处理。
func (r loadRun) tps(t *testing.T, ctx context.Context, workers int, settle bool) {
	t.Helper()
	duration, h, name := 5*time.Second, command(1), "normal"
	if settle {
		duration, h, name = 2*time.Second, command(2), "settle"
	}
	var ready, done sync.WaitGroup
	ready.Add(workers)
	done.Add(workers)
	start := make(chan struct{})
	var stop atomic.Bool
	var successes, rejections atomic.Int64
	errs := make(chan error, workers)
	for w := 0; w < workers; w++ {
		go func() {
			defer done.Done()
			var ok, rejected int64
			ready.Done()
			<-start
			for i := w; !stop.Load(); i += workers {
				err := request(ctx, r.gate.rt, i%players+1, h)
				switch {
				case err == nil:
					ok++
				case errors.Is(err, actor.ErrBusy):
					rejected++
				default:
					errs <- err
					return
				}
			}
			successes.Add(ok)
			rejections.Add(rejected)
		}()
	}
	ready.Wait()
	before := r.sample("read")
	received := r.gate.state.received.Load()
	meter := newMeter()
	begin := meter()
	timer := time.AfterFunc(duration, func() { stop.Store(true) })
	defer timer.Stop()
	close(start)
	done.Wait()
	returned := meter() - begin
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	count := successes.Load()
	if count == 0 {
		t.Fatal("没有成功事务")
	}
	pending := int64(0)
	if settle {
		pending = count - (r.gate.state.received.Load() - received)
		timeout := time.Now().Add(time.Minute)
		for r.gate.state.received.Load()-received < count {
			if ctx.Err() != nil || time.Now().After(timeout) {
				t.Fatalf("审计等待超时，收到 %d，预期 %d", r.gate.state.received.Load()-received, count)
			}
			time.Sleep(time.Millisecond)
		}
		if r.gate.state.received.Load()-received != count {
			t.Fatal("审计事件数量异常")
		}
	}
	elapsed := meter() - begin
	after := r.sample("read")
	if after.Applied-before.Applied != count || after.Dropped != before.Dropped {
		t.Fatal("提交数不符或日志有丢弃")
	}
	t.Logf("TPS %s workers=%d ok=%d refused=%d response_s=%.3f total_s=%.3f pending=%d returned=%.0f completed=%.0f", name, workers, count, rejections.Load(), returned.Seconds(), elapsed.Seconds(), pending, float64(count)/returned.Seconds(), float64(count)/elapsed.Seconds())
}

func TestMMOLoad(t *testing.T) {
	tps := os.Getenv("MOTE_LOAD") == "tps"
	if !tps && os.Getenv("MOTE_LOAD") != "1" {
		t.Skip("设置 MOTE_LOAD=1 运行双模式压测")
	}
	now := newMeter()
	if alloc := testing.AllocsPerRun(1000, func() { now() }); alloc != 0 {
		t.Fatalf("计时器发生堆分配 %v", alloc)
	}
	for _, mode := range []app.Mode{app.Standalone, app.Cluster} {
		t.Run(string(mode), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
			t.Cleanup(cancel)
			remote := mode == app.Cluster
			cpu, n := 16, 262144
			if remote {
				cpu, n = 8, 32768
			}
			prev := runtime.GOMAXPROCS(cpu)
			t.Cleanup(func() { runtime.GOMAXPROCS(prev) })
			url, addr := testkit.NATS(t), miniredis.RunT(t).Addr()
			gate := startLoad(t, ctx, mode, url, addr, false)
			r := loadRun{gate: gate, sample: gate.sample, remote: remote}
			if remote {
				r.sample = playerSampler(t, ctx, gate, url, addr)
			}
			heap := func() int64 {
				h := r.sample("gc").Heap
				if remote {
					h += gate.sample("gc").Heap
				}
				return int64(h)
			}
			base := heap()
			r.measure(t, ctx, "warm", players, 64, false)
			live := heap()
			t.Logf("MMO heap players=%d base=%d live=%d delta_per_player=%.1f", players, base, live, float64(live-base)/players)
			r.measure(t, ctx, "settle", 256, 16, false)
			if tps {
				for round := 0; round < 3; round++ {
					// 轮换并发档位，减小固定执行顺序对结果的影响。
					for i := 0; i < 3; i++ {
						r.tps(t, ctx, []int{16, 64, 128}[(i+round)%3], false)
					}
					r.tps(t, ctx, 64, true)
				}
				if remote {
					r.sample("stop")
				}
				return
			}
			for _, w := range []int{16, 64, 128} {
				r.measure(t, ctx, "normal", n, w, false)
			}
			r.measure(t, ctx, "settle", 8192, 64, false)
			r.saturation(t, ctx, 4096)
			r.measure(t, ctx, "mixed", n/2, 128, false)
			if remote {
				r.sample("stop")
			}
		})
	}
}
