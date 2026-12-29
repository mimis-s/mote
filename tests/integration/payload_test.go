package integration

import (
	"cmp"
	"context"
	"errors"
	"math/bits"
	"net"
	"os"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/mimis-s/mote/framework/actor"
	"github.com/mimis-s/mote/framework/app"
	"github.com/mimis-s/mote/internal/testkit"
	pb "github.com/mimis-s/mote/tests/integration/testdata/payloadpb"
	"google.golang.org/protobuf/proto"
)

// 各档共享同一套协议。只在预校准时测量编码长度，计时阶段逐次新建对象。
type payload struct {
	name         string // 业务场景。
	requestSize  int    // 序列化请求字节数。
	responseSize int    // 序列化响应字节数。
	view         uint32 // 服务端按此编号构造返回值。
	actions      int    // 批量操作数量。
	items        int    // 背包物品数。
	heroes       int    // 携带装备与属性的英雄数。
	units        int    // 战斗单位数。
	device       string // 设备标识。
	notice       string // 附加提示文本。
}

var tiers = []payload{
	{name: "light", requestSize: 32, responseSize: 128},
	{name: "normal", requestSize: 128, responseSize: 512},
	{name: "bag", requestSize: 256, responseSize: 2 << 10},
	{name: "hero", requestSize: 512, responseSize: 4 << 10, heroes: 11},
	{name: "battle", requestSize: 1 << 10, responseSize: 16 << 10, heroes: 5, units: 320},
	{name: "login", requestSize: 1 << 10, responseSize: 64 << 10, heroes: 80, units: 100},
	{name: "snapshot", requestSize: 4 << 10, responseSize: 256 << 10, heroes: 128, units: 4800},
}

func (p *payload) input(id int64) *pb.InspectRequest {
	in := &pb.InspectRequest{PlayerId: uint64(id), View: p.view, Client: "web-7", Device: p.device}
	if p.requestSize > 32 {
		in.Cursors = map[string]int64{"bag": 55678, "hero": 4201, "map": 3891}
	}
	in.Actions = make([]*pb.Action, p.actions)
	for i := range in.Actions {
		in.Actions[i] = &pb.Action{Target: uint64(i) + 1, Skill: 3001, Positions: []int32{-524, 1234, 245, -161}}
	}
	return in
}
func equipment(id uint64) *pb.Item {
	return &pb.Item{Id: id, TemplateId: 10010, Count: 10, Name: "玄铁护腕", Gems: []uint32{1001, 1002, 1003}}
}
func (p *payload) output(id int64, now int64) *pb.Snapshot {
	out := &pb.Snapshot{PlayerId: uint64(id), Nickname: "风行者", ServerTime: uint64(now), Notice: p.notice,
		Attributes: map[string]int64{"level": 67, "gold": 880122, "hp": 18500},
		Bag:        make([]*pb.Item, p.items), Heroes: make([]*pb.Hero, p.heroes), Units: make([]*pb.Unit, p.units)}
	for i := range out.Bag {
		out.Bag[i] = equipment(uint64(i + 1))
	}
	for i := range out.Heroes {
		h := &pb.Hero{Id: uint64(i + 1), Name: "守卫队长", Attributes: map[string]int64{"hp": 14500, "attack": 1830, "speed": 257, "armor": 411}, Equipment: make([]*pb.Item, 5)}
		for j := range h.Equipment {
			h.Equipment[j] = equipment(uint64(100000 + 5*i + j))
		}
		out.Heroes[i] = h
	}
	for i := range out.Units {
		out.Units[i] = &pb.Unit{Id: uint64(i + 1), X: int32(100 + i), Y: -381, Hp: 22380, Buffs: []uint32{221, 322, 411}, Name: "森林守卫"}
	}
	return out
}

// 只将不足一条操作或物品的余量用于文本，不使用大块占位字节。
func calibrate(t *testing.T) {
	t.Helper()
	for i := range tiers {
		p := &tiers[i]
		p.view = uint32(i + 1)
		p.actions, p.items, p.device, p.notice = 0, 0, "", ""
		base := proto.Size(p.input(1))
		p.actions = 1
		step := proto.Size(p.input(1)) - base
		p.actions = (p.requestSize - base - 4) / step
		p.device = strings.Repeat("d", p.requestSize-base-p.actions*step-2)
		base = proto.Size(p.output(1, 1))
		p.items = 1
		step = proto.Size(p.output(1, 1)) - base
		if base+4 > p.responseSize {
			t.Fatalf("%s 响应基础结构超出目标 %d", p.name, base)
		}
		p.items = (p.responseSize - base - 4) / step
		p.notice = strings.Repeat("!", p.responseSize-base-p.items*step-2)
		for _, id := range []int64{1, players} {
			for _, test := range []struct {
				msg  proto.Message // 实际生成的消息。
				size int           // 目标字节数。
			}{{p.input(id), p.requestSize}, {p.output(id, time.Now().UnixMilli()), p.responseSize}} {
				encoded, err := proto.Marshal(test.msg)
				must(t, err)
				decoded := test.msg.ProtoReflect().New().Interface()
				must(t, proto.Unmarshal(encoded, decoded))
				if len(encoded) != test.size || !proto.Equal(test.msg, decoded) {
					t.Fatalf("%s 编解码校验失败，得到 %d 字节，期望 %d", p.name, len(encoded), test.size)
				}
			}
		}
		t.Logf("size %s %d/%d actions=%d items=%d heroes=%d units=%d", p.name, p.requestSize, p.responseSize, p.actions, p.items, p.heroes, p.units)
	}
}

func TestPayloadSizes(t *testing.T) { calibrate(t) }

func (b *loadBag) Inspect(c actor.Context, in *pb.InspectRequest) (*pb.Snapshot, error) {
	id := c.Self().ID
	if in.View == 0 || int(in.View) > len(tiers) || in.PlayerId != uint64(id) {
		return nil, actor.ErrInvalidRequest
	}
	p := &tiers[in.View-1]
	if len(in.Actions) != p.actions {
		return nil, actor.ErrInvalidRequest
	}
	cost, err := actor.Call(c, actor.Ref{Kind: "Hero", ID: id}, (*hero).cost, int64(len(in.Actions)+1))
	if err != nil {
		return nil, err
	}
	if err = b.deps.Runtime.Call(c, actor.Ref{Kind: "Activity", ID: 1}, visit); err != nil {
		return nil, err
	}
	b.used += cost
	out := p.output(id, b.deps.Game.UnixMilli())
	b.deps.State.applied.Add(1)
	return out, nil
}

func (p *payload) call(_ any, c actor.Context) error {
	id := c.Self().ID
	out, err := pb.NewProfileRef(id).Inspect(c, p.input(id))
	if err != nil {
		return err
	}
	if out.PlayerId != uint64(id) || len(out.Bag) != p.items || len(out.Heroes) != p.heroes || len(out.Units) != p.units || out.Attributes["level"] != 67 || out.Notice != p.notice {
		return errors.New("不完整的玩家快照")
	}
	return nil
}

// 在 Player 的 TCP 连接上只统计一次。包含 HTTP/2 控制帧和 gRPC 元数据。
type countedListener struct {
	net.Listener            // 测试专用 gRPC 监听器。
	state        *loadState // 同一节点所有连接共享计数器。
}

func (l countedListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	return &countedConn{c, l.state}, nil
}

type countedConn struct {
	net.Conn            // 保持原始连接的读写和截止时间语义。
	state    *loadState // 按实际收发字节计量。
}

func (c *countedConn) Read(b []byte) (int, error) {
	n, err := c.Conn.Read(b)
	c.state.up.Add(uint64(n))
	return n, err
}
func (c *countedConn) Write(b []byte) (int, error) {
	n, err := c.Conn.Write(b)
	c.state.down.Add(uint64(n))
	return n, err
}

// 各协程持有独立直方图，按微秒记录，超过 256 微秒后每翻倍分为 128 个区间。
// 返回 P99 所在区间的上界。避免样本切片扩容干扰 GC 和分配统计。
type latencyBins [4096]uint32

func (h *latencyBins) add(d time.Duration) {
	us := uint64(d / time.Microsecond)
	shift := max(0, bits.Len64(us)-8)
	h[min(len(h)-1, shift*128+int(us>>shift))]++
}
func (h *latencyBins) p99(n int) int {
	left := (99*n + 99) / 100
	for i, x := range h {
		left -= int(x)
		if left <= 0 {
			shift := max(0, i/128-1)
			return (i - shift*128 + 1) << shift
		}
	}
	return 0
}

type loadPoint struct {
	workers int     // 同时在途的请求上限。
	tps     float64 // 实测成功吞吐。
	p99     int     // 延迟直方图中 P99 所在区间的上界，单位为微秒。
}

func (r loadRun) window(t *testing.T, ctx context.Context, p *payload, round, workers int, duration time.Duration) loadPoint {
	t.Helper()
	// 步长必须整除玩家数，保证不同协程不会同时请求同一个玩家。
	if workers <= 0 || players%workers != 0 {
		t.Fatal("并发数必须整除玩家数", workers)
	}
	h := p.call
	var wg, ready sync.WaitGroup
	wg.Add(workers)
	ready.Add(workers)
	run := make(chan struct{})
	var stop atomic.Bool
	errs := make(chan error, workers)
	bins := make([]latencyBins, workers)
	for w := 0; w < workers; w++ {
		go func() {
			defer wg.Done()
			now := newMeter()
			ready.Done()
			<-run
			for i := w; !stop.Load(); i += workers {
				start := now()
				err := request(ctx, r.gate.rt, i%players+1, h)
				if err != nil {
					errs <- err
					return
				}
				bins[w].add(now() - start)
			}
		}()
	}
	ready.Wait()
	before := r.sample("read")
	var gate loadStats
	if r.remote {
		gate = r.gate.sample("read")
	}
	now := newMeter()
	start := now()
	timer := time.AfterFunc(duration, func() { stop.Store(true) })
	close(run)
	wg.Wait()
	elapsed := (now() - start).Seconds()
	timer.Stop()
	close(errs)
	for err := range errs {
		must(t, err)
	}
	after := r.sample("read")
	bytes := after.Bytes - before.Bytes
	objects := after.Objects - before.Objects
	gc := after.Cycles - before.Cycles
	stw := after.Pause - before.Pause
	if r.remote {
		local := r.gate.sample("read")
		bytes += local.Bytes - gate.Bytes
		objects += local.Objects - gate.Objects
		gc += local.Cycles - gate.Cycles
		stw += local.Pause - gate.Pause
	}
	var total latencyBins
	var count int
	for i := range bins {
		for j, x := range bins[i] {
			total[j] += x
			count += int(x)
		}
	}
	if count == 0 || after.Applied-before.Applied != int64(count) {
		t.Fatalf("请求数与背包提交数不符 %d / %d", count, after.Applied-before.Applied)
	}
	up, down := after.Up-before.Up, after.Down-before.Down
	if r.remote && (up < uint64(count*p.requestSize) || down < uint64(count*p.responseSize)) {
		t.Fatal("网络字节数小于业务载荷")
	}
	if !r.remote && (up != 0 || down != 0) {
		t.Fatal("单点调用意外经过网络")
	}
	point := loadPoint{workers, float64(count) / elapsed, total.p99(count)}
	t.Logf("PAYLOAD %s round=%d count=%d seconds=%.9f tps=%.1f p99_us=%d bytes=%.1f allocs=%.2f gc_s=%.2f stw_ms_s=%.3f up_mbps=%.3f down_mbps=%.3f workers=%d", p.name, round, count, elapsed, point.tps, point.p99, float64(bytes)/float64(count), float64(objects)/float64(count), float64(gc)/elapsed, float64(stw)/1e6/elapsed, 8*float64(up)/elapsed/1e6, 8*float64(down)/elapsed/1e6, workers)
	return point
}

func TestPayloadLoad(t *testing.T) {
	payloadModes(t, 4*time.Minute, func(t *testing.T, ctx context.Context, r loadRun) {
		for round := 0; round < 3; round++ {
			for i := range tiers {
				p := &tiers[(i+round*3)%len(tiers)]
				r.window(t, ctx, p, round+1, 64, 3*time.Second)
			}
		}
	})
}

// 每档按短测吞吐从高到低复测。短测只选候选，不参与最终容量计算。
func TestPayloadCapacity(t *testing.T) {
	payloadModes(t, 25*time.Minute, func(t *testing.T, ctx context.Context, r loadRun) {
		for i := range tiers {
			p := &tiers[i]
			var probes []loadPoint
			for workers := 1; workers <= 256; workers *= 2 {
				probes = append(probes, r.window(t, ctx, p, 0, workers, time.Second))
			}
			slices.SortFunc(probes, func(a, b loadPoint) int {
				return cmp.Compare(b.tps, a.tps)
			})
			limits := [...]int{1, 2, 5, 10, 20, 50, 100}
			var best [len(limits)]loadPoint
			for _, probe := range probes {
				// 较快候选超标时，继续检查较低吞吐的并发档。不能假定延迟随并发严格递增。
				check := false
				for j, ms := range limits {
					if probe.p99 <= ms*1000 && probe.tps > best[j].tps {
						check = true
						break
					}
				}
				if !check {
					continue
				}
				point := r.window(t, ctx, p, 1, probe.workers, 5*time.Second)
				for round := 2; round <= 3; round++ {
					next := r.window(t, ctx, p, round, probe.workers, 5*time.Second)
					point.tps = min(point.tps, next.tps)
					point.p99 = max(point.p99, next.p99)
				}
				for j, ms := range limits {
					if point.p99 <= ms*1000 && point.tps > best[j].tps {
						best[j] = point
					}
				}
			}
			for j, ms := range limits {
				b := best[j]
				t.Logf("CAPACITY %s limit_ms=%d workers=%d min_tps=%.1f worst_p99_us=%d", p.name, ms, b.workers, b.tps, b.p99)
			}
		}
	})
}

// 单独复查本机普通请求在 5 ms 目标下选出的并发，整分钟不中断，不参与筛选。
func TestPayloadMinute(t *testing.T) {
	payloadModes(t, 3*time.Minute, func(t *testing.T, ctx context.Context, r loadRun) {
		workers := 16
		if r.remote {
			workers = 64
		}
		for i := range tiers {
			if tiers[i].name == "normal" {
				r.window(t, ctx, &tiers[i], 1, workers, time.Minute)
				return
			}
		}
		t.Fatal("缺少普通请求载荷")
	})
}

func payloadModes(t *testing.T, timeout time.Duration, run func(*testing.T, context.Context, loadRun)) {
	if os.Getenv("MOTE_LOAD") != "payload" {
		t.Skip("设置 MOTE_LOAD=payload 启用分档压测")
	}
	calibrate(t)
	for _, mode := range []app.Mode{app.Standalone, app.Cluster} {
		t.Run(string(mode), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), timeout)
			t.Cleanup(cancel)
			cpu := 16
			if mode == app.Cluster {
				cpu = 8
			}
			old := runtime.GOMAXPROCS(cpu)
			t.Cleanup(func() { runtime.GOMAXPROCS(old) })
			url, addr := testkit.NATS(t), miniredis.RunT(t).Addr()
			gate := startLoad(t, ctx, mode, url, addr, false)
			r := loadRun{gate: gate, sample: gate.sample, remote: mode == app.Cluster}
			if r.remote {
				r.sample = playerSampler(t, ctx, gate, url, addr)
			}
			r.measure(t, ctx, "warm", players, 64, false)
			for i := range tiers {
				must(t, request(ctx, gate.rt, 1, tiers[i].call))
			}
			run(t, ctx, r)
			if r.remote {
				r.sample("stop")
			}
		})
	}
}
