package router

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/mimis-s/mote/framework/app"
	"github.com/mimis-s/mote/framework/di"
	"github.com/mimis-s/mote/framework/registry"
	"github.com/mimis-s/mote/framework/transport/rpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type service string

func (s service) Name() string                 { return string(s) }
func (s service) Register(*di.Container) error { return nil }

type capture struct {
	out **Router // 取得节点容器装配的路由器。
}

func (c capture) Constructor(r *Router) (*capture, error) {
	*c.out = r
	return &c, nil
}

// 本机提供 player，远端同时提供 player、activity、map。零远端走单点启动。
func setup(t testing.TB, remote int, load LoadFunc) (*Router, *app.Application) {
	t.Helper()
	var r *Router
	b := app.NewBuilder().AddService(service("player")).Add(di.Provide(capture{&r}))
	var cfg registry.Config
	if remote > 0 {
		b.WithMode(app.Cluster).WithServices("player")
		m := miniredis.RunT(t)
		cfg.Endpoint = "local:9000"
		cfg.Redis.Addrs = []string{m.Addr()}
		// 启动前批量填充远端，不为每个模拟进程创建续租协程。
		expires := float64(time.Now().Add(time.Hour).UnixMilli())
		for i := 2; i <= remote+1; i++ {
			id := strconv.Itoa(i)
			data, err := json.Marshal(registry.Node{
				MachineID: uint16(i), Generation: 1, InstanceID: "pod-" + id, Endpoint: "pod-" + id + ":9000",
				Services: []string{"player", "activity", "map"},
			})
			if err != nil {
				t.Fatal(err)
			}
			m.HSet("{mote}:registry:nodes", id, string(data))
			if _, err := m.ZAdd("{mote}:registry:expires", expires, id); err != nil {
				t.Fatal(err)
			}
		}
	}
	registry.Register(b, cfg)
	Register(b)
	if load != nil {
		b.Add(di.Supply(load))
	}
	a, err := b.Build()
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err = a.Start(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := a.Stop(ctx); err != nil {
			t.Error(err)
		}
	})
	s, err := r.reg.Snapshot()
	if err != nil || s.Count("player") != remote+1 || s.Count("activity") != remote {
		t.Fatal("目录未就绪", err)
	}
	return r, a
}

func TestStandalone(t *testing.T) {
	r, a := setup(t, 0, nil)
	route, err := r.Select(Request{Service: "player"})
	if err != nil || !route.Local || route.Target.MachineID != 0 || route.Target.InstanceID == "" {
		t.Fatal(route, err)
	}
	req := Request{Service: "player", Policy: Direct, Node: route.Target}
	if got, err := r.Select(req); err != nil || got != route {
		t.Fatal(got, err)
	}
	for _, bad := range []Request{{}, {Service: "player", Policy: 99}, {Service: "player", Policy: Direct}} {
		if _, err := r.Select(bad); !errors.Is(err, ErrInvalid) {
			t.Fatal(bad, err)
		}
	}
	if err := a.StopService(context.Background(), "player"); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Select(req); !errors.Is(err, ErrUnavailable) {
		t.Fatal(err)
	}
	if err := a.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Select(req); !errors.Is(err, registry.ErrClosed) {
		t.Fatal(err)
	}
}

func TestCacheLoadSelection(t *testing.T) {
	base, _ := setup(t, 1, nil)
	cache := rpc.NewClientCache(base.reg, rpc.Policy{})
	defer cache.Close()
	withCache := di.Optional[*rpc.ClientCache]{Value: cache}
	r, err := (factory{}).Constructor(base.reg, di.Optional[LoadFunc]{}, withCache)
	if err != nil {
		t.Fatal(err)
	}
	// 冷节点可以选中，抽样阶段即使没有拨号凭证也不会创建连接。
	if got, err := r.Select(Request{Service: "activity"}); err != nil || got.Local {
		t.Fatal(got, err)
	}
	if err := cache.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Select(Request{Service: "activity"}); !errors.Is(err, ErrUnavailable) {
		t.Fatal("关闭后仍选中了远端节点", err)
	}
	if got, err := r.Select(Request{Service: "player"}); err != nil || !got.Local {
		t.Fatal("本地路由受远端缓存影响", got, err)
	}
	load := di.Optional[LoadFunc]{Value: func(Route, string) (int64, bool) { return 0, true }}
	override, err := (factory{}).Constructor(base.reg, load, withCache)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = override.Select(Request{Service: "activity"}); err != nil {
		t.Fatal("显式负载函数未生效", err)
	}
}

func TestIdentityAndAffinity(t *testing.T) {
	var unavailable bool
	r, _ := setup(t, 1, func(route Route, method string) (int64, bool) {
		if method != "/game.Player/Login" {
			t.Fatal(method)
		}
		if route.Local {
			return 0, true
		}
		return 100, !unavailable
	})
	s, _ := r.reg.Snapshot()
	local, _ := s.Lookup(s.LocalID())
	remote, _ := s.At("activity", 0)
	req := Request{Service: "player", Policy: Direct, Method: "/game.Player/Login", Node: remote}
	req.Node.Endpoint = "stale:1234"
	check := func(want registry.Target) {
		t.Helper()
		got, err := r.Select(req)
		if want.InstanceID == "" {
			if !errors.Is(err, ErrUnavailable) {
				t.Fatal(req, got, err)
			}
		} else if err != nil || got.Target != want || got.Local != (want == local) {
			t.Fatal(req, want, got, err)
		}
	}
	check(remote)
	req.Policy = Affinity
	check(remote)
	unavailable = true
	check(local)
	req.Policy = Direct
	check(registry.Target{})
	unavailable = false
	for _, field := range []string{"generation", "instance", "machine"} {
		req.Node = remote
		switch field {
		case "generation":
			req.Node.Generation++
		case "instance":
			req.Node.InstanceID = "previous"
		case "machine":
			req.Node.MachineID = 999
		}
		req.Policy = Direct
		check(registry.Target{})
		req.Policy = Affinity
		check(local)
	}
	req.Node = registry.Target{}
	check(local)
	req.Service = "activity"
	req.Node = local
	check(remote)
	req.Policy = Direct
	check(registry.Target{})
}

func TestBalanced(t *testing.T) {
	var localLoad int64
	r, _ := setup(t, 1, func(route Route, _ string) (int64, bool) {
		if route.Local {
			return localLoad, true
		}
		return 10, true
	})
	for localLoad = 9; localLoad <= 12; localLoad++ {
		for range 100 {
			got, err := r.Select(Request{Service: "player"})
			if err != nil || got.Local != (localLoad <= 11) {
				t.Fatal(localLoad, got, err)
			}
		}
	}
}

func TestBoundedSearch(t *testing.T) {
	const n = 17
	seen := map[uint16]bool{}
	var healthy int
	r, _ := setup(t, n, func(route Route, _ string) (int64, bool) {
		id := route.Target.MachineID
		if seen[id] {
			t.Fatal("重复探测", id)
		}
		seen[id] = true
		return int64(id), int(id) <= healthy+1
	})
	for _, healthy = range []int{0, 1, 2, n} {
		for range 100 {
			clear(seen)
			got, err := r.Select(Request{Service: "activity"})
			if healthy == 0 && !errors.Is(err, ErrUnavailable) || healthy > 0 && err != nil {
				t.Fatal(got, err)
			}
			if healthy <= 1 && len(seen) != n || healthy == n && len(seen) != 2 {
				t.Fatal(len(seen))
			}
			if healthy == 1 || healthy == 2 {
				if got.Target.MachineID != 2 {
					t.Fatal(got)
				}
			}
		}
	}
}

// 通过真实客户端取得已关闭、尚未发出的投递错误。
func rejected(t *testing.T) error {
	t.Helper()
	c, err := rpc.Dial(context.Background(), rpc.Target{InstanceID: "gone", Endpoint: "passthrough:///127.0.0.1:1"}, rpc.Policy{}, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	err = c.Conn().Invoke(context.Background(), "/game.Player/Login", nil, nil)
	if !rpc.CanReroute(err) {
		t.Fatal(err)
	}
	return err
}

func TestCancelDuringSelection(t *testing.T) {
	r, _ := setup(t, 2, nil)
	reject := rejected(t)
	s, _ := r.reg.Snapshot()
	node, _ := s.At("activity", 0)
	req := Request{Service: "activity", Policy: Affinity, Node: node, Retry: true}
	for _, cancelAt := range []int{1, 2} {
		ctx, cancel := context.WithCancel(context.Background())
		reads, calls := 0, 0
		current := New(r.reg, func(Route, string) (int64, bool) {
			reads++
			if reads == cancelAt {
				cancel()
			}
			return 0, true
		})
		_, err := current.Do(ctx, req, func(context.Context, Route) error {
			calls++
			return reject
		})
		cancel()
		if !errors.Is(err, context.Canceled) || calls != cancelAt-1 {
			t.Fatal(cancelAt, calls, err)
		}
	}
}

func TestDo(t *testing.T) {
	r, _ := setup(t, 2, nil)
	s, _ := r.reg.Snapshot()
	node, _ := s.At("activity", 0)
	local, _ := s.Lookup(s.LocalID())
	reject := rejected(t)
	for _, tc := range []struct {
		name   string // 测试场景。
		policy Policy // 本次使用的路由策略。
		retry  bool   // 业务是否允许重试。
		first  error  // 首次调用结果。
		want   int    // 预期调用次数。
	}{
		{"允许换节点", Affinity, true, reject, 2},
		{"均衡只重试一次", Balanced, true, reject, 2},
		{"显式关闭", Affinity, false, reject, 1},
		{"定向", Direct, true, reject, 1},
		{"本地", Affinity, true, reject, 1},
		{"结果未知", Balanced, true, context.DeadlineExceeded, 1},
		{"普通错误", Balanced, true, rpc.ErrBusy, 1},
		{"已取消", Balanced, true, reject, 0},
		{"途中取消", Balanced, true, reject, 1},
		{"无候选", Balanced, true, nil, 0},
		{"无备用", Affinity, true, reject, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			req := Request{Service: "activity", Policy: tc.policy, Node: node, Retry: tc.retry}
			wantErr := tc.first
			current := r
			switch tc.name {
			case "允许换节点":
				wantErr = nil
			case "本地":
				req.Service, req.Node = "player", local
			case "已取消":
				cancel()
				wantErr = context.Canceled
			case "途中取消":
				wantErr = context.Canceled
			case "无候选":
				req.Service = "missing"
				wantErr = ErrUnavailable
			case "无备用":
				current = New(r.reg, func(route Route, _ string) (int64, bool) { return 0, route.Target == node })
			}
			var calls []Route
			got, err := current.Do(ctx, req, func(c context.Context, route Route) error {
				if c != ctx {
					t.Fatal("未继承原上下文")
				}
				calls = append(calls, route)
				if tc.name == "途中取消" {
					cancel()
				}
				if len(calls) == 2 && tc.name == "允许换节点" {
					return nil
				}
				return tc.first
			})
			if !errors.Is(err, wantErr) || len(calls) != tc.want || len(calls) > 0 && got != calls[len(calls)-1] || len(calls) == 2 && calls[0] == calls[1] {
				t.Fatal(got, err, calls)
			}
		})
	}
}
