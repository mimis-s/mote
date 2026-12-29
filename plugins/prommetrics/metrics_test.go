package prommetrics_test

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mimis-s/mote/framework/actor"
	"github.com/mimis-s/mote/framework/app"
	"github.com/mimis-s/mote/framework/config"
	"github.com/mimis-s/mote/framework/di"
	"github.com/mimis-s/mote/framework/logger"
	"github.com/mimis-s/mote/framework/registry"
	"github.com/mimis-s/mote/framework/tracing"
	"github.com/mimis-s/mote/framework/transport/mq"
	"github.com/mimis-s/mote/framework/transport/rpc"
	"github.com/mimis-s/mote/plugins/oteltracing"
	"github.com/mimis-s/mote/plugins/prommetrics"
	"github.com/prometheus/client_golang/prometheus"
	"go.opentelemetry.io/otel/trace"
)

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

type gateway struct {
	scope *di.Container // 测试服务持有的依赖作用域。
}

func (s *gateway) Name() string { return "gateway" }
func (s *gateway) Register(scope *di.Container) error {
	s.scope = scope
	if err := scope.Add(di.ScopeProvide(actor.LimitSection("limits"))); err != nil {
		return err
	}
	return actor.Register(scope, actor.Definition{Role: actor.Gateway, Members: []actor.Member{
		actor.Factory("Session", func(context.Context, int64, *struct{}) (*struct{}, error) { return &struct{}{}, nil }),
	}})
}

func get[T any](t *testing.T, g *gateway) T {
	t.Helper()
	v, err := di.Resolve[T](g.scope)
	must(t, err)
	return v
}

func scrape(t *testing.T, addr string) string {
	t.Helper()
	client := http.Client{Timeout: 4 * time.Second}
	res, err := client.Get("http://" + addr + "/metrics")
	must(t, err)
	defer res.Body.Close()
	data, err := io.ReadAll(res.Body)
	must(t, err)
	if res.StatusCode != 200 {
		t.Fatalf("%d: %s", res.StatusCode, data)
	}
	return string(data)
}

func TestMetricsNode(t *testing.T) {
	ctx := context.Background()
	g := new(gateway)
	path := filepath.Join(t.TempDir(), "test.yaml")
	must(t, os.WriteFile(path, []byte("metrics: {listen: '127.0.0.1:0'}\nlogger: {async: false}"), 0600))
	b, err := app.NewBuilderFromArgs([]string{"--config", path})
	must(t, err)
	var reads atomic.Int32
	b.AddService(g).Add(
		di.Single[*actor.Runtime](),
		di.SingleProvide(config.Section[logger.Config]("logger")),
		di.SingleProvide(logger.Factory{Writer: io.Discard}),
		di.Supply(mq.Snapshot(func() mq.Stats {
			reads.Add(1)
			return mq.Stats{Published: 42, Retried: 2}
		})),
	)
	registry.Register(b, registry.Config{})
	rpc.RegisterClientCache(b, rpc.Policy{})
	prommetrics.Register(b, prommetrics.Config{})
	a, err := b.Build()
	must(t, err)
	must(t, a.Start(ctx))
	t.Cleanup(func() { must(t, a.Stop(ctx)) })
	srv := get[*prommetrics.Server](t, g)
	log := get[*logger.Logger](t, g)
	log.Info("test")
	rt := get[*actor.Runtime](t, g)
	ref := actor.Ref{Kind: "Session", ID: 928473655}
	err = rt.Run(ctx, actor.Request{Self: ref, Origin: ref, RequestID: 135790}, func(any, actor.Context) error { return actor.ErrBusy })
	if !errors.Is(err, actor.ErrBusy) {
		t.Fatal(err)
	}
	get[rpc.ResultObserver](t, g).ObserveRPC(rpc.Result{Method: "/shop/Buy", Stage: rpc.NotExecuted, Err: rpc.ErrOpen})
	gauge := prometheus.NewGauge(prometheus.GaugeOpts{Name: "project_online", Help: "Online."})
	must(t, srv.Registry().Register(gauge))
	gauge.Set(7)
	addr := srv.Addr()
	if reads.Load() != 0 {
		t.Fatal("注册指标时不应读取业务快照")
	}
	text := scrape(t, addr)
	if reads.Load() != 1 {
		t.Fatal("一次采集只能读取一次 MQ 快照")
	}
	for _, want := range []string{
		"go_goroutines ", "project_online 7", "mote_logger_written_total 1", "mote_logger_dropped_total{level=\"info\"} 0",
		"mote_rpc_cached_targets 0", "mote_rpc_breakers_open 0", "mote_registry_lease_valid 1", "mote_mq_published_total 42", "mote_mq_retried_total 2",
		"mote_actor_pending{service=\"gateway\"} 0",
		"mote_actor_dispatch_duration_seconds_count{kind=\"Session\",result=\"busy\",service=\"gateway\"} 1",
		"mote_rpc_client_calls_total{method=\"/shop/Buy\",result=\"circuit_open\",stage=\"not_executed\"} 1",
	} {
		if !strings.Contains(text, want) {
			t.Errorf("缺少指标 %s", want)
		}
	}
	if strings.Contains(text, "928473655") {
		t.Fatal("不应包含玩家编号")
	}
	must(t, a.StopService(ctx, "gateway"))
	if strings.Contains(scrape(t, addr), "mote_actor_pending{") {
		t.Fatal("停服后仍在采集服务额度")
	}
	must(t, a.Stop(ctx))
	l, err := net.Listen("tcp", addr)
	must(t, err)
	l.Close()
}

func TestMetricsIsolationAndConflict(t *testing.T) {
	ctx := context.Background()
	node := func(addr string) (*app.Application, *gateway) {
		g := new(gateway)
		b := app.NewBuilder().Add(di.Single[*actor.Runtime]()).AddService(g)
		prommetrics.Register(b, prommetrics.Config{Listen: addr})
		a, err := b.Build()
		must(t, err)
		t.Cleanup(func() { must(t, a.Stop(ctx)) })
		return a, g
	}
	a, one := node("127.0.0.1:0")
	b, two := node("127.0.0.1:0")
	must(t, a.Start(ctx))
	must(t, b.Start(ctx))
	srv := get[*prommetrics.Server](t, one)
	if srv.Registry() == get[*prommetrics.Server](t, two).Registry() {
		t.Fatal("节点复用了全局注册表")
	}
	if strings.Contains(scrape(t, srv.Addr()), "mote_mq_") {
		t.Fatal("未注册的组件不应输出指标")
	}
	conflict, _ := node(srv.Addr())
	if err := conflict.Start(ctx); err == nil {
		t.Fatal("监控端口冲突时应回滚")
	}
}

type peer struct {
	scope *di.Container // 同一节点下独立的业务作用域。
}

func (*peer) Name() string { return "peer" }
func (p *peer) Register(scope *di.Container) error {
	p.scope = scope
	return nil
}

// 同一份配置始终包含两个插件的参数，只有 Builder 决定是否启用。
func TestPluginCombinations(t *testing.T) {
	for _, tc := range []struct {
		name    string // 组合名称。
		traces  bool   // 注册追踪插件。
		metrics bool   // 注册指标插件。
	}{
		{"none", false, false},
		{"tracing", true, false},
		{"metrics", false, true},
		{"both", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, "trace.jsonl")
			cfg := filepath.Join(dir, "node.yaml")
			data := "tracing:\n  trace_file: '" + filepath.ToSlash(path) + "'\n  sample_ratio: 1\nmetrics:\n  listen: '127.0.0.1:0'\n"
			must(t, os.WriteFile(cfg, []byte(data), 0600))
			b, err := app.NewBuilderFromArgs([]string{"--config", cfg})
			must(t, err)
			g, p := new(gateway), new(peer)
			if tc.metrics {
				prommetrics.Register(b, prommetrics.Config{})
			}
			b.AddService(g, p).Add(di.Single[*actor.Runtime]())
			if tc.traces {
				oteltracing.Register(b, oteltracing.Config{})
			}
			a, err := b.Build()
			must(t, err)
			ctx := context.Background()
			t.Cleanup(func() { must(t, a.Stop(ctx)) })
			must(t, a.Start(ctx))
			provider, err := di.Resolve[tracing.Provider](p.scope)
			if (err == nil) != tc.traces || tc.traces && (provider != get[tracing.Provider](t, g) || provider != get[*oteltracing.Provider](t, g)) {
				t.Fatal("追踪接口和插件实例未按节点共享", err)
			}
			dispatch, err := di.Resolve[actor.DispatchObserver](p.scope)
			if (err == nil) != tc.metrics || tc.metrics && (dispatch != get[actor.DispatchObserver](t, g) || any(dispatch) != get[rpc.ResultObserver](t, g)) {
				t.Fatal("两个指标接口应共享同一实例", err)
			}
			// 单独关闭一个服务不能关闭节点插件。
			must(t, a.StopService(ctx, p.Name()))
			rt := get[*actor.Runtime](t, g)
			ref := actor.Ref{Kind: "Session", ID: 1}
			must(t, rt.Run(ctx, actor.Request{Self: ref, Origin: ref, RequestID: 1}, func(_ any, c actor.Context) error {
				if trace.SpanContextFromContext(c).IsSampled() != tc.traces {
					return errors.New("Actor 追踪注入不符合注册组合")
				}
				return nil
			}))
			srv, err := di.Resolve[*prommetrics.Server](g.scope)
			if (err == nil) != tc.metrics {
				t.Fatal("监控端点注册异常", err)
			}
			if tc.metrics && !strings.Contains(scrape(t, srv.Addr()), "mote_actor_dispatch_duration_seconds_count{kind=\"Session\",result=\"ok\",service=\"gateway\"} 1") {
				t.Fatal("未采集实际 Actor 调用")
			}
			must(t, a.Stop(ctx))
			out, err := os.ReadFile(path)
			if tc.traces {
				must(t, err)
				if strings.Count(string(out), "actor.dispatch Session") != 1 {
					t.Fatal("追踪记录重复或未在停服时刷出", string(out))
				}
			} else if !errors.Is(err, os.ErrNotExist) {
				t.Fatal("未注册插件时不应创建追踪文件", err)
			}
		})
	}
}

func TestDuplicatePlugins(t *testing.T) {
	for _, register := range []func(*app.Builder){
		func(b *app.Builder) { oteltracing.Register(b, oteltracing.Config{}) },
		func(b *app.Builder) { prommetrics.Register(b, prommetrics.Config{}) },
	} {
		b := app.NewBuilder()
		register(b)
		register(b)
		if a, err := b.Build(); err == nil {
			_ = a.Stop(context.Background())
			t.Fatal("同一节点不能重复注册相同插件")
		}
	}
}
