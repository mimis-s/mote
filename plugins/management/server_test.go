package management_test

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/mimis-s/mote/framework/app"
	"github.com/mimis-s/mote/framework/di"
	"github.com/mimis-s/mote/plugins/management"
	"github.com/mimis-s/mote/plugins/pprof"
	"github.com/mimis-s/mote/plugins/prommetrics"
)

const local = "127.0.0.1:0"

type gateway struct {
	scope *di.Container // 用业务作用域验证节点提供的依赖。
}

func (*gateway) Name() string                     { return "gateway" }
func (g *gateway) Register(c *di.Container) error { g.scope = c; return nil }

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func build(t *testing.T, b *app.Builder) (*app.Application, *management.Server, *di.Container) {
	t.Helper()
	g := new(gateway)
	a, err := b.AddService(g).Build()
	check(t, err)
	t.Cleanup(func() { _ = a.Stop(context.Background()) })
	s, err := di.Resolve[*management.Server](g.scope)
	check(t, err)
	return a, s, g.scope
}

func probe(t *testing.T, s *management.Server, path string, code int, want string) {
	t.Helper()
	client := http.Client{Timeout: 3 * time.Second}
	res, err := client.Get("http://" + s.Addr() + path)
	check(t, err)
	defer res.Body.Close()
	data, err := io.ReadAll(res.Body)
	check(t, err)
	if res.StatusCode != code || !strings.Contains(string(data), want) {
		t.Fatalf("%s 返回 %d %.200s，期望 %d %q", path, res.StatusCode, data, code, want)
	}
	if strings.HasSuffix(path, "z") && (res.Header.Get("Content-Type") != "application/json" || res.Header.Get("Cache-Control") != "no-store") {
		t.Fatalf("探针响应头异常 %v", res.Header)
	}
}

// 让测试在目录发布和撤下尚未结束时直接检查 HTTP 状态。
type directory struct {
	publish func(context.Context, []string) error // 由用例控制发布是否成功以及何时返回。
}

func (d directory) Constructor() (*directory, error) { return &d, nil }
func (*directory) Init(context.Context) error        { return nil }
func (*directory) Start(context.Context) error       { return nil }
func (*directory) Stop(context.Context) error        { return nil }
func (*directory) Lost() <-chan error                { return nil }
func (d *directory) PublishServices(ctx context.Context, names []string) error {
	return d.publish(ctx, names)
}

func TestReadinessFollowsPublicationAndWithdrawal(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	ch := make(chan bool)
	resume := make(chan struct{})
	b := app.NewBuilder().WithMode(app.Cluster).WithServices("gateway")
	management.Register(b, management.Config{Listen: local})
	b.Add(di.SingleProvide(directory{publish: func(ctx context.Context, names []string) error {
		select {
		case ch <- len(names) > 0:
		case <-ctx.Done():
			return ctx.Err()
		}
		select {
		case <-resume:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}}))
	a, s, scope := build(t, b)
	state, err := di.Resolve[app.Readiness](scope)
	check(t, err)
	if state.IsReady() {
		t.Fatal("构建后不应就绪")
	}
	for _, starting := range []bool{true, false} {
		op := a.Start
		if !starting {
			op = a.Stop
		}
		done := make(chan error, 1)
		go func() { done <- op(ctx) }()
		select {
		case published := <-ch:
			if published != starting {
				t.Fatal("目录状态异常")
			}
		case err := <-done:
			t.Fatalf("缺少目录操作 %v", err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		probe(t, s, "/healthz", 200, `{"status":"ok"}`)
		probe(t, s, "/readyz", 503, `{"status":"not_ready"}`)
		select {
		case resume <- struct{}{}:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		check(t, <-done)
		if starting {
			probe(t, s, "/readyz", 200, `{"status":"ready"}`)
			probe(t, s, "/metrics", 404, "")
			probe(t, s, "/debug/pprof/", 404, "")
		}
	}
	if state.IsReady() {
		t.Fatal("停服后仍然就绪")
	}
	select {
	case <-a.Ready():
	default:
		t.Fatal("一次性启动通知被重置")
	}
}

func TestSharedPort(t *testing.T) {
	path := filepath.Join(t.TempDir(), "node.yaml")
	check(t, os.WriteFile(path, []byte("management: {listen: '127.0.0.1:0'}\nmetrics: {listen: 'invalid'}\n"), 0600))
	b, err := app.NewBuilderFromArgs([]string{"--config", path})
	check(t, err)
	prommetrics.Register(b, prommetrics.Config{})
	management.Register(b, management.Config{Listen: "invalid"})
	a, s, scope := build(t, b)
	ctx := context.Background()
	check(t, a.Start(ctx))
	metrics, err := di.Resolve[*prommetrics.Server](scope)
	check(t, err)
	if s.Addr() == local || metrics.Addr() != s.Addr() {
		t.Fatal("指标和探针应共用管理端口")
	}
	probe(t, s, "/metrics", 200, "go_goroutines ")
	probe(t, s, "/debug/pprof/", 404, "")
	check(t, a.StopService(ctx, "gateway"))
	probe(t, s, "/readyz", 200, "ready")
	probe(t, s, "/metrics", 200, "go_goroutines ")
	check(t, a.Stop(ctx))
}

func TestPProfOptIn(t *testing.T) {
	b := app.NewBuilder()
	pprof.Register(b)
	if _, err := b.Build(); err == nil {
		t.Fatal("缺少管理端口时应报告依赖缺失")
	}
	management.Register(b, management.Config{Listen: local})
	a, s, _ := build(t, b)
	check(t, a.Start(context.Background()))
	probe(t, s, "/debug/pprof/", 200, "goroutine")
	probe(t, s, "/debug/pprof/goroutine?debug=1", 200, "goroutine profile")
	probe(t, s, "/metrics", 404, "")
}

func TestRollback(t *testing.T) {
	ctx := context.Background()
	b := app.NewBuilder()
	management.Register(b, management.Config{Listen: local})
	failure := errors.New("发布失败")
	b.Add(di.SingleProvide(directory{publish: func(context.Context, []string) error { return failure }}))
	a, s, _ := build(t, b)
	if err := a.Start(ctx); !errors.Is(err, failure) || a.IsReady() {
		t.Fatalf("启动回滚失败 %v", err)
	}
	if s.Addr() == local {
		t.Fatal("管理端口未启动")
	}
	l, err := net.Listen("tcp", s.Addr())
	check(t, err)
	defer l.Close()
	b = app.NewBuilder()
	management.Register(b, management.Config{Listen: l.Addr().String()})
	conflict, _, _ := build(t, b)
	if err := conflict.Start(ctx); err == nil || conflict.IsReady() {
		t.Fatal("端口冲突时不应就绪")
	}
}

// 排查性能时可能存在长时间请求，超时后必须能释放监听端口。
func TestShutdownInterruptsActiveRequest(t *testing.T) {
	s, err := management.NewServer(local, nil)
	check(t, err)
	started := make(chan struct{})
	finished := make(chan struct{})
	s.Handle("GET /slow", http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		close(started)
		<-r.Context().Done()
		close(finished)
	}))
	check(t, s.Start(context.Background()))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	defer s.Stop(ctx)
	go func() {
		client := http.Client{Timeout: 10 * time.Second}
		if res, err := client.Get("http://" + s.Addr() + "/slow"); err == nil {
			res.Body.Close()
		}
	}()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	stop, expire := context.WithCancel(ctx)
	expire()
	if err := s.Stop(stop); !errors.Is(err, context.Canceled) {
		t.Fatalf("未返回超时中断原因 %v", err)
	}
	select {
	case <-finished:
	case <-ctx.Done():
		t.Fatal("请求未中断")
	}
}
