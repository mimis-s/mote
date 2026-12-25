package app_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/mimis-s/mote/framework/app"
	cfg "github.com/mimis-s/mote/framework/config"
	"github.com/mimis-s/mote/framework/di"
)

type nodeSettings struct {
	Zone string // 节点配置中的区服标识。
}
type serviceSettings struct {
	Name string // 服务配置中的名称。
}
type configuredProbe struct {
	*probe // 验证配置注入和服务启停的探针。
}

func (p *configuredProbe) Constructor(mode app.Mode, node *cfg.Live[nodeSettings], service *cfg.Live[serviceSettings], events *[]string) {
	p.probe = &probe{name: string(mode) + "/" + node.Get().Zone + "/" + service.Get().Name, events: events}
}

func TestConfigInjectionByService(t *testing.T) {
	path := filepath.Join(t.TempDir(), "node.yaml")
	data := "node: {zone: east}\nplayer: {name: player}\nworld: {name: world}\n"
	if err := os.WriteFile(path, []byte(data), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("MOTE_CONFIG", path)
	t.Setenv("MOTE_MODE", "cluster")
	t.Setenv("MOTE_SERVICES", "player, world")

	service := func(name string) app.Service {
		return testService{name, func(scope *di.Container) error {
			return scope.Add(di.ScopeProvide(cfg.Section[serviceSettings](name)), di.Scoped[*configuredProbe]())
		}}
	}
	build := func(args []string, events *[]string) (*app.Application, error) {
		b, err := app.NewBuilderFromArgs(args)
		if err != nil {
			return nil, err
		}
		return b.Add(di.Supply(events), di.SingleProvide(cfg.Section[nodeSettings]("node"))).
			AddService(service("player"), service("world"), service("arena")).Build()
	}

	ctx := context.Background()
	var events []string
	a, err := build(nil, &events)
	if err != nil {
		t.Fatal(err)
	}
	if err := a.Start(ctx); err != nil {
		t.Fatal(err)
	}
	checkEvents(t, events, "cluster/east/player.init", "cluster/east/player.start",
		"cluster/east/world.init", "cluster/east/world.start")
	if err := a.Stop(ctx); err != nil {
		t.Fatal(err)
	}

	// 命令行覆盖环境变量，未启用的服务无需配置。
	t.Setenv("MOTE_CONFIG", "missing.yaml")
	events = nil
	a, err = build([]string{"--config", path, "--mode=standalone", "--services=world"}, &events)
	if err != nil {
		t.Fatal(err)
	}
	if err := a.Start(ctx); err != nil {
		t.Fatal(err)
	}
	checkEvents(t, events, "standalone/east/world.init", "standalone/east/world.start")
	if err := a.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	events = nil
	a, err = build([]string{"--config", path, "--services=arena"}, &events)
	if a != nil || err == nil || !strings.Contains(err.Error(), "arena") || len(events) != 0 {
		t.Fatalf("选中的服务缺少配置时应在启动前失败，得到 %v, %v, %v", a, err, events)
	}
}

func TestConfigStartupArgs(t *testing.T) {
	for _, key := range []string{"MOTE_CONFIG", "MOTE_MODE", "MOTE_SERVICES"} {
		t.Setenv(key, "")
	}
	for _, arg := range []string{"start", "--unknown", "--config", "--mode=", "--services="} {
		if b, err := app.NewBuilderFromArgs([]string{arg}); b != nil || err == nil {
			t.Fatalf("应拒绝参数 %q", arg)
		}
	}
	if _, err := app.NewBuilderFromArgs([]string{"--config", filepath.Join(t.TempDir(), "missing")}); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("应保留文件读取错误，得到 %v", err)
	}
	b, err := app.NewBuilderFromArgs(nil)
	if err != nil {
		t.Fatal(err)
	}
	a, err := b.Build()
	if err != nil {
		t.Fatal(err)
	}
	if err := a.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func TestBuilderReloadsConfigForEachNode(t *testing.T) {
	path := filepath.Join(t.TempDir(), "node.yaml")
	write := func(data string) {
		t.Helper()
		if err := os.WriteFile(path, []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
	}
	write("node: {zone: east}\nplayer: {name: first}")
	b, err := app.NewBuilderFromArgs([]string{"--config", path, "--mode=cluster", "--services=player"})
	if err != nil {
		t.Fatal(err)
	}
	var events []string
	b.Add(di.Supply(&events), di.SingleProvide(cfg.Section[nodeSettings]("node"))).
		AddService(testService{"player", func(scope *di.Container) error {
			return scope.Add(di.ScopeProvide(cfg.Section[serviceSettings]("player")), di.Scoped[*configuredProbe]())
		}})
	ctx := context.Background()
	start := func() {
		t.Helper()
		a, err := b.Build()
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = a.Stop(ctx) })
		if err := a.Start(ctx); err != nil {
			t.Fatal(err)
		}
	}
	start()
	write("node: {zone: west}\nplayer: {name: second}")
	start()
	checkEvents(t, events, "cluster/east/first.init", "cluster/east/first.start",
		"cluster/west/second.init", "cluster/west/second.start")
}
