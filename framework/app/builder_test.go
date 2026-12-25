package app_test

import (
	"context"
	"errors"
	"testing"

	"github.com/mimis-s/mote/framework/app"
	"github.com/mimis-s/mote/framework/di"
)

type modeProbe struct {
	*probe // 验证运行模式注入及组件启停顺序的探针。
}

func (p *modeProbe) Constructor(mode app.Mode, events *[]string) {
	p.probe = &probe{name: string(mode), events: events}
	*events = append(*events, p.name+".build")
}

func TestBuilderSeparatesBuildAndStart(t *testing.T) {
	ctx := context.Background()
	var events []string
	b := app.NewBuilder().Add(di.Single[*modeProbe]()).Add(di.Supply(&events))
	first, err := b.Build()
	if err != nil {
		t.Fatal(err)
	}
	second, err := b.WithMode(app.Cluster).
		AddService(testService{name: "player"}).
		WithServices("player").
		Build()
	if err != nil {
		t.Fatal(err)
	}
	checkEvents(t, events, "standalone.build", "cluster.build")
	for _, a := range []*app.Application{first, second} {
		select {
		case <-a.Ready():
			t.Fatal("构建后尚未启动，不应就绪")
		default:
		}
		if err := a.Start(ctx); err != nil {
			t.Fatal(err)
		}
		if err := a.Stop(ctx); err != nil {
			t.Fatal(err)
		}
	}
	checkEvents(t, events[2:],
		"standalone.init", "standalone.start", "standalone.drain", "standalone.stop",
		"cluster.init", "cluster.start", "cluster.drain", "cluster.stop")
}

func TestBuilderValidatesBeforeConstruction(t *testing.T) {
	var events []string
	for name, b := range map[string]*app.Builder{
		"未知模式": app.NewBuilder().WithMode("other").Add(di.Supply(&events)),
		"缺少依赖": app.NewBuilder(),
		"重复模式": app.NewBuilder().Add(di.Supply(&events), di.Supply(app.Cluster)),
	} {
		t.Run(name, func(t *testing.T) {
			a, err := b.Add(di.Single[*modeProbe]()).Build()
			if err == nil || a != nil || len(events) != 0 {
				t.Fatalf("应在构造前失败，得到 %v, %v, %v", a, err, events)
			}
		})
	}
}

func TestBuilderReleasesResourcesBeforeStart(t *testing.T) {
	ctx := context.Background()
	var events []string
	b := app.NewBuilder().Add(
		di.SingleProvide(supplyProbe(&probe{name: "db", events: &events})),
		di.SingleProvide(factory[resource](func() (resource, error) {
			return func() error {
				events = append(events, "close")
				return nil
			}, nil
		})),
	)
	a, err := b.Build()
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := a.Stop(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if err := a.Start(ctx); err == nil {
		t.Fatal("已经释放的应用不能再次启动")
	}
	checkEvents(t, events, "close")

	failure := errors.New("节点构造失败")
	b.Add(di.SingleProvide(factory[*server](func() (*server, error) {
		return nil, failure
	})))
	if a, err := b.Build(); a != nil || !errors.Is(err, failure) {
		t.Fatalf("构造失败应返回原始错误，得到 %v, %v", a, err)
	}
	checkEvents(t, events, "close", "close")
}
