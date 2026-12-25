package app_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/mimis-s/mote/framework/app"
	"github.com/mimis-s/mote/framework/di"
)

type runLog struct {
	events []string // 按调用顺序记录服务器的生命周期事件。
	fail   error    // 模拟 Start 返回的启动错误。
}
type server struct {
	log *runLog // 启停方法共用的事件记录和故障设置。
}

func (s *server) Constructor(log *runLog) { s.log = log }
func (s *server) Init(context.Context) error {
	s.log.events = append(s.log.events, "init")
	return nil
}
func (s *server) Start(context.Context) error {
	s.log.events = append(s.log.events, "start")
	return s.log.fail
}
func (s *server) Stop(ctx context.Context) error {
	s.log.events = append(s.log.events, "stop")
	if _, ok := ctx.Deadline(); !ok {
		return errors.New("没有停服超时")
	}
	return ctx.Err()
}

func TestApplicationRun(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	node := di.NewNode()
	log := &runLog{}
	if err := node.Add(di.Single[*server](), di.Supply(log)); err != nil {
		t.Fatal(err)
	}
	a := app.New(node)
	done := make(chan error, 1)
	go func() { done <- a.Run(ctx) }()
	select {
	case <-a.Ready():
		if len(log.events) != 2 || log.events[1] != "start" {
			t.Fatalf("过早就绪：%v", log.events)
		}
	case err := <-done:
		t.Fatalf("过早退出：%v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if len(log.events) != 3 || log.events[2] != "stop" {
		t.Fatalf("未完成停服：%v", log.events)
	}
	if err := a.Run(ctx); err == nil {
		t.Fatal("禁止重复运行")
	}
}

func TestApplicationFailureNeverSignalsReady(t *testing.T) {
	ctx := context.Background()
	if err := app.New(nil).Run(ctx); err == nil {
		t.Fatal("缺少节点")
	}
	node := di.NewNode()
	if err := node.Add(di.Single[*server]()); err != nil {
		t.Fatal(err)
	}
	if err := app.New(node).Run(ctx); err == nil {
		t.Fatal("缺少依赖")
	}
	log := &runLog{fail: errors.New("启动失败")}
	if err := node.Add(di.Supply(log)); err != nil {
		t.Fatal(err)
	}
	a := app.New(node)
	if err := a.Run(ctx); !errors.Is(err, log.fail) {
		t.Fatal(err)
	}
	select {
	case <-a.Ready():
		t.Fatal("失败时不能发出就绪通知")
	default:
	}
	if len(log.events) != 3 || log.events[2] != "stop" {
		t.Fatalf("回滚顺序错误：%v", log.events)
	}
}

func TestServiceLifecycleIsolation(t *testing.T) {
	ctx := context.Background()
	var events []string
	node := di.NewNode()
	register(t, node, di.SingleProvide(supplyProbe(&probe{name: "base", events: &events})))
	player, world := node.Service("player"), node.Service("world")
	count := 0
	ctor := factory[*probe](func() (*probe, error) {
		name := []string{"player", "world"}[count]
		count++
		return &probe{name: name, events: &events}, nil
	})
	for _, s := range []*di.Container{player, world} {
		register(t, s, di.ScopeProvide(ctor))
	}
	register(t, node.Service("plain"), di.Provide(supplyProbe(&probe{name: "plain", events: &events})))
	register(t, node.Service("borrowed"), di.Supply(&probe{name: "borrowed", events: &events}))
	a := startNode(t, node)
	if resolve[*probe](t, player) == resolve[*probe](t, world) {
		t.Fatal("服务实例应相互独立")
	}
	if err := a.StopService(ctx, "player"); err != nil {
		t.Fatal(err)
	}
	checkEvents(t, events, "base.init", "base.start", "player.init", "player.start", "world.init", "world.start", "player.drain", "player.stop")
	if err := a.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	checkEvents(t, events[8:], "world.drain", "base.drain", "world.stop", "base.stop")
}

func TestStopCancelsStartup(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	entered := make(chan struct{})
	var events []string
	node := di.NewNode()
	register(t, node, di.SingleProvide(supplyProbe(&probe{name: "db", events: &events,
		hook: func(ctx context.Context, op string) error {
			if op == "start" {
				close(entered)
				<-ctx.Done()
			}
			return ctx.Err()
		}})))
	if err := node.Build(); err != nil {
		t.Fatal(err)
	}
	result := make(chan error, 1)
	a := app.New(node)
	go func() { result <- a.Start(ctx) }()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if err := a.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-result; !errors.Is(err, context.Canceled) {
		t.Fatalf("预期取消启动，得到 %v", err)
	}
	checkEvents(t, events, "db.init", "db.start", "db.stop")
}

func TestCanceledInitOnlyStopsInitializedComponents(t *testing.T) {
	for _, before := range []bool{true, false} {
		ctx, cancel := context.WithCancel(context.Background())
		var events []string
		node := di.NewNode()
		register(t, node, di.SingleProvide(supplyProbe(&probe{name: "db", events: &events,
			hook: func(ctx context.Context, op string) error {
				if op == "init" {
					cancel()
					return nil
				}
				return ctx.Err()
			}})))
		if err := node.Build(); err != nil {
			t.Fatal(err)
		}
		if before {
			cancel()
		}
		err := app.New(node).Start(ctx)
		cancel()
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("预期启动被取消，得到 %v", err)
		}
		if before {
			checkEvents(t, events)
		} else {
			checkEvents(t, events, "db.init", "db.stop")
		}
	}
}

func TestShutdownContinuesAfterDrainAndStopFailure(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var events []string
	draining, release := make(chan struct{}), make(chan struct{})
	failure := errors.New("排空失败")
	node := di.NewNode()
	register(t, node, di.SingleProvide(supplyProbe(&probe{name: "db", events: &events})))
	register(t, node.Service("player"), di.ScopeProvide(supplyProbe(&probe{name: "player", events: &events,
		hook: func(ctx context.Context, op string) error {
			switch op {
			case "drain":
				close(draining)
				select {
				case <-release:
					return failure
				case <-ctx.Done():
					return ctx.Err()
				}
			case "stop":
				panic("清理异常")
			}
			return nil
		}})))
	if err := app.New(node).Stop(ctx); err == nil {
		t.Fatal("未启动的应用不能停止")
	}
	a := startNode(t, node)
	result := make(chan error, 1)
	go func() { result <- a.Stop(ctx) }()
	select {
	case <-draining:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	short, abort := context.WithCancel(ctx)
	abort()
	if err := a.Stop(short); !errors.Is(err, context.Canceled) {
		t.Fatalf("并发等待应可取消，得到 %v", err)
	}
	close(release)
	if err := <-result; !errors.Is(err, failure) || !strings.Contains(err.Error(), "清理异常") {
		t.Fatalf("清理错误不完整：%v", err)
	}
	checkEvents(t, events, "db.init", "db.start", "player.init", "player.start", "player.drain", "db.drain", "player.stop", "db.stop")
}

func TestOnlyOneApplicationOwnsNode(t *testing.T) {
	node := di.NewNode()
	var events []string
	register(t, node, di.SingleProvide(supplyProbe(&probe{name: "db", events: &events})))
	a := startNode(t, node)
	ctx := context.Background()
	if err := app.New(node).Start(ctx); err == nil {
		t.Fatal("节点不能被重复接管")
	}
	checkEvents(t, events, "db.init", "db.start")
	if err := a.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	checkEvents(t, events, "db.init", "db.start", "db.drain", "db.stop")
}
