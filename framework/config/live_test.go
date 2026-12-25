package config_test

import (
	"context"
	"errors"
	"os"
	"reflect"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/mimis-s/mote/framework/app"
	"github.com/mimis-s/mote/framework/config"
	"github.com/mimis-s/mote/framework/di"
)

func loadConfig(t *testing.T, path string, interval time.Duration) *config.Config {
	t.Helper()
	cfg, err := config.Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := cfg.SetReloadInterval(interval); err != nil {
		t.Fatal(err)
	}
	return cfg
}

func updateFile(t *testing.T, path, data string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(data), 0600); err != nil {
		t.Fatal(err)
	}
}

func subscribe(t *testing.T, cfg *config.Config, name string) *config.Live[playerConfig] {
	t.Helper()
	live, err := config.Section[playerConfig](name).Constructor(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = live.Close() })
	return live
}

func TestReloadPublishesAllOrNothing(t *testing.T) {
	path := writeConfig(t, "player: {timeout: 1s}\nworld: {timeout: 2s}")
	cfg := loadConfig(t, path, 0)
	player := subscribe(t, cfg, "player")
	world := subscribe(t, cfg, "world")
	first, second := player.Get(), world.Get()
	if err := cfg.Reload(); err != nil || player.Get() != first || world.Get() != second {
		t.Fatalf("文件未变时应复用原对象，得到 %v", err)
	}
	var err error
	for _, data := range []string{
		"player: [",
		"player: {timeout: 3s}",
		"player: {timeout: 3s}\nworld: {timeout: 4s, unknown: 1}",
		"player: {timeout: 3s}\nworld: {timeout: 0s}",
	} {
		updateFile(t, path, data)
		err = cfg.Reload()
		if err == nil || player.Get() != first || world.Get() != second {
			t.Fatalf("无效更新不应替换任何配置，得到 %v", err)
		}
	}
	if !errors.Is(err, errTimeout) {
		t.Fatalf("应保留业务校验错误，得到 %v", err)
	}
	updateFile(t, path, "player: {timeout: 3s}\nworld: {timeout: 4s}")
	if err := cfg.Reload(); err != nil {
		t.Fatal(err)
	}
	if player.Get().Timeout != 3*time.Second || world.Get().Timeout != 4*time.Second {
		t.Fatal("修复后所有订阅都应更新")
	}
	if first.Timeout != time.Second || second.Timeout != 2*time.Second {
		t.Fatal("更新不得修改已交付的旧快照")
	}
}

func TestAutoReloadAndServiceClose(t *testing.T) {
	type nodeConfig struct {
		Zone string // 用于验证节点共享配置更新的区服标识。
	}
	path := writeConfig(t, "node: {zone: east}\nplayer: {timeout: 1s}\nworld: {timeout: 2s}")
	cfg := loadConfig(t, path, 10*time.Millisecond)
	node := di.NewNode()
	if err := node.Add(di.Supply(cfg), di.SingleProvide(config.Section[nodeConfig]("node"))); err != nil {
		t.Fatal(err)
	}
	playerScope, worldScope := node.Service("player"), node.Service("world")
	for name, scope := range map[string]*di.Container{"player": playerScope, "world": worldScope} {
		if err := scope.Add(di.ScopeProvide(config.Section[playerConfig](name))); err != nil {
			t.Fatal(err)
		}
	}
	ctx := context.Background()
	a := app.New(node)
	if err := a.Start(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = a.Stop(ctx) })
	settings, err := di.Resolve[*config.Live[nodeConfig]](node)
	if err != nil {
		t.Fatal(err)
	}
	for _, scope := range []*di.Container{playerScope, worldScope} {
		if inherited, err := di.Resolve[*config.Live[nodeConfig]](scope); err != nil || inherited != settings {
			t.Fatalf("未覆盖时服务应继承同一个节点配置，得到 %v", err)
		}
	}
	player, err := di.Resolve[*config.Live[playerConfig]](playerScope)
	if err != nil {
		t.Fatal(err)
	}
	world, err := di.Resolve[*config.Live[playerConfig]](worldScope)
	if err != nil {
		t.Fatal(err)
	}
	changed := make(chan time.Duration, 1)
	world.OnChange(func(_, next *playerConfig) { changed <- next.Timeout })
	if err := a.StopService(ctx, "player"); err != nil || player.Get() != nil {
		t.Fatalf("停服应取消玩家配置订阅，得到 %v", err)
	}
	// 已停止的服务不再参与校验，轮询应能识别原路径上的替换文件。
	replacement := writeConfig(t, "node: {zone: west}\nworld: {timeout: 5s}")
	if err := os.Rename(replacement, path); err != nil {
		t.Fatal(err)
	}
	select {
	case timeout := <-changed:
		if timeout != 5*time.Second || world.Get().Timeout != timeout || settings.Get().Zone != "west" {
			t.Fatal("通知前应完成所有配置段的更新")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("等待自动热更新超时")
	}
	if err := a.Stop(ctx); err != nil || world.Get() != nil || settings.Get() != nil {
		t.Fatalf("应用关闭应取消剩余订阅，得到 %v", err)
	}
}

func TestServiceOverrideKeepsNodeConfig(t *testing.T) {
	path := writeConfig(t, "default: {timeout: 1s}\nplayer: {timeout: 2s}")
	cfg := loadConfig(t, path, 0)
	node := di.NewNode()
	player := node.Service("player")
	world := node.Service("world")
	if err := node.Add(di.Supply(cfg), di.SingleProvide(config.Section[playerConfig]("default"))); err != nil {
		t.Fatal(err)
	}
	if err := player.Add(di.ScopeProvide(config.Section[playerConfig]("player"))); err != nil {
		t.Fatal(err)
	}
	if err := node.Build(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = node.Close() })
	get := func(scope *di.Container) *config.Live[playerConfig] {
		t.Helper()
		value, err := di.Resolve[*config.Live[playerConfig]](scope)
		if err != nil {
			t.Fatal(err)
		}
		return value
	}
	shared, override := get(node), get(player)
	if get(world) != shared || shared == override {
		t.Fatal("只有玩家服务应持有独立配置")
	}
	updateFile(t, path, "default: {timeout: 3s}\nplayer: {timeout: 4s}")
	if err := cfg.Reload(); err != nil {
		t.Fatal(err)
	}
	if get(world).Get().Timeout != 3*time.Second || override.Get().Timeout != 4*time.Second {
		t.Fatal("节点配置和服务覆盖应各自更新")
	}
}

func TestConcurrentConfigReads(t *testing.T) {
	path := writeConfig(t, "player: {timeout: 1s, zones: [1]}")
	cfg := loadConfig(t, path, 0)
	live := subscribe(t, cfg, "player")
	var readers sync.WaitGroup
	stop := make(chan struct{})
	defer func() {
		close(stop)
		readers.Wait()
	}()
	for range 4 {
		readers.Add(1)
		go func() {
			defer readers.Done()
			for {
				select {
				case <-stop:
					return
				default:
					value := live.Get()
					if value.Timeout != time.Duration(value.Zones[0])*time.Second {
						t.Error("单次读取出现不同版本的字段")
						return
					}
					runtime.Gosched()
				}
			}
		}()
	}
	for range 5 {
		for _, data := range []string{"player: {timeout: 2s, zones: [2]}", "player: {timeout: 1s, zones: [1]}"} {
			updateFile(t, path, data)
			if err := cfg.Reload(); err != nil {
				t.Fatal(err)
			}
		}
	}
}

func TestIndependentSubscriptions(t *testing.T) {
	path := writeConfig(t, "player: {timeout: 1s}")
	cfg, err := config.Load(path)
	if err != nil {
		t.Fatal(err)
	}
	first, second := subscribe(t, cfg, "player"), subscribe(t, cfg, "player")
	if err := cfg.SetReloadInterval(-time.Second); err == nil {
		t.Fatal("不应接受负数轮询间隔")
	}
	if err := cfg.SetReloadInterval(0); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := first.Close(); err != nil {
			t.Fatal(err)
		}
	}
	updateFile(t, path, "player: {timeout: 3s}")
	if err := cfg.Reload(); err != nil {
		t.Fatal(err)
	}
	if first.Get() != nil || second.Get().Timeout != 3*time.Second {
		t.Fatal("关闭一个订阅不应影响同名的其他订阅")
	}
}

// 只在重载时暂停校验，让测试在校验结束前关闭对应服务。
type slowConfig struct {
	Block bool // 为真时暂停校验，等待测试关闭订阅。
}

var validating = make(chan chan struct{})

func (c *slowConfig) Validate() error {
	if c.Block {
		resume := make(chan struct{})
		validating <- resume
		<-resume
		return errTimeout
	}
	return nil
}

func TestCloseDuringValidation(t *testing.T) {
	path := writeConfig(t, "player: {timeout: 1s}\nworld: {block: false}")
	cfg := loadConfig(t, path, 0)
	player := subscribe(t, cfg, "player")
	world, err := config.Section[slowConfig]("world").Constructor(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = world.Close() })
	updateFile(t, path, "player: {timeout: 2s}\nworld: {block: true}")
	reloaded := make(chan error, 1)
	go func() { reloaded <- cfg.Reload() }()
	var resume chan struct{}
	select {
	case resume = <-validating:
	case err := <-reloaded:
		t.Fatalf("未进入校验就结束了重载，得到 %v", err)
	case <-time.After(3 * time.Second):
		t.Fatal("等待校验超时")
	}
	closed := make(chan error, 1)
	go func() { closed <- world.Close() }()
	select {
	case err := <-closed:
		close(resume)
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		close(resume)
		t.Fatal("取消订阅不应等待业务校验")
	}
	if err := <-reloaded; err != nil {
		t.Fatal(err)
	}
	if world.Get() != nil || player.Get().Timeout != 2*time.Second {
		t.Fatal("已关闭的订阅不能恢复或阻塞其他配置段更新")
	}
}

func TestNotifyOnlyChangedValuesAfterValidation(t *testing.T) {
	path := writeConfig(t, "player: {timeout: 1s, zones: [1]}\nworld: {timeout: 2s}")
	cfg := loadConfig(t, path, 0)
	player := subscribe(t, cfg, "player")
	world := subscribe(t, cfg, "world")
	initial := player.Get()
	var events []string
	player.OnChange(func(old, next *playerConfig) {
		if old != initial || next != player.Get() || world.Get().Timeout != 4*time.Second {
			t.Error("回调应接收确切的前后版本，并能看到同批发布的其他配置")
		}
		events = append(events, "player")
	})
	world.OnChange(func(old, next *playerConfig) { events = append(events, "world") })

	updateFile(t, path, "player: {timeout: 3s}\nworld: {timeout: 0s}")
	if err := cfg.Reload(); !errors.Is(err, errTimeout) || len(events) != 0 || player.Get() != initial {
		t.Fatalf("校验失败不应发布或通知，得到 %v, %v", err, events)
	}
	updateFile(t, path, "player: {zones: [1], timeout: 1000ms}\nworld: {timeout: 3s}")
	if err := cfg.Reload(); err != nil || player.Get() != initial || !reflect.DeepEqual(events, []string{"world"}) {
		t.Fatalf("等价配置应保留原指针且不触发通知，得到 %v, %v", err, events)
	}
	updateFile(t, path, "player: {timeout: 3s}\nworld: {timeout: 4s}")
	for range 2 {
		if err := cfg.Reload(); err != nil {
			t.Fatal(err)
		}
	}
	if !reflect.DeepEqual(events, []string{"world", "player", "world"}) {
		t.Fatalf("应按配置段登记顺序各通知一次，得到 %v", events)
	}
}

func TestNotifyCancelPanicAndNestedReload(t *testing.T) {
	path := writeConfig(t, "player: {timeout: 1s}")
	cfg := loadConfig(t, path, 0)
	live := subscribe(t, cfg, "player")
	var events []string
	var cancel func()
	cancel = live.OnChange(func(_, next *playerConfig) {
		events = append(events, "first")
		cancel()
		cancel()
		updateFile(t, path, "player: {timeout: 3s}")
		if err := cfg.Reload(); err != nil {
			t.Error(err)
		}
	})
	live.OnChange(func(_, _ *playerConfig) { panic("回调异常") })
	live.OnChange(func(old, next *playerConfig) {
		events = append(events, old.Timeout.String()+"->"+next.Timeout.String())
	})
	updateFile(t, path, "player: {timeout: 2s}")
	if err := cfg.Reload(); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(events, []string{"first", "1s->2s", "2s->3s"}) {
		t.Fatalf("同一个批次应通知完毕再执行下一批，得到 %v", events)
	}
}

func TestCloseSkipsPendingCallbacks(t *testing.T) {
	path := writeConfig(t, "player: {timeout: 1s}")
	cfg := loadConfig(t, path, 0)
	live := subscribe(t, cfg, "player")
	entered, resume := make(chan struct{}), make(chan struct{})
	live.OnChange(func(_, _ *playerConfig) {
		close(entered)
		<-resume
	})
	unexpected := make(chan struct{}, 1)
	live.OnChange(func(_, _ *playerConfig) { unexpected <- struct{}{} })
	updateFile(t, path, "player: {timeout: 2s}")
	done := make(chan error, 1)
	go func() { done <- cfg.Reload() }()
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		close(resume)
		t.Fatal("未收到首个通知")
	}
	closed := make(chan error, 1)
	go func() { closed <- live.Close() }()
	select {
	case err := <-closed:
		if err != nil {
			t.Error(err)
		}
	case <-time.After(3 * time.Second):
		t.Error("关闭订阅不应等待回调")
	}
	close(resume)
	if err := <-done; err != nil || live.Get() != nil || len(unexpected) != 0 {
		t.Fatalf("关闭后不应再调用尚未派发的回调，得到 %v", err)
	}
}

func BenchmarkLiveGet(b *testing.B) {
	path := b.TempDir() + "/node.yaml"
	if err := os.WriteFile(path, []byte("player: {timeout: 1s}"), 0600); err != nil {
		b.Fatal(err)
	}
	cfg, err := config.Load(path)
	if err != nil {
		b.Fatal(err)
	}
	if err := cfg.SetReloadInterval(0); err != nil {
		b.Fatal(err)
	}
	live, err := config.Section[playerConfig]("player").Constructor(cfg)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = live.Close() })
	var current *playerConfig
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		current = live.Get()
	}
	runtime.KeepAlive(current)
}
