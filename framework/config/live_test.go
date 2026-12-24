package config_test

import (
	"context"
	"errors"
	"os"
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
	type nodeConfig struct{ Zone string }
	path := writeConfig(t, "node: {zone: east}\nplayer: {timeout: 1s}\nworld: {timeout: 2s}")
	cfg, err := config.Load(path)
	if err != nil {
		t.Fatal(err)
	}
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
	if err := a.StopService(ctx, "player"); err != nil || player.Get() != nil {
		t.Fatalf("停服应取消玩家配置订阅，得到 %v", err)
	}
	// 已停止的服务不再参与校验，轮询应能识别原路径上的替换文件。
	replacement := writeConfig(t, "node: {zone: west}\nworld: {timeout: 5s}")
	if err := os.Rename(replacement, path); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(3 * time.Second)
	for world.Get().Timeout != 5*time.Second || settings.Get().Zone != "west" {
		if time.Now().After(deadline) {
			t.Fatal("等待自动热更新超时")
		}
		time.Sleep(5 * time.Millisecond)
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
type slowConfig struct{ Block bool }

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
