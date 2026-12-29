package config_test

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/mimis-s/mote/framework/config"
)

func writeConfig(t *testing.T, data string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "node.yaml")
	if err := os.WriteFile(path, []byte(data), 0600); err != nil {
		t.Fatal(err)
	}
	return path
}

type playerConfig struct {
	Timeout time.Duration `yaml:"timeout"` // 用于验证时长解码和配置校验的超时时间。
	Zones   []int         `yaml:"zones"`   // 用于检查列表解码及更新的区服编号。
}

var errTimeout = errors.New("超时必须大于零")

func (c *playerConfig) Validate() error {
	if c.Timeout <= 0 {
		return errTimeout
	}
	return nil
}

func TestReadStartupConfig(t *testing.T) {
	path := writeConfig(t, "player:\n  timeout: 1s\nnode:\n  player:\n    timeout: 2s\n  unused: true\n")
	file, err := config.Load(path)
	if err != nil {
		t.Fatal(err)
	}
	top, err := config.Read[playerConfig](file, "player")
	if err != nil || top.Timeout != time.Second {
		t.Fatal(top, err)
	}
	first, err := config.Read[playerConfig](file, "node.player")
	if err != nil || first.Timeout != 2*time.Second {
		t.Fatal(first, err)
	}
	// 未订阅的启动配置不参与热更新，重新读取时才校验新值。
	if err := os.WriteFile(path, []byte("node:\n  player:\n    timeout: 0s\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := file.Reload(); err != nil || first.Timeout != 2*time.Second {
		t.Fatal(first, err)
	}
	if _, err := config.Read[playerConfig](file, "node.player"); !errors.Is(err, errTimeout) {
		t.Fatal(err)
	}
}

func TestReadInvalidPath(t *testing.T) {
	if _, err := config.Read[playerConfig](nil, "node.player"); err == nil {
		t.Fatal("未加载配置")
	}
	for _, data := range []string{
		"node: invalid", "node: {}", "node: {player: 10}",
		"node: {player: {typo: 1}}", "node: {player: {}, player: {timeout: 2s}}",
	} {
		file, err := config.Load(writeConfig(t, data))
		if err != nil {
			t.Fatal(err)
		}
		for _, path := range []string{"node.player", "node.", "node..player", "", "missing"} {
			if _, err := config.Read[playerConfig](file, path); err == nil {
				t.Fatalf("不应接受路径 %q 的配置 %q", path, data)
			}
		}
	}
}

func TestSectionDefaults(t *testing.T) {
	s := config.Section[playerConfig]("player")
	defaults := func() playerConfig { return playerConfig{Timeout: time.Second, Zones: []int{5}} }
	for _, arg := range []*config.Config{nil, loadConfig(t, writeConfig(t, "node: {}"), 0)} {
		if _, err := s.Constructor(arg); err == nil {
			t.Fatal("必填段不能被省略")
		}
		live, err := s.WithDefaults(arg, defaults)
		if err != nil {
			t.Fatal(err)
		}
		if live.Get().Timeout != time.Second || len(live.Get().Zones) != 1 {
			t.Fatal(live.Get())
		}
		if err := live.Close(); err != nil || live.Get() != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.WithDefaults(nil, nil); err == nil {
		t.Fatal("缺少默认值工厂")
	}
	if _, err := s.WithDefaults(&config.Config{}, defaults); err == nil {
		t.Fatal("意外接受未加载的文件")
	}
	if _, err := s.WithDefaults(nil, func() playerConfig { return playerConfig{} }); !errors.Is(err, errTimeout) {
		t.Fatal("未校验默认值", err)
	}
}

func TestConfigSnapshot(t *testing.T) {
	path := writeConfig(t, "player: {timeout: 2s, zones: [1, 2]}\nworld: {timeout: invalid}")
	cfg := loadConfig(t, path, 0)
	if err := os.WriteFile(path, []byte("player: {}"), 0600); err != nil {
		t.Fatal(err)
	}

	first := subscribe(t, cfg, "player").Get()
	if first.Timeout != 2*time.Second || len(first.Zones) != 2 {
		t.Fatalf("配置值有误，得到 %+v", first)
	}
	second := subscribe(t, cfg, "player").Get()
	if second == first || second.Zones[0] != 1 || &first.Zones[0] == &second.Zones[0] {
		t.Fatalf("重复构建应从快照独立解析，得到 %+v", second)
	}
}

func TestRejectInvalidDocument(t *testing.T) {
	if _, err := config.Load(filepath.Join(t.TempDir(), "missing")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("应保留文件错误，得到 %v", err)
	}
	for _, data := range []string{"", "null", "{}", "[]", "player: [", "player: {}\nplayer: {}", "player: {}\n---\nworld: {}"} {
		t.Run(data, func(t *testing.T) {
			path := writeConfig(t, data)
			if cfg, err := config.Load(path); cfg != nil || err == nil || !strings.Contains(err.Error(), path) {
				t.Fatalf("应返回包含路径的错误，得到 %v, %v", cfg, err)
			}
		})
	}
}

func TestRejectInvalidSection(t *testing.T) {
	for name, data := range map[string]string{
		"缺少配置段": "world: {}",
		"空值":    "player: null",
		"错误结构":  "player: [1]",
		"拼错字段":  "player: {timeout: 1s, zone: 2}",
		"重复字段":  "player: {timeout: 1s, timeout: 2s}",
		"错误类型":  "player: {timeout: bad}",
		"业务校验":  "player: {timeout: 0s}",
	} {
		t.Run(name, func(t *testing.T) {
			path := writeConfig(t, data)
			cfg, err := config.Load(path)
			if err != nil {
				t.Fatal(err)
			}
			value, err := config.Section[playerConfig]("player").Constructor(cfg)
			if value != nil || err == nil || !strings.Contains(err.Error(), path) || !strings.Contains(err.Error(), "player") {
				t.Fatalf("应返回包含路径和配置段的错误，得到 %v, %v", value, err)
			}
			if name == "业务校验" && !errors.Is(err, errTimeout) {
				t.Fatalf("原始校验错误丢失，得到 %v", err)
			}
		})
	}
}
