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
