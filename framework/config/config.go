// config 包读取 YAML，按节点和服务的依赖声明装配并热更新配置。
package config

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"reflect"
	"strings"
	"sync"
	"time"

	"go.yaml.in/yaml/v3"
)

// Config 管理一个配置文件。加载后通过指针共享，不可复制。
type Config struct {
	path      string         // 初次加载和后续重载使用的 YAML 文件路径。
	mu        sync.Mutex     // 保护订阅列表、轮询状态、快照发布和待执行的通知。
	reloadMu  sync.Mutex     // 串行执行解析与校验，取消订阅无需等待。
	current   *snapshot      // 由 reloadMu 保护，业务读取直接使用 Live 内的原子指针。
	subs      []subscription // 重载时需要一起校验和发布的活跃订阅。
	pending   []func()       // 快照发布后等待在锁外执行的变更回调。
	notifying bool           // 标记是否正在分发通知，避免并发或嵌套分发。
	interval  time.Duration  // 文件轮询间隔，默认 5 秒，设为 0 时仅手动重载。
	stop      chan struct{}  // 关闭时终止本轮轮询，并阻止旧轮询发布配置。
}

// 发布后不再修改。配置原文用于识别内容未变化的轮询。
type snapshot struct {
	data     []byte               // 配置原文，用于跳过内容未变的重载。
	sections map[string]yaml.Node // 按顶层配置段名称索引的 YAML 节点，订阅时按类型解码。
}

// Load 只读取一份 YAML 文档。具体配置段延迟到使用时再做类型检查。
func Load(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("config: %w", err)
	}
	doc, err := parse(path, data)
	if err != nil {
		return nil, err
	}
	return &Config{path: path, current: doc, interval: 5 * time.Second}, nil
}

func parse(path string, data []byte) (*snapshot, error) {
	doc := &snapshot{data: data}
	decoder := yaml.NewDecoder(bytes.NewReader(data))
	err := decoder.Decode(&doc.sections)
	if errors.Is(err, io.EOF) || (err == nil && len(doc.sections) == 0) {
		return nil, fmt.Errorf("config: %s: empty configuration", path)
	}
	if err != nil {
		return nil, fmt.Errorf("config: %s: %w", path, err)
	}
	if err := decoder.Decode(&yaml.Node{}); !errors.Is(err, io.EOF) {
		if err == nil {
			err = errors.New("multiple YAML documents")
		}
		return nil, fmt.Errorf("config: %s: %w", path, err)
	}
	return doc, nil
}

// Validator 是配置结构体可选的业务校验接口。
type Validator interface {
	Validate() error
}

// Section 是配置段的 DI 构造器。T 使用结构体类型，组件接收 *Live[T]。
// 例如 di.ScopeProvide(config.Section[PlayerConfig]("player"))。
type Section[T any] string

// Read 按点分隔的路径读取一次当前配置，例如 redis.session。不建立订阅或启动轮询。
func Read[T any](cfg *Config, path string) (*T, error) {
	if cfg == nil {
		return nil, errNotLoaded
	}
	cfg.reloadMu.Lock()
	doc := cfg.current
	cfg.reloadMu.Unlock()
	if doc == nil {
		return nil, errNotLoaded
	}
	// 快照发布后只读，解码与业务校验无需持有重载锁。
	sections := doc.sections
	for rest := path; ; {
		key, next, nested := strings.Cut(rest, ".")
		node, ok := sections[key]
		if !ok || key == "" {
			return nil, fmt.Errorf("config: %s: missing section %q", cfg.path, path)
		}
		if !nested {
			return Section[T](path).decodeNode(cfg.path, node, nil)
		}
		sections = nil
		if err := node.Decode(&sections); err != nil {
			return nil, fmt.Errorf("config: %s: section %q: %w", cfg.path, path, err)
		}
		rest = next
	}
}

func (s Section[T]) decode(path string, doc *snapshot, defaults func() T) (result *T, err error) {
	node, ok := doc.sections[string(s)]
	if !ok && defaults != nil {
		node, ok = yaml.Node{Kind: yaml.MappingNode, Tag: "!!map"}, true
	}
	if !ok {
		return nil, fmt.Errorf("config: %s: missing section %q", path, s)
	}
	return s.decodeNode(path, node, defaults)
}

func (s Section[T]) decodeNode(path string, node yaml.Node, defaults func() T) (result *T, err error) {
	// 自定义反序列化与校验发生异常时，首次构建和热更新都应返回配置段名称。
	defer func() {
		if cause := recover(); cause != nil {
			err = fmt.Errorf("config: %s: section %q: decode panic: %v", path, s, cause)
		}
	}()
	if reflect.TypeFor[T]().Kind() != reflect.Struct {
		return nil, fmt.Errorf("config: section %q requires a struct type, got %v", s, reflect.TypeFor[T]())
	}
	if node.Kind != yaml.MappingNode {
		return nil, fmt.Errorf("config: %s: section %q must be a mapping", path, s)
	}

	// Node.Decode 无法开启严格字段检查，单独编码本段后交给严格解码器。
	data, err := yaml.Marshal(&node)
	if err != nil {
		return nil, fmt.Errorf("config: %s: section %q: %w", path, s, err)
	}
	decoder := yaml.NewDecoder(bytes.NewReader(data))
	decoder.KnownFields(true)
	value := new(T)
	if defaults != nil {
		*value = defaults()
	}
	if err := decoder.Decode(value); err != nil {
		return nil, fmt.Errorf("config: %s: section %q: %w", path, s, err)
	}
	if v, ok := any(value).(Validator); ok {
		if err := v.Validate(); err != nil {
			return nil, fmt.Errorf("config: %s: section %q: %w", path, s, err)
		}
	}
	return value, nil
}
