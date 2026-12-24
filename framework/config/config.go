// config 包读取 YAML，按节点和服务的依赖声明装配并热更新配置。
package config

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"reflect"
	"sync"
	"sync/atomic"
	"time"

	"go.yaml.in/yaml/v3"
)

// Config 管理一个配置文件。加载后通过指针共享，不可复制。
type Config struct {
	path     string
	mu       sync.Mutex // 只保护订阅变更、轮询状态和快照发布。
	reloadMu sync.Mutex // 串行执行解析与校验，取消订阅无需等待。
	current  atomic.Pointer[snapshot]
	interval time.Duration
	stop     chan struct{}
}

// 发布后不再修改。配置原文用于识别内容未变化的轮询。
type snapshot struct {
	data     []byte
	sections map[string]yaml.Node
	values   map[subscription]any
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
	cfg := &Config{path: path, interval: time.Second}
	cfg.current.Store(doc)
	return cfg, nil
}

func parse(path string, data []byte) (*snapshot, error) {
	doc := &snapshot{data: data, values: make(map[subscription]any)}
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

func (s Section[T]) decode(path string, doc *snapshot) (result *T, err error) {
	// 自定义反序列化与校验发生异常时，首次构建和热更新都应返回配置段名称。
	defer func() {
		if cause := recover(); cause != nil {
			err = fmt.Errorf("config: %s: section %q: decode panic: %v", path, s, cause)
		}
	}()
	if reflect.TypeFor[T]().Kind() != reflect.Struct {
		return nil, fmt.Errorf("config: section %q requires a struct type, got %v", s, reflect.TypeFor[T]())
	}
	node, ok := doc.sections[string(s)]
	if !ok {
		return nil, fmt.Errorf("config: %s: missing section %q", path, s)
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
