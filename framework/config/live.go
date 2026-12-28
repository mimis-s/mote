// live.go 管理类型化配置的读取、发布和变更通知。
package config

import (
	"bytes"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"reflect"
	"slices"
	"sync/atomic"
	"time"
)

// Live 持有一个配置段的只读快照。由 DI 创建并按作用域释放，使用时只传指针。
type Live[T any] struct {
	cfg       *Config           // 负责重载文件和分发通知的配置对象。
	section   Section[T]        // 本次订阅的配置段名称。
	defaults  func() T          // 可选段每次解码前创建全新的默认值。
	value     atomic.Pointer[T] // 最新通过校验的只读配置，关闭订阅后为 nil。
	listeners []*listener[T]    // 按注册顺序保存的变更监听器。
}

type listener[T any] struct {
	fn func(old, next *T) // 接收变更前后的配置，取消监听时置空。
}

type subscription interface {
	prepare(*snapshot) (publish func(), err error)
}

var errNotLoaded = errors.New("config: configuration not loaded")

// Constructor 先校验当前值，再订阅后续更新。
func (s Section[T]) Constructor(cfg *Config) (*Live[T], error) {
	if cfg == nil || cfg.path == "" {
		return nil, errNotLoaded
	}
	return s.subscribe(cfg, nil)
}

// WithDefaults 允许省略文件、整个段或部分字段，显式配置仍严格解码和校验。
// 每次解码都从新的默认值开始，删除字段会恢复默认值。
func (s Section[T]) WithDefaults(cfg *Config, defaults func() T) (*Live[T], error) {
	if defaults == nil {
		return nil, errors.New("config: missing defaults")
	}
	if cfg == nil {
		cfg = &Config{current: &snapshot{}}
	}
	return s.subscribe(cfg, defaults)
}

func (s Section[T]) subscribe(cfg *Config, defaults func() T) (*Live[T], error) {
	cfg.reloadMu.Lock()
	defer cfg.reloadMu.Unlock()
	if cfg.current == nil {
		return nil, errNotLoaded
	}
	value, err := s.decode(cfg.path, cfg.current, defaults)
	if err != nil {
		return nil, err
	}
	live := &Live[T]{cfg: cfg, section: s, defaults: defaults}
	live.value.Store(value)
	cfg.mu.Lock()
	defer cfg.mu.Unlock()
	cfg.subs = append(cfg.subs, live)
	if len(cfg.subs) == 1 {
		cfg.resetPolling()
	}
	return live, nil
}

// Get 只做一次原子读取，关闭后返回 nil。一次业务操作应复用同一次读取的结果。
func (l *Live[T]) Get() *T {
	return l.value.Load()
}

// OnChange 订阅以后的值变化，返回可重复调用的取消函数。
// 回调按注册顺序接收只读的旧值和新值。取消不会打断已经开始的回调。
func (l *Live[T]) OnChange(fn func(old, next *T)) func() {
	c := l.cfg
	c.mu.Lock()
	defer c.mu.Unlock()
	if fn == nil || l.Get() == nil {
		return func() {}
	}
	h := &listener[T]{fn: fn}
	l.listeners = append(l.listeners, h)
	return func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		if h.fn != nil {
			h.fn = nil
			l.listeners = slices.DeleteFunc(l.listeners, func(item *listener[T]) bool { return item == h })
		}
	}
}

// 先解码和校验，等所有活跃段都通过后，才在持有 mu 时执行返回的发布操作。
func (l *Live[T]) prepare(doc *snapshot) (func(), error) {
	old := l.Get()
	if old == nil {
		return nil, nil
	}
	next, err := l.section.decode(l.cfg.path, doc, l.defaults)
	if err != nil {
		if l.Get() == nil {
			return nil, nil
		}
		return nil, err
	}
	if reflect.DeepEqual(old, next) {
		return nil, nil
	}
	return func() {
		if l.Get() == nil {
			return
		}
		l.value.Store(next)
		for _, h := range l.listeners {
			l.cfg.pending = append(l.cfg.pending, func() {
				l.cfg.mu.Lock()
				fn := h.fn
				l.cfg.mu.Unlock()
				if fn != nil {
					l.call(fn, old, next)
				}
			})
		}
	}, nil
}

// 回调发生在配置发布后。单个回调异常不回滚配置，也不影响后续回调。
func (l *Live[T]) call(fn func(*T, *T), old, next *T) {
	defer func() {
		if cause := recover(); cause != nil {
			slog.Error("配置变更回调异常", "section", string(l.section), "panic", cause)
		}
	}()
	fn(old, next)
}

// Close 由 DI 在作用域释放时调用，同时取消尚未执行的回调。
func (l *Live[T]) Close() error {
	c := l.cfg
	c.mu.Lock()
	defer c.mu.Unlock()
	if l.value.Swap(nil) == nil {
		return nil
	}
	for _, h := range l.listeners {
		h.fn = nil
	}
	l.listeners = nil
	c.subs = slices.DeleteFunc(c.subs, func(s subscription) bool { return s == l })
	if len(c.subs) == 0 {
		c.resetPolling()
	}
	return nil
}

// SetReloadInterval 调整自动检查间隔，默认五秒。设为零后只允许手动重载。
func (c *Config) SetReloadInterval(interval time.Duration) error {
	if c == nil || c.path == "" {
		return errNotLoaded
	}
	if interval < 0 {
		return errors.New("config: negative reload interval")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.interval != interval {
		c.interval = interval
		c.resetPolling()
	}
	return nil
}

// 在持锁时调用。一个配置文件的所有订阅共享轮询，最后一个订阅关闭后停止。
func (c *Config) resetPolling() {
	if c.stop != nil {
		close(c.stop)
		c.stop = nil
	}
	if c.interval > 0 && len(c.subs) > 0 {
		c.stop = make(chan struct{})
		go c.poll(c.stop, c.interval)
	}
}

func (c *Config) poll(stop chan struct{}, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	var lastError string
	for {
		select {
		case <-stop:
			return
		case <-ticker.C:
			err := c.reload(stop)
			if err == nil {
				lastError = ""
			} else if err.Error() != lastError {
				lastError = err.Error()
				slog.Error("配置热更新失败，继续使用原配置", "error", err)
			}
		}
	}
}

// Reload 同步读取并校验文件。全部校验通过后逐段原子替换，最后派发变更通知。
// 已有回调在执行时，新通知会排在其后，Reload 不等待这些回调。
func (c *Config) Reload() error {
	if c == nil || c.path == "" {
		return errNotLoaded
	}
	return c.reload(nil)
}

func (c *Config) reload(stop <-chan struct{}) error {
	c.reloadMu.Lock()
	err := c.refresh(stop)
	c.reloadMu.Unlock()
	if err == nil {
		c.notify()
	}
	return err
}

func (c *Config) refresh(stop <-chan struct{}) error {
	select {
	case <-stop:
		return nil
	default:
	}
	data, err := os.ReadFile(c.path)
	if err != nil {
		return fmt.Errorf("config: %w", err)
	}
	if bytes.Equal(data, c.current.data) {
		return nil
	}
	next, err := parse(c.path, data)
	if err != nil {
		return err
	}
	c.mu.Lock()
	subs := slices.Clone(c.subs)
	c.mu.Unlock()
	var changes []func()
	for _, sub := range subs {
		publish, err := sub.prepare(next)
		if err != nil {
			return err
		}
		if publish != nil {
			changes = append(changes, publish)
		}
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	if stop != nil && c.stop != stop {
		return nil
	}
	c.current = next
	for _, publish := range changes {
		publish()
	}
	return nil
}

// 回调期间不持有任何配置锁。并发或回调内触发的重载由当前派发者按批次继续处理。
func (c *Config) notify() {
	c.mu.Lock()
	if c.notifying || len(c.pending) == 0 {
		c.mu.Unlock()
		return
	}
	c.notifying = true
	for len(c.pending) > 0 {
		batch := c.pending
		c.pending = nil
		c.mu.Unlock()
		for _, call := range batch {
			call()
		}
		c.mu.Lock()
	}
	c.notifying = false
	c.mu.Unlock()
}
