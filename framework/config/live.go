package config

import (
	"bytes"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"os"
	"time"
)

// Live 持有订阅关系。同名配置可以被不同作用域独立订阅和释放。
type Live[T any] struct {
	cfg     *Config
	section Section[T]
}

type subscription interface {
	decode(*snapshot) (any, error)
}

func (l *Live[T]) decode(doc *snapshot) (any, error) {
	return l.section.decode(l.cfg.path, doc)
}

// Constructor 先校验当前值，再订阅后续更新。
func (s Section[T]) Constructor(cfg *Config) (*Live[T], error) {
	if cfg == nil || cfg.current.Load() == nil {
		return nil, errors.New("config: configuration not loaded")
	}
	cfg.reloadMu.Lock()
	defer cfg.reloadMu.Unlock()
	live := &Live[T]{cfg: cfg, section: s}
	value, err := live.decode(cfg.current.Load())
	if err != nil {
		return nil, err
	}
	cfg.mu.Lock()
	defer cfg.mu.Unlock()
	next := *cfg.current.Load()
	next.values = maps.Clone(next.values)
	next.values[live] = value
	cfg.current.Store(&next)
	if len(next.values) == 1 {
		cfg.resetPolling()
	}
	return live, nil
}

// Get 无锁获取当前只读配置，关闭后返回 nil。一次业务操作应复用同一次读取的结果。
func (l *Live[T]) Get() *T {
	value, _ := l.cfg.current.Load().values[l].(*T)
	return value
}

// Close 取消订阅。由 DI 在作用域释放时自动调用。
func (l *Live[T]) Close() error {
	l.cfg.mu.Lock()
	defer l.cfg.mu.Unlock()
	current := l.cfg.current.Load()
	if _, ok := current.values[l]; !ok {
		return nil
	}
	next := *current
	next.values = maps.Clone(current.values)
	delete(next.values, l)
	l.cfg.current.Store(&next)
	if len(next.values) == 0 {
		l.cfg.resetPolling()
	}
	return nil
}

// SetReloadInterval 调整自动检查间隔，默认一秒。设为零后只允许手动重载。
func (c *Config) SetReloadInterval(interval time.Duration) error {
	if c == nil || c.current.Load() == nil {
		return errors.New("config: configuration not loaded")
	}
	if interval < 0 {
		return errors.New("config: negative reload interval")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.interval = interval
	c.resetPolling()
	return nil
}

// 在持锁时调用。一个配置文件的所有订阅共享轮询，最后一个订阅关闭后停止。
func (c *Config) resetPolling() {
	if c.stop != nil {
		close(c.stop)
		c.stop = nil
	}
	if c.interval > 0 && len(c.current.Load().values) > 0 {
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

// Reload 从原路径重新读取文件。所有活跃订阅都校验通过后，一次性切换快照。
// 文件内容未变时保留当前对象，加载或校验失败时返回错误并继续使用原快照。
func (c *Config) Reload() error {
	if c == nil || c.current.Load() == nil {
		return errors.New("config: configuration not loaded")
	}
	return c.reload(nil)
}

func (c *Config) reload(stop <-chan struct{}) error {
	c.reloadMu.Lock()
	defer c.reloadMu.Unlock()
	select {
	case <-stop:
		return nil
	default:
	}
	data, err := os.ReadFile(c.path)
	if err != nil {
		return fmt.Errorf("config: %w", err)
	}
	if bytes.Equal(data, c.current.Load().data) {
		return nil
	}
	next, err := parse(c.path, data)
	if err != nil {
		return err
	}
	// 校验期间只能减少订阅。已关闭的服务既不阻止更新，也不能重新出现在快照中。
	for sub := range c.current.Load().values {
		value, err := sub.decode(next)
		if err != nil {
			if _, active := c.current.Load().values[sub]; active {
				return err
			}
			continue
		}
		next.values[sub] = value
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if stop != nil && c.stop != stop {
		return nil
	}
	active := c.current.Load().values
	for sub := range next.values {
		if _, ok := active[sub]; !ok {
			delete(next.values, sub)
		}
	}
	c.current.Store(next)
	return nil
}
