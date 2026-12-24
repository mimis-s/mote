// logger 包提供启动日志和按节点注入、可热更新的结构化日志。
package logger

import (
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/mimis-s/mote/framework/app"
	"github.com/mimis-s/mote/framework/config"
)

// Config 对应 YAML 中的日志配置段。默认级别为 INFO，输出格式跟随节点模式。
type Config struct {
	Level           slog.Level    `yaml:"level"`
	Format          string        `yaml:"format"`
	Async           *bool         `yaml:"async"`
	QueueSize       int           `yaml:"queue_size"`
	BatchSize       int           `yaml:"batch_size"`
	FlushInterval   time.Duration `yaml:"flush_interval"`
	ShutdownTimeout time.Duration `yaml:"shutdown_timeout"`
}

// Validate 在启动和热更新时检查日志选项。
func (c Config) Validate() error {
	if c.QueueSize < 0 || c.BatchSize < 0 || c.FlushInterval < 0 || c.ShutdownTimeout < 0 {
		return errors.New("logger: queue size, batch size and durations must not be negative")
	}
	switch c.Level {
	case slog.LevelDebug, slog.LevelInfo, slog.LevelWarn, slog.LevelError:
	default:
		return fmt.Errorf("logger: unsupported level %s", c.Level)
	}
	switch c.Format {
	case "", "text", "json":
		return nil
	default:
		return fmt.Errorf("logger: unsupported format %q", c.Format)
	}
}

// Bootstrap 在配置和 DI 可用之前直接向标准错误输出文本日志。
func Bootstrap() *slog.Logger {
	return slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{ReplaceAttr: redact}))
}

// Logger 嵌入标准日志接口。由 DI 按依赖顺序构造，在使用它的组件释放后关闭。
type Logger struct {
	*slog.Logger
	out    *output
	cancel func()
}

// Constructor 供 di.Single[*logger.Logger]() 使用，默认写入标准输出。
func (l *Logger) Constructor(mode app.Mode, cfg *config.Live[Config]) error {
	return l.init(mode, cfg, os.Stdout)
}

// Factory 用于指定外部输出，例如 di.SingleProvide(logger.Factory{Writer: w})。
// Writer 由调用方持有，日志关闭时只刷新缓冲区。
type Factory struct {
	Writer io.Writer
}

func (f Factory) Constructor(mode app.Mode, cfg *config.Live[Config]) (*Logger, error) {
	l := new(Logger)
	if err := l.init(mode, cfg, f.Writer); err != nil {
		return nil, err
	}
	return l, nil
}

func (l *Logger) init(mode app.Mode, cfg *config.Live[Config], w io.Writer) error {
	if w == nil || cfg == nil {
		return errors.New("logger: configuration and writer are required")
	}
	out := &output{writer: w, stderr: os.Stderr, done: make(chan struct{})}
	// 先订阅再读取。初始化和并发回调都在锁内取最新值，避免旧版本覆盖新版本。
	var mu sync.Mutex
	apply := func() {
		mu.Lock()
		defer mu.Unlock()
		if next := cfg.Get(); next != nil {
			out.current.Store(next)
		}
	}
	cancel := cfg.OnChange(func(_, _ *Config) { apply() })
	apply()
	initial := out.current.Load()
	if initial == nil {
		cancel()
		return errors.New("logger: configuration is closed")
	}
	// 输出模式和环形队列容量在构建时确定。其余选项在运行时读取。
	async := mode == app.Cluster
	if initial.Async != nil {
		async = *initial.Async
	}
	if async {
		capacity := initial.QueueSize
		if capacity == 0 {
			capacity = 8192
		}
		out.queue = newQueue(capacity)
	}
	l.out, l.cancel = out, cancel
	l.Logger = slog.New(newHandler(out, mode == app.Cluster)).With("mode", string(mode))
	if async {
		go out.run(time.Now)
	}
	return nil
}

// 仅处理结构化字段。自由文本、错误内容及对象内部仍由业务侧避免写入凭据。
func redact(_ []string, a slog.Attr) slog.Attr {
	switch strings.ToLower(a.Key) {
	case "password", "secret", "token", "access_token", "refresh_token", "authorization", "cookie", "set-cookie", "api_key", "x-api-key":
		a.Value = slog.StringValue("[REDACTED]")
	}
	return a
}
