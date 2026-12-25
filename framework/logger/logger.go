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

// Config 对应 YAML 中的日志配置段。除 Async 和 QueueSize 外，其他字段均支持热更新。
type Config struct {
	// Level 指定最低输出级别，可选 debug、info、warn、error，默认 info。
	Level slog.Level `yaml:"level"`
	// Format 指定输出格式，留空时单点使用 text，集群使用 json。
	Format string `yaml:"format"`
	// Async 控制是否异步写入。nil 表示单点同步、集群异步，修改后需重启。
	Async *bool `yaml:"async"`
	// QueueSize 指定异步队列最多容纳的日志条数，0 表示 8192 条，修改后需重启。
	QueueSize int `yaml:"queue_size"`
	// BatchSize 指定异步写入时每批最多处理的日志条数，0 表示 256 条。
	BatchSize int `yaml:"batch_size"`
	// FlushInterval 指定异步队列持续积压时的缓冲区刷新间隔，0 表示 50ms。队列空闲时立即刷新。
	FlushInterval time.Duration `yaml:"flush_interval"`
	// ShutdownTimeout 指定 Close 等待写入和刷新完成的最长时间，0 表示 5s。超时后后台仍可能继续写入。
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
	*slog.Logger         // 提供标准日志方法和 With、WithGroup 等派生接口。
	out          *output // 当前实例及其派生日志共享的输出和统计状态。
	cancel       func()  // 关闭时取消日志配置的变更订阅。
}

// Constructor 供 di.Single[*logger.Logger]() 使用，默认写入标准输出。
func (l *Logger) Constructor(mode app.Mode, cfg *config.Live[Config]) error {
	return l.init(mode, cfg, os.Stdout)
}

// Factory 用于指定外部输出，例如 di.SingleProvide(logger.Factory{Writer: w})。
// Writer 由调用方持有，日志关闭时只刷新缓冲区。
type Factory struct {
	// Writer 指定日志写入目标，由调用方负责关闭。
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
