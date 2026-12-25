package logger_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/mimis-s/mote/framework/app"
	"github.com/mimis-s/mote/framework/config"
	"github.com/mimis-s/mote/framework/di"
	"github.com/mimis-s/mote/framework/logger"
)

func settings(t testing.TB, data string) (*config.Config, func(string) error) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "node.yaml")
	write := func(data string) {
		t.Helper()
		if err := os.WriteFile(path, []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
	}
	write(data)
	cfg, err := config.Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := cfg.SetReloadInterval(0); err != nil {
		t.Fatal(err)
	}
	return cfg, func(data string) error {
		write(data)
		return cfg.Reload()
	}
}

func newLog(t testing.TB, mode app.Mode, out io.Writer, data string) (*logger.Logger, func(string) error) {
	t.Helper()
	cfg, reload := settings(t, data)
	live, err := config.Section[logger.Config]("logger").Constructor(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = live.Close() })
	log, err := (logger.Factory{Writer: out}).Constructor(mode, live)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = log.Close() })
	return log, reload
}

func TestModeAndLiveChanges(t *testing.T) {
	var buf bytes.Buffer
	log, reload := newLog(t, app.Standalone, &buf, "logger: {}")
	child := log.With("service", "player", "Token", "secret-value").WithGroup("request")
	child.Debug("应被过滤")
	child.Info("登录", "player_id", 17, "password", "private")
	line := buf.String()
	if strings.Count(line, "\n") != 1 || !strings.Contains(line, "mode=standalone") ||
		!strings.Contains(line, "request.player_id=17") || strings.Count(line, "[REDACTED]") != 2 ||
		strings.Contains(line, "private") || strings.Contains(line, "secret-value") {
		t.Fatalf("文本字段或过滤有误，得到 %q", line)
	}

	if err := reload("logger: {level: debug, format: json}"); err != nil {
		t.Fatal(err)
	}
	for _, invalid := range []string{"logger: {level: loud}", "logger: {level: error, format: xml}", "logger: {level: INFO+1}"} {
		if err := reload(invalid); err == nil {
			t.Fatalf("应拒绝无效配置 %q", invalid)
		}
	}
	buf.Reset()
	child.Debug("请求", "player_id", 17, "Authorization", "private")
	var record struct {
		Level   string // 热更新后实际输出的日志级别。
		Mode    string // 节点自动附加的运行模式。
		Service string // 派生日志绑定的服务名。
		Token   string // 预期已脱敏的固定令牌字段。
		// Request 保存本次调用写入的请求分组字段。
		Request struct {
			PlayerID      int    `json:"player_id"` // 验证分组后保留的玩家编号。
			Authorization string // 预期已脱敏的请求授权字段。
		}
	}
	if err := json.Unmarshal(buf.Bytes(), &record); err != nil {
		t.Fatal(err)
	}
	if record.Level != "DEBUG" || record.Mode != "standalone" || record.Service != "player" ||
		record.Request.PlayerID != 17 || record.Token != "[REDACTED]" || record.Request.Authorization != "[REDACTED]" {
		t.Fatalf("派生日志丢失字段或未更新，得到 %+v", record)
	}
	if err := reload("logger: {level: warn}"); err != nil {
		t.Fatal(err)
	}
	buf.Reset()
	child.Info("忽略")
	child.Warn("警告")
	if strings.Count(buf.String(), "\n") != 1 || !strings.Contains(buf.String(), "level=WARN") {
		t.Fatalf("恢复默认格式后输出有误 %q", buf.String())
	}
}

type sink struct {
	bytes.Buffer       // 保存输出内容，供测试检查日志行。
	flushes      int   // 记录输出缓冲区的刷新次数。
	failure      error // 模拟刷新失败时返回的错误。
}

func (s *sink) Flush() error {
	s.flushes++
	return s.failure
}

type worker struct {
	log *slog.Logger // 绑定玩家服务名的派生日志。
}

func (w *worker) Constructor(l *logger.Logger) {
	w.log = l.With("service", "player")
	w.log.Info("构建")
}
func (w *worker) Init(context.Context) error  { return nil }
func (w *worker) Start(context.Context) error { w.log.Info("启动"); return nil }
func (w *worker) Stop(context.Context) error  { w.log.Info("停止"); return nil }

func TestServiceInheritsNodeLogger(t *testing.T) {
	ctx := context.Background()
	cfg, reload := settings(t, "logger: {}")
	out := new(sink)
	node := di.NewNode()
	player := node.Service("player")
	if err := node.Add(di.Supply(app.Cluster), di.Supply(cfg),
		di.SingleProvide(config.Section[logger.Config]("logger")),
		di.SingleProvide(logger.Factory{Writer: out})); err != nil {
		t.Fatal(err)
	}
	if err := player.Add(di.Scoped[*worker]()); err != nil {
		t.Fatal(err)
	}
	a := app.New(node)
	if err := a.Start(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = a.Stop(ctx) })
	log, err := di.Resolve[*logger.Logger](node)
	if err != nil {
		t.Fatal(err)
	}
	if inherited, err := di.Resolve[*logger.Logger](player); err != nil || inherited != log {
		t.Fatalf("服务应继承节点日志，得到 %v", err)
	}
	if err := a.StopService(ctx, "player"); err != nil || !log.Enabled(ctx, slog.LevelInfo) {
		t.Fatalf("停止玩家服务不应释放节点日志，得到 %v", err)
	}
	if err := reload("logger: {level: debug}"); err != nil {
		t.Fatal(err)
	}
	log.Debug("节点仍可用")
	if err := a.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	log.Error("已关闭")
	if out.flushes < 1 || strings.Count(out.String(), "\n") != 4 || log.Stats().Written != 4 {
		t.Fatalf("日志释放顺序有误 %q", out.String())
	}
	for _, line := range bytes.Split(bytes.TrimSpace(out.Bytes()), []byte("\n")) {
		if !json.Valid(line) || !bytes.Contains(line, []byte(`"mode":"cluster"`)) {
			t.Fatalf("集群应默认输出 JSON，得到 %q", line)
		}
	}
}

func TestCloseAndFlushFailure(t *testing.T) {
	out := &sink{failure: errors.New("刷新失败")}
	log, reload := newLog(t, app.Cluster, out, "logger: {level: error}")
	derived := log.With("component", "cache")
	for range 2 {
		if err := log.Close(); !errors.Is(err, out.failure) {
			t.Fatalf("应保留刷新错误，得到 %v", err)
		}
	}
	if err := reload("logger: {level: debug}"); err != nil {
		t.Fatal(err)
	}
	derived.Error("不能再写入")
	if out.flushes != 1 || out.Len() != 0 || derived.Enabled(context.Background(), slog.LevelError) {
		t.Fatal("关闭后回调或派生日志仍在工作")
	}
}

func TestConcurrentLoggingAndReload(t *testing.T) {
	var buf bytes.Buffer
	log, reload := newLog(t, app.Cluster, &buf, "logger: {}")
	var group sync.WaitGroup
	for i := range 4 {
		group.Add(1)
		go func() {
			defer group.Done()
			child := log.With("worker", i)
			for n := range 200 {
				child.Info("请求", "n", n)
			}
		}()
	}
	for range 5 {
		for _, data := range []string{"logger: {format: text}", "logger: {format: json}"} {
			if err := reload(data); err != nil {
				t.Error(err)
			}
		}
	}
	group.Wait()
	if err := log.Close(); err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
	if len(lines) != 800 {
		t.Fatalf("实际行数为 %d", len(lines))
	}
	for _, line := range lines {
		if !json.Valid([]byte(line)) && !(strings.HasPrefix(line, "time=") && strings.Contains(line, "msg=请求 mode=cluster worker=")) {
			t.Fatalf("并发写入的记录不完整 %q", line)
		}
	}
}

func TestDefaultLoggerAndServiceOverride(t *testing.T) {
	cfg, reload := settings(t, "logger: {level: warn}\nplayer_log: {level: debug}")
	node := di.NewNode()
	player := node.Service("player")
	if err := node.Add(di.Supply(cfg), di.Supply(app.Standalone),
		di.SingleProvide(config.Section[logger.Config]("logger")), di.Single[*logger.Logger]()); err != nil {
		t.Fatal(err)
	}
	if err := player.Add(di.ScopeProvide(config.Section[logger.Config]("player_log")), di.Scoped[*logger.Logger]()); err != nil {
		t.Fatal(err)
	}
	if err := node.Build(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = node.Close() })
	root, err := di.Resolve[*logger.Logger](node)
	if err != nil {
		t.Fatal(err)
	}
	local, err := di.Resolve[*logger.Logger](player)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if root.Enabled(ctx, slog.LevelDebug) || !local.Enabled(ctx, slog.LevelDebug) {
		t.Fatal("玩家服务的日志级别不应影响节点日志")
	}
	if err := player.Close(); err != nil {
		t.Fatal(err)
	}
	if err := reload("logger: {level: debug}"); err != nil {
		t.Fatal(err)
	}
	if !root.Enabled(ctx, slog.LevelDebug) || local.Enabled(ctx, slog.LevelError) {
		t.Fatal("服务关闭后只有节点日志应继续工作")
	}
}

func TestBuildRollbackFlushesNodeLogger(t *testing.T) {
	cfg, _ := settings(t, "logger: {}")
	out := new(sink)
	a, err := app.NewBuilder().Add(di.Supply(cfg),
		di.SingleProvide(config.Section[logger.Config]("logger")),
		di.SingleProvide(logger.Factory{Writer: out}),
		di.SingleProvide(config.Section[struct{}]("missing"))).Build()
	if err == nil || a != nil || out.flushes != 1 {
		t.Fatalf("构建失败应关闭已构造的日志，得到 %v, %v, %d", a, err, out.flushes)
	}
}

type badWriter struct {
	err error // 模拟主输出写入失败时返回的错误。
}

func (w badWriter) Write([]byte) (int, error) { return 0, w.err }

func TestBootstrapAndWriteFailure(t *testing.T) {
	// 本测试独占进程的标准错误输出，不能并行运行。
	path := filepath.Join(t.TempDir(), "stderr.log")
	file, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	previous := os.Stderr
	os.Stderr = file
	defer func() {
		os.Stderr = previous
		_ = file.Close()
	}()
	logger.Bootstrap().Error("启动失败", "token", "plaintext")
	failure := errors.New("写入失败")
	log, _ := newLog(t, app.Standalone, badWriter{failure}, "logger: {}")
	log.Error("降级输出", "cookie", "plaintext")
	if err := log.Close(); !errors.Is(err, failure) {
		t.Fatalf("关闭时应返回写入错误，得到 %v", err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	text := string(data)
	if !strings.Contains(text, "启动失败") || !strings.Contains(text, "降级输出") ||
		strings.Contains(text, "plaintext") || strings.Count(text, "[REDACTED]") != 2 {
		t.Fatalf("标准错误输出有误 %q", text)
	}
}

// 用受控的慢输出阻塞首批写入，后续日志必须能够继续入队。
type blockedSink struct {
	first   sync.Once     // 保证只阻塞第一次写入。
	entered chan struct{} // 关闭时通知测试首批写入已开始。
	release chan struct{} // 关闭时允许阻塞中的首批写入继续。
	buf     bytes.Buffer  // 保存解除阻塞后实际写出的内容。
	calls   int           // 底层写入次数，用于检查合批效果。
	flushes int           // 缓冲区的实际刷新次数。
}

func (w *blockedSink) Write(p []byte) (int, error) {
	w.first.Do(func() {
		close(w.entered)
		<-w.release
	})
	w.calls++
	return w.buf.Write(p)
}

func (w *blockedSink) Flush() error {
	w.flushes++
	return nil
}

func TestAsyncBacklogReloadAndShutdown(t *testing.T) {
	out := &blockedSink{entered: make(chan struct{}), release: make(chan struct{})}
	log, reload := newLog(t, app.Standalone, out, "logger: {async: true, level: debug, queue_size: 8, batch_size: 4, shutdown_timeout: 20ms}")
	unblock := sync.OnceFunc(func() { close(out.release) })
	defer unblock()
	log.Info("正在写入")
	select {
	case <-out.entered:
	case <-time.After(3 * time.Second):
		t.Fatal("队列只有一条日志也应立即开始消费")
	}
	payload := []string{"第一次"}
	log.Info("快照", "items", payload, "token", "private")
	payload[0] = "已修改"
	for range 5 {
		log.Info("普通")
	}
	log.Debug("舍弃")
	log.Info("舍弃")
	log.Warn("保留告警")
	log.Warn("舍弃")
	log.Error("保留错误")
	s := log.Stats()
	if s.QueueSize != 8 || s.HighWatermark != 8 || s.Written != 0 || s.DroppedWarn != 1 || s.DroppedInfo != 1 || s.DroppedDebug != 1 {
		t.Fatalf("积压统计错误 %+v", s)
	}
	if err := reload("logger: {async: false, queue_size: 32, batch_size: 2, format: json, shutdown_timeout: 20ms}"); err != nil {
		t.Fatal(err)
	}
	if err := log.Close(); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("阻塞输出应导致等待超时，得到 %v", err)
	}
	log.Error("关闭后")
	unblock()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := log.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	s = log.Stats()
	if s.QueueCapacity != 8 || s.QueueSize != 0 || s.Batches != 5 || s.Written != 9 || out.calls != 5 || out.flushes == 0 {
		t.Fatalf("未按新批次大小排空，写入 %d 次，统计 %+v", out.calls, s)
	}
	text := out.buf.String()
	for _, expected := range []string{"第一次", "[REDACTED]", "保留告警", "保留错误", "mode=standalone"} {
		if !strings.Contains(text, expected) {
			t.Fatalf("缺少字段 %q", expected)
		}
	}
	for _, bad := range []string{"已修改", "private", "舍弃", "关闭后", `"mode":`} {
		if strings.Contains(text, bad) {
			t.Fatalf("排队时没有保留原始字节快照，发现 %q", bad)
		}
	}
}

func TestModeDefaultsAndLargeRecord(t *testing.T) {
	for _, tc := range []struct {
		mode     app.Mode // 创建日志实例时采用的节点模式。
		data     string   // 指定输出方式和队列参数的 YAML 配置。
		capacity int      // 预期队列容量，同步模式为零。
	}{
		{app.Cluster, "logger: {}", 8192},
		{app.Cluster, "logger: {async: false}", 0},
		{app.Standalone, "logger: {}", 0},
		{app.Standalone, "logger: {async: true, queue_size: 1}", 1},
	} {
		var buf bytes.Buffer
		log, reload := newLog(t, tc.mode, &buf, tc.data)
		if log.Stats().QueueCapacity != tc.capacity {
			t.Fatalf("输出模式错误 %+v", tc)
		}
		for _, invalid := range []string{"queue_size: -1", "batch_size: -2", "shutdown_timeout: -1s", "flush_interval: -1s", "queue_bytes: 1"} {
			if err := reload("logger: {" + invalid + "}"); err == nil {
				t.Fatalf("应拒绝配置 %q", invalid)
			}
		}
		large := strings.Repeat("L", 1024*1024)
		log.Info("大日志", "data", large)
		if err := log.Close(); err != nil {
			t.Fatal(err)
		}
		if !bytes.Contains(buf.Bytes(), []byte(large)) || log.Stats().Written != 1 {
			t.Fatal("单条日志不应受字节限制")
		}
	}
}

func TestConcurrentShutdown(t *testing.T) {
	log, _ := newLog(t, app.Cluster, io.Discard, "logger: {queue_size: 64}")
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 100 {
				log.Info("并发写入")
				_ = log.Stats()
			}
			if err := log.Close(); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	if s := log.Stats(); s.QueueSize != 0 || s.HighWatermark > s.QueueCapacity {
		t.Fatalf("停服后队列状态异常 %+v", s)
	}
}

type countedValue int

func (v *countedValue) LogValue() slog.Value {
	*v++
	return slog.IntValue(int(*v))
}

func TestAsyncWithResolvesOnce(t *testing.T) {
	var buf bytes.Buffer
	root, _ := newLog(t, app.Cluster, &buf, "logger: {}")
	var n countedValue
	child := root.With(slog.Group("player", "id", &n))
	child.Info("进入")
	child.Warn("退出")
	if err := root.Close(); err != nil {
		t.Fatal(err)
	}
	if n != 1 || strings.Count(buf.String(), `"player":{"id":1}`) != 2 {
		t.Fatalf("固定字段求值 %d 次，得到 %s", n, buf.String())
	}
}

// 两种模式均包含格式化和最终排空，单独报告丢弃率，避免把丢弃视为成功写入。
func BenchmarkLogger(b *testing.B) {
	for _, tc := range []struct {
		name string // 区分输出目标及写入方式的基准名称。
		data string // 基准测试使用的日志配置。
		file bool   // 为真时写临时文件，否则丢弃输出。
	}{
		{"Discard/Sync", "logger: {async: false}", false},
		{"Discard/Async", "logger: {async: true}", false},
		{"File/Sync", "logger: {async: false}", true},
		{"File/Async", "logger: {async: true}", true},
	} {
		b.Run(tc.name, func(b *testing.B) {
			out := io.Discard
			if tc.file {
				f, err := os.CreateTemp(b.TempDir(), "logger-*.log")
				if err != nil {
					b.Fatal(err)
				}
				b.Cleanup(func() { _ = f.Close() })
				out = f
			}
			root, _ := newLog(b, app.Cluster, out, tc.data)
			log := root.With("service", "player")
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					log.Info("登录", "player_id", 12345)
				}
			})
			if err := root.Close(); err != nil {
				b.Fatal(err)
			}
			b.StopTimer()
			s := root.Stats()
			if s.Written+s.DroppedInfo != uint64(b.N) || s.Batches == 0 {
				b.Fatalf("写入计数异常 %+v", s)
			}
			b.ReportMetric(100*float64(s.DroppedInfo)/float64(b.N), "drop-%")
			b.ReportMetric(float64(s.Written)/float64(s.Batches), "records/batch")
		})
	}
}
