package logger

import (
	"bytes"
	"context"
	"log/slog"
	"os"
	"slices"
	"strings"

	"go.opentelemetry.io/otel/trace"
)

// 每个派生日志只保存不可变的固定字段。切换格式时无需重建业务侧持有的 Logger。
type handler struct {
	out       *output  // 节点共享的配置、队列和输出。
	cluster   bool     // 未指定格式时，集群默认使用 JSON。
	autoColor bool     // 创建时检测一次终端能力，派生日志复用结果。
	service   string   // 文本中单独成列的顶层服务名。
	text      string   // 已格式化的文本固定字段。
	json      string   // 已格式化的 JSON 固定字段，保留未闭合的分组。
	prefix    string   // 文本字段的分组路径，末尾包含分隔点。
	groups    []string // WithGroup 建立的分组，派生时只追加。
	open      int      // 固定字段中已有内容的 JSON 分组层数。
}

func newHandler(out *output, cluster bool) *handler {
	file, ok := out.writer.(*os.File)
	auto := ok && os.Getenv("NO_COLOR") == "" && os.Getenv("TERM") != "dumb" && supportsColor(file)
	return &handler{out: out, cluster: cluster, autoColor: auto}
}

func (h *handler) Enabled(_ context.Context, level slog.Level) bool {
	return !h.out.closed.Load() && level >= h.out.current.Load().Level
}

func (h *handler) Handle(ctx context.Context, r slog.Record) error {
	// 仅关联带有效链路的上下文日志，异步队列仍然只保存格式化后的内容。
	if sc := trace.SpanContextFromContext(ctx); sc.IsValid() {
		r = r.Clone()
		r.AddAttrs(slog.String("trace_id", sc.TraceID().String()), slog.String("span_id", sc.SpanID().String()))
	}
	cfg := h.out.current.Load()
	level := priorityOf(r.Level)
	b := buffers.Get().(*bytes.Buffer)
	if cfg.Format == "json" || cfg.Format == "" && h.cluster {
		h.writeJSON(b, r)
	} else {
		if h.autoColor {
			b.WriteString(levelColors[level])
		}
		h.writeText(b, r)
		if h.autoColor {
			b.WriteString(resetColor)
		}
	}
	b.WriteByte('\n')
	return h.out.submit(level, b)
}

func (h *handler) WithAttrs(attrs []slog.Attr) slog.Handler {
	// 两种格式共用一次求值结果，避免热更或重复输出时再次执行 LogValue。
	resolveAttrs(attrs)
	next := *h
	b := buffers.Get().(*bytes.Buffer)
	defer recycle(b)
	b.WriteString(h.text)
	for _, a := range attrs {
		if h.prefix == "" && isService(a) {
			next.service = a.Value.String()
			continue
		}
		appendTextAttr(b, h.prefix, a)
	}
	next.text = b.String()

	b.Reset()
	b.WriteString(h.json)
	start := h.startGroups(b)
	for _, a := range attrs {
		appendJSONAttr(b, a)
	}
	if b.Len() > start {
		next.json = b.String()
		next.open = len(h.groups)
	}
	return &next
}

func resolveAttrs(attrs []slog.Attr) {
	for i := range attrs {
		v := prepareAttr(attrs[i]).Value
		if v.Kind() == slog.KindGroup {
			group := slices.Clone(v.Group())
			resolveAttrs(group)
			v = slog.GroupValue(group...)
		}
		attrs[i].Value = v
	}
}

func (h *handler) WithGroup(name string) slog.Handler {
	if name == "" {
		return h
	}
	next := *h
	next.groups = append(slices.Clip(h.groups), name)
	next.prefix += textField(name) + "."
	return &next
}

// 仅处理结构化字段。自由文本、错误内容及对象内部仍由业务侧避免写入凭据。
func prepareAttr(a slog.Attr) slog.Attr {
	switch strings.ToLower(a.Key) {
	case "password", "secret", "token", "access_token", "refresh_token", "authorization", "cookie", "set-cookie", "api_key", "x-api-key":
		a.Value = slog.StringValue("[REDACTED]")
	default:
		a.Value = a.Value.Resolve()
	}
	return a
}
