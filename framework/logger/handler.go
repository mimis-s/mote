package logger

import (
	"context"
	"log/slog"
	"slices"
)

// 标准处理器在业务协程完成格式化。按级别绑定写入端，避免从文本反解析级别。
type formats struct {
	text slog.Handler // 将记录编码为单行文本的标准处理器。
	json slog.Handler // 将记录编码为单行 JSON 的标准处理器。
}

type handler struct {
	out     *output   // 提供当前配置和关闭状态的共享输出对象。
	cluster bool      // 未指定格式时，集群模式默认使用 JSON。
	formats []formats // 异步模式按优先级选择处理器，同步模式共用第一组。
}

func newHandler(out *output, cluster bool) *handler {
	count := 1
	if out.queue != nil {
		count = int(priorities)
	}
	h := &handler{out: out, cluster: cluster, formats: make([]formats, count)}
	opts := &slog.HandlerOptions{ReplaceAttr: redact}
	for i := range h.formats {
		w := levelWriter{out, priority(i)}
		h.formats[i] = formats{slog.NewTextHandler(w, opts), slog.NewJSONHandler(w, opts)}
	}
	return h
}

func (h *handler) Enabled(_ context.Context, level slog.Level) bool {
	return !h.out.closed.Load() && level >= h.out.current.Load().Level
}

func (h *handler) Handle(ctx context.Context, r slog.Record) error {
	cfg := h.out.current.Load()
	if h.out.closed.Load() || r.Level < cfg.Level {
		return nil
	}
	i := 0
	if h.out.queue != nil {
		i = int(priorityOf(r.Level))
	}
	f := h.formats[i]
	if cfg.Format == "json" || cfg.Format == "" && h.cluster {
		return f.json.Handle(ctx, r)
	}
	return f.text.Handle(ctx, r)
}

func (h *handler) WithAttrs(attrs []slog.Attr) slog.Handler {
	next := *h
	next.formats = slices.Clone(h.formats)
	// 固定字段只求值一次，避免各级别和格式重复调用业务的 LogValue。
	resolveAttrs(attrs)
	for i, f := range h.formats {
		// 每份标准处理器都允许接管传入的切片。
		next.formats[i] = formats{f.text.WithAttrs(slices.Clone(attrs)), f.json.WithAttrs(slices.Clone(attrs))}
	}
	return &next
}

func resolveAttrs(attrs []slog.Attr) {
	for i := range attrs {
		v := attrs[i].Value.Resolve()
		if v.Kind() == slog.KindGroup {
			group := slices.Clone(v.Group())
			resolveAttrs(group)
			v = slog.GroupValue(group...)
		}
		attrs[i].Value = v
	}
}

func (h *handler) WithGroup(name string) slog.Handler {
	next := *h
	next.formats = slices.Clone(h.formats)
	for i, f := range h.formats {
		next.formats[i] = formats{f.text.WithGroup(name), f.json.WithGroup(name)}
	}
	return &next
}
