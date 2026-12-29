package logger

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/otel/trace"
)

func TestContextTraceIDs(t *testing.T) {
	sc := trace.NewSpanContext(trace.SpanContextConfig{TraceID: trace.TraceID{1}, SpanID: trace.SpanID{2}})
	ctx := trace.ContextWithSpanContext(context.Background(), sc)
	for _, format := range []string{"text", "json"} {
		var buf bytes.Buffer
		out := &output{writer: &buf, stderr: &buf}
		out.current.Store(&Config{Format: format})
		log := slog.New(newHandler(out, false))
		log.InfoContext(ctx, "test")
		if !strings.Contains(buf.String(), sc.TraceID().String()) || !strings.Contains(buf.String(), sc.SpanID().String()) {
			t.Fatal(buf.String())
		}
		buf.Reset()
		log.Info("test")
		if strings.Contains(buf.String(), "trace_id") {
			t.Fatal(buf.String())
		}
	}
}

func TestTerminalLineColor(t *testing.T) {
	var buf, stderr bytes.Buffer
	out := &output{writer: &buf, stderr: &stderr}
	out.current.Store(&Config{Level: slog.LevelDebug})
	h := newHandler(out, false)
	if h.autoColor {
		t.Fatal("普通缓冲区不应自动着色")
	}
	// 模拟已识别的彩色终端，避免测试结果依赖运行环境。
	h.autoColor = true
	child := slog.New(h).With("service", "player", "mode", "standalone").Handler()
	at := time.Date(2026, 1, 1, 14, 32, 8, 125000000, time.UTC)
	for _, tc := range []struct {
		level slog.Level // 待验证的日志级别。
		color string     // 整行起始颜色。
		label string     // 带对齐空格的级别列。
	}{
		{slog.LevelDebug, "\x1b[36m", "DEBUG  "},
		{slog.LevelInfo, "\x1b[32m", "INFO   "},
		{slog.LevelWarn, "\x1b[33m", "WARN   "},
		{slog.LevelError, "\x1b[31m", "ERROR  "},
	} {
		buf.Reset()
		r := slog.NewRecord(at, tc.level, "登录", 0)
		r.Add("id", 17, "Token", "private")
		if err := child.Handle(context.Background(), r); err != nil {
			t.Fatal(err)
		}
		line := "14:32:08.125  " + tc.label + "player        mode=standalone  登录  id=17  Token=[REDACTED]"
		if buf.String() != tc.color+line+"\x1b[0m\n" {
			t.Fatalf("整行颜色、列宽或脱敏有误 %q", buf.String())
		}
		stderr.Reset()
		if _, err := out.fallback(buf.Bytes(), 1); err != nil || stderr.String() != line+"\n" {
			t.Fatalf("应急输出应保留纯文本，得到 %q，错误 %v", stderr.String(), err)
		}
	}
	buf.Reset()
	out.current.Store(&Config{Format: "json"})
	slog.New(child).Warn("背包已满")
	if !json.Valid(buf.Bytes()) || bytes.Contains(buf.Bytes(), []byte(`\u001b`)) {
		t.Fatalf("JSON 日志不应包含颜色 %q", buf.String())
	}
}
