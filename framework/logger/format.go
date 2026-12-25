package logger

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log/slog"
	"math"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"
)

const resetColor = "\x1b[0m"

var levelColors = [priorities]string{
	debug: "\x1b[36m", // 青色
	info:  "\x1b[32m", // 绿色
	warn:  "\x1b[33m", // 黄色
	fault: "\x1b[31m", // 红色
}

func (h *handler) writeText(b *bytes.Buffer, r slog.Record) {
	if !r.Time.IsZero() {
		b.Write(r.Time.AppendFormat(b.AvailableBuffer(), "15:04:05.000"))
		b.WriteString("  ")
	}
	column(b, r.Level.String(), 5)
	b.WriteString("  ")
	service := h.service
	// 未绑定服务时也支持直接传入字符串字段，不提前求值其他动态字段。
	inline := service == "" && h.prefix == ""
	if inline {
		r.Attrs(func(a slog.Attr) bool {
			if isService(a) {
				service = a.Value.String()
			}
			return true
		})
	}
	if service == "" {
		service = "-"
	}
	column(b, singleLine(service), 12)
	// With 固定字段自带前导间距，放在正文前；本次调用的字段跟在正文后。
	b.WriteString(h.text)
	b.WriteString("  ")
	b.WriteString(singleLine(r.Message))
	r.Attrs(func(a slog.Attr) bool {
		if !inline || !isService(a) {
			appendTextAttr(b, h.prefix, a)
		}
		return true
	})
}

func isService(a slog.Attr) bool {
	return a.Key == "service" && a.Value.Kind() == slog.KindString
}

// 列宽是最小宽度，保留完整服务名。常见中文和全角字符按两个终端格计算。
func column(b *bytes.Buffer, s string, width int) {
	b.WriteString(s)
	for _, r := range s {
		width--
		if r >= utf8.RuneSelf && (unicode.In(r, unicode.Han, unicode.Hiragana, unicode.Katakana, unicode.Hangul) || r >= 0xff01 && r <= 0xff60) {
			width--
		}
	}
	for range max(0, width) {
		b.WriteByte(' ')
	}
}

func singleLine(s string) string {
	if strings.IndexFunc(s, unicode.IsControl) >= 0 || !utf8.ValidString(s) {
		return strconv.Quote(s)
	}
	return s
}

func textField(s string) string {
	if s == "" || strings.ContainsAny(s, "=\"\\") || strings.IndexFunc(s, unicode.IsSpace) >= 0 {
		return strconv.Quote(s)
	}
	return singleLine(s)
}

func appendTextAttr(b *bytes.Buffer, prefix string, a slog.Attr) {
	a = prepareAttr(a)
	if a.Equal(slog.Attr{}) {
		return
	}
	if a.Value.Kind() == slog.KindGroup {
		if a.Key != "" {
			prefix += textField(a.Key) + "."
		}
		for _, child := range a.Value.Group() {
			appendTextAttr(b, prefix, child)
		}
		return
	}
	b.WriteString("  ")
	b.WriteString(prefix)
	b.WriteString(textField(a.Key))
	b.WriteByte('=')
	appendValue(b, a.Value, false)
}

func (h *handler) writeJSON(b *bytes.Buffer, r slog.Record) {
	b.WriteByte('{')
	if !r.Time.IsZero() {
		b.WriteString(`"time":`)
		appendTime(b, r.Time)
		b.WriteByte(',')
	}
	b.WriteString(`"level":`)
	jsonString(b, r.Level.String())
	b.WriteString(`,"msg":`)
	jsonString(b, r.Message)
	b.WriteString(h.json)

	depth := h.open
	if r.NumAttrs() > 0 {
		before := b.Len()
		start := h.startGroups(b)
		r.Attrs(func(a slog.Attr) bool {
			appendJSONAttr(b, a)
			return true
		})
		if b.Len() == start {
			b.Truncate(before)
		} else {
			depth = len(h.groups)
		}
	}
	for i := 0; i <= depth; i++ {
		b.WriteByte('}')
	}
}

// 延迟展开 WithGroup，只有实际写入字段的分组才保留。
func (h *handler) startGroups(b *bytes.Buffer) int {
	for _, name := range h.groups[h.open:] {
		jsonKey(b, name)
		b.WriteByte('{')
	}
	return b.Len()
}

func jsonKey(b *bytes.Buffer, key string) {
	// 固定字段片段会拼在消息之后，首个字段也需要逗号。
	if b.Len() == 0 || b.Bytes()[b.Len()-1] != '{' {
		b.WriteByte(',')
	}
	jsonString(b, key)
	b.WriteByte(':')
}

func appendJSONAttr(b *bytes.Buffer, a slog.Attr) {
	a = prepareAttr(a)
	if a.Equal(slog.Attr{}) {
		return
	}
	if a.Value.Kind() != slog.KindGroup {
		jsonKey(b, a.Key)
		appendValue(b, a.Value, true)
		return
	}
	before := b.Len()
	if a.Key != "" {
		jsonKey(b, a.Key)
		b.WriteByte('{')
	}
	start := b.Len()
	for _, child := range a.Value.Group() {
		appendJSONAttr(b, child)
	}
	if b.Len() == start {
		b.Truncate(before)
	} else if a.Key != "" {
		b.WriteByte('}')
	}
}

// 常规字段直接追加，控制字符、引号和无效 UTF-8 交给标准库处理。
func jsonString(b *bytes.Buffer, s string) {
	for _, r := range s {
		if r < ' ' || r == '"' || r == '\\' || r == utf8.RuneError || r == '\u2028' || r == '\u2029' {
			data, _ := json.Marshal(s)
			b.Write(data)
			return
		}
	}
	b.WriteByte('"')
	b.WriteString(s)
	b.WriteByte('"')
}

func appendTime(b *bytes.Buffer, t time.Time) {
	_, offset := t.Zone()
	if t.Year() < 0 || t.Year() > 9999 || offset <= -86400 || offset >= 86400 {
		jsonString(b, "!ERROR: invalid RFC3339 time")
		return
	}
	b.WriteByte('"')
	b.Write(t.AppendFormat(b.AvailableBuffer(), time.RFC3339Nano))
	b.WriteByte('"')
}

func appendValue(b *bytes.Buffer, v slog.Value, asJSON bool) {
	buf := b.AvailableBuffer()
	switch v.Kind() {
	case slog.KindInt64:
		b.Write(strconv.AppendInt(buf, v.Int64(), 10))
	case slog.KindUint64:
		b.Write(strconv.AppendUint(buf, v.Uint64(), 10))
	case slog.KindBool:
		b.Write(strconv.AppendBool(buf, v.Bool()))
	case slog.KindFloat64:
		f := v.Float64()
		if asJSON && (math.IsNaN(f) || math.IsInf(f, 0)) {
			jsonString(b, "!ERROR: "+v.String())
			return
		}
		b.Write(strconv.AppendFloat(buf, f, 'g', -1, 64))
	case slog.KindDuration:
		if asJSON {
			b.Write(strconv.AppendInt(buf, int64(v.Duration()), 10))
		} else {
			b.WriteString(v.Duration().String())
		}
	case slog.KindTime:
		if asJSON {
			appendTime(b, v.Time())
		} else {
			b.Write(v.Time().AppendFormat(buf, time.RFC3339Nano))
		}
	case slog.KindString:
		if asJSON {
			jsonString(b, v.String())
		} else {
			b.WriteString(textField(v.String()))
		}
	default:
		if asJSON {
			appendObject(b, v.Any())
		} else {
			b.WriteString(textField(fmt.Sprint(v.Any())))
		}
	}
}

func appendObject(b *bytes.Buffer, value any) {
	// 业务类型的 Error 或 MarshalJSON 即使发生异常，也不能中断业务协程。
	defer func() {
		if recover() != nil {
			jsonString(b, "!ERROR: panic in log value")
		}
	}()
	if err, ok := value.(error); ok {
		if _, custom := value.(json.Marshaler); !custom {
			jsonString(b, err.Error())
			return
		}
	}
	data, err := json.Marshal(value)
	if err != nil {
		jsonString(b, "!ERROR: "+err.Error())
		return
	}
	b.Write(data)
}
