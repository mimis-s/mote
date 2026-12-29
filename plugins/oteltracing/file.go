package oteltracing

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"
	sdk "go.opentelemetry.io/otel/sdk/trace"
)

// 文件和 OTLP 共用 SDK 批处理队列，序列化和磁盘写入只发生在导出协程。
type fileExporter struct {
	mu      sync.Mutex // 协调批量写入和停服关闭。
	file    *os.File   // 只追加，关闭后置空。
	service string     // 当前节点的服务名。
}

type spanLine struct {
	Start      time.Time         `json:"ts"`                       // 开始时间，统一使用 UTC。
	Service    string            `json:"service_name"`             // 产生记录的服务。
	TraceID    string            `json:"trace_id"`                 // 关联日志和整条链路。
	SpanID     string            `json:"span_id"`                  // 当前操作编号。
	Parent     string            `json:"parent_span_id,omitempty"` // 根操作省略此字段。
	Name       string            `json:"name"`                     // 操作名称。
	Kind       string            `json:"kind"`                     // 本地、客户端、服务端、生产或消费。
	Duration   float64           `json:"duration_ms"`              // 总耗时，单位为毫秒。
	Status     string            `json:"status_code"`              // 只导出状态码，不输出错误原文。
	Attributes map[string]string `json:"attributes,omitempty"`     // 操作属性。
	Events     []eventLine       `json:"events,omitempty"`         // 业务显式添加的事件。
}

type eventLine struct {
	Time       time.Time         `json:"ts"`                   // 事件时间。
	Name       string            `json:"name"`                 // 事件名称。
	Attributes map[string]string `json:"attributes,omitempty"` // 事件属性。
}

func newFileExporter(path, service string) (*fileExporter, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0750); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
	if err != nil {
		return nil, err
	}
	return &fileExporter{file: f, service: service}, nil
}

func attributes(kvs []attribute.KeyValue) map[string]string {
	if len(kvs) == 0 {
		return nil
	}
	out := make(map[string]string, len(kvs))
	for _, kv := range kvs {
		out[string(kv.Key)] = kv.Value.Emit()
	}
	return out
}

func (e *fileExporter) ExportSpans(ctx context.Context, spans []sdk.ReadOnlySpan) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.file == nil {
		return os.ErrClosed
	}
	// 整批编码完成后再追加，取消时不会留下半行 JSON。
	var batch bytes.Buffer
	enc := json.NewEncoder(&batch)
	for _, s := range spans {
		if err := ctx.Err(); err != nil {
			return err
		}
		sc := s.SpanContext()
		line := spanLine{
			Start: s.StartTime().UTC(), Service: e.service,
			TraceID: sc.TraceID().String(), SpanID: sc.SpanID().String(),
			Name: s.Name(), Kind: s.SpanKind().String(), Status: s.Status().Code.String(),
			Duration:   float64(s.EndTime().Sub(s.StartTime())) / float64(time.Millisecond),
			Attributes: attributes(s.Attributes()),
		}
		if parent := s.Parent(); parent.IsValid() {
			line.Parent = parent.SpanID().String()
		}
		for _, event := range s.Events() {
			line.Events = append(line.Events, eventLine{event.Time.UTC(), event.Name, attributes(event.Attributes)})
		}
		if err := enc.Encode(line); err != nil {
			return err
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	_, err := batch.WriteTo(e.file)
	return err
}

func (e *fileExporter) Shutdown(context.Context) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.file == nil {
		return nil
	}
	err := e.file.Close()
	e.file = nil
	return err
}
