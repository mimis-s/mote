// Package oteltracing 通过节点 DI 装配 OpenTelemetry SDK，按配置选择 OTLP 或 JSONL 导出。
package oteltracing

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net"
	"strconv"
	"strings"
	"time"

	"github.com/mimis-s/mote/framework/app"
	"github.com/mimis-s/mote/framework/config"
	"github.com/mimis-s/mote/framework/di"
	"github.com/mimis-s/mote/framework/tracing"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdk "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

// Config 在启动时读取，修改后重启生效。
type Config struct {
	Level           tracing.Level `yaml:"level"`            // 自动追踪粒度，默认 group。
	ServiceName     string        `yaml:"service_name"`     // 节点上报的服务名，默认 mote。
	TraceFile       string        `yaml:"trace_file"`       // 非空时改为本地 JSONL 文件导出，默认使用 OTLP。
	Endpoint        string        `yaml:"endpoint"`         // OTLP gRPC 接收地址，默认 127.0.0.1:4317。
	Insecure        bool          `yaml:"insecure"`         // 显式允许明文连接，默认使用 TLS。
	SampleRatio     *float64      `yaml:"sample_ratio"`     // 根请求采样率，默认 0.1，子请求遵循上游决定。
	ShutdownTimeout time.Duration `yaml:"shutdown_timeout"` // 停服导出预算，默认 5 秒。
}

func (c Config) defaults() Config {
	if c.Level == "" {
		c.Level = tracing.Group
	}
	if c.Endpoint == "" {
		c.Endpoint = "127.0.0.1:4317"
	}
	if c.ServiceName == "" {
		c.ServiceName = "mote"
	}
	if c.ShutdownTimeout == 0 {
		c.ShutdownTimeout = 5 * time.Second
	}
	if c.SampleRatio != nil {
		r := *c.SampleRatio
		c.SampleRatio = &r
	}
	return c
}

func (c Config) Validate() error {
	switch c.Level {
	case "", tracing.Transport, tracing.Group, tracing.Actor, tracing.Full:
	default:
		return errors.New("tracing: level must be transport, group, actor or full")
	}
	if c.TraceFile == "" {
		host, port, err := net.SplitHostPort(c.Endpoint)
		n, parseErr := strconv.ParseUint(port, 10, 16)
		if err != nil || host == "" || parseErr != nil || n == 0 || strings.ContainsAny(host, "/@ \t\n") {
			return errors.New("tracing: endpoint must be host:port")
		}
	} else if strings.TrimSpace(c.TraceFile) == "" {
		return errors.New("tracing: invalid trace_file")
	}
	if strings.TrimSpace(c.ServiceName) == "" || c.ShutdownTimeout <= 0 {
		return errors.New("tracing: invalid service_name or shutdown_timeout")
	}
	if r := c.SampleRatio; r != nil && (math.IsNaN(*r) || *r < 0 || *r > 1) {
		return errors.New("tracing: sample_ratio must be between 0 and 1")
	}
	return nil
}

// Provider 只管理节点自身创建的导出管线。
type Provider struct {
	trace.Tracer                     // 直接使用标准 OpenTelemetry API。
	level        tracing.Level       // 节点追踪粒度。
	provider     *sdk.TracerProvider // 由 DI 关闭的节点追踪器。
	timeout      time.Duration       // 停服时刷出剩余批次的预算。
}

// Wrap 接入调用方已有的 OTel 追踪器。采样、导出和关闭均由调用方负责。
func Wrap(tr trace.Tracer, level tracing.Level) *Provider {
	if level == "" {
		level = tracing.Group
	}
	return &Provider{Tracer: tr, level: level}
}

func (p *Provider) Level() tracing.Level { return p.level }

// Propagator 只传播 W3C Trace Context，不转发 Baggage。
func (p *Provider) Propagator() propagation.TextMapPropagator { return propagation.TraceContext{} }

type factory struct {
	cfg Config // 配置文件缺省时的参数。
}

// Register 显式启用追踪。未注册时不会构造导出器，也不修改全局 Provider。
func Register(b *app.Builder, cfg Config) {
	b.Add(di.SingleProvide(factory{cfg}), di.Bind[tracing.Provider, *Provider]())
}

func (f factory) Constructor(file di.Optional[*config.Config]) (*Provider, error) {
	live, err := config.Section[Config]("tracing").WithDefaults(file.Value, f.cfg.defaults)
	if err != nil {
		return nil, err
	}
	cfg := *live.Get()
	live.Close()
	exporter, err := cfg.exporter()
	if err != nil {
		return nil, fmt.Errorf("tracing: exporter: %w", err)
	}
	ratio := 0.1
	if cfg.SampleRatio != nil {
		ratio = *cfg.SampleRatio
	}
	// 队列满时由 SDK 丢弃跟踪数据，避免阻塞 Actor 邮箱。
	provider := sdk.NewTracerProvider(
		sdk.WithResource(resource.NewSchemaless(attribute.String("service.name", cfg.ServiceName))),
		sdk.WithSampler(forceSampler{fallback: sdk.ParentBased(sdk.TraceIDRatioBased(ratio))}),
		sdk.WithBatcher(exporter, sdk.WithMaxQueueSize(2048), sdk.WithMaxExportBatchSize(512), sdk.WithBatchTimeout(time.Second)),
	)
	p := Wrap(provider.Tracer("github.com/mimis-s/mote"), cfg.Level)
	p.provider, p.timeout = provider, cfg.ShutdownTimeout
	return p, nil
}

func (c Config) exporter() (sdk.SpanExporter, error) {
	if c.TraceFile != "" {
		return newFileExporter(c.TraceFile, c.ServiceName)
	}
	opts := []otlptracegrpc.Option{otlptracegrpc.WithEndpoint(c.Endpoint)}
	if c.Insecure {
		opts = append(opts, otlptracegrpc.WithInsecure())
	}
	return otlptracegrpc.New(context.Background(), opts...)
}

// Close 由 DI 在依赖追踪器的组件排空并关闭后调用。
func (t *Provider) Close() error {
	// 外部注入的原生追踪器由调用方管理。
	if t.provider == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), t.timeout)
	defer cancel()
	return t.provider.Shutdown(ctx)
}

type forceSampler struct {
	fallback sdk.Sampler // 普通请求沿用父级决定和根采样率。
}

func (s forceSampler) ShouldSample(p sdk.SamplingParameters) sdk.SamplingResult {
	parent := trace.SpanContextFromContext(p.ParentContext)
	if !parent.IsSampled() && tracing.IsForced(p.ParentContext) {
		// 只标记强制采样的起点。下游直接继承标准 W3C 采样位。
		return sdk.SamplingResult{
			Decision:   sdk.RecordAndSample,
			Tracestate: parent.TraceState(),
			Attributes: []attribute.KeyValue{attribute.Bool("mote.trace.forced", true)},
		}
	}
	return s.fallback.ShouldSample(p)
}

func (s forceSampler) Description() string { return "ForceSample(" + s.fallback.Description() + ")" }
