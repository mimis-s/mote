package prommetrics

import (
	"errors"
	"time"

	"github.com/mimis-s/mote/framework/actor"
	"github.com/mimis-s/mote/framework/logger"
	"github.com/mimis-s/mote/framework/registry"
	"github.com/mimis-s/mote/framework/transport/mq"
	"github.com/mimis-s/mote/framework/transport/rpc"
	"github.com/prometheus/client_golang/prometheus"
)

// 标签只取自静态服务、工厂和 RPC 声明。一次调用只在完成时更新。
type instruments struct {
	actorTime  *prometheus.HistogramVec // 进入执行组直到返回的耗时。
	rpcTime    *prometheus.HistogramVec // 远程尝试耗时，包含本地准入。
	rpcResults *prometheus.CounterVec   // 按投递阶段和错误类别累计。
}

func (i *instruments) Constructor() {
	buckets := []float64{.00001, .00005, .0001, .0005, .001, .005, .01, .05, .1, .5, 1, 3, 5, 10}
	i.actorTime = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "mote_actor_dispatch_duration_seconds",
		Help:    "Actor dispatch duration including queueing.",
		Buckets: buckets,
	}, []string{"service", "kind", "result"})
	i.rpcTime = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "mote_rpc_client_duration_seconds",
		Help:    "Duration of a client attempt including admission.",
		Buckets: buckets,
	}, []string{"method"})
	i.rpcResults = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "mote_rpc_client_calls_total",
		Help: "Client attempts by delivery stage and outcome.",
	}, []string{"method", "stage", "result"})
}

func (i *instruments) ObserveDispatch(service, kind string, elapsed time.Duration, err error) {
	result := "ok"
	switch {
	case err == nil:
	case errors.Is(err, actor.ErrBusy):
		result = "busy"
	case errors.Is(err, actor.ErrPanic):
		result = "panic"
	default:
		result = "error"
	}
	i.actorTime.WithLabelValues(service, kind, result).Observe(elapsed.Seconds())
}

func (i *instruments) ObserveRPC(r rpc.Result) {
	stage := "unknown"
	switch r.Stage {
	case rpc.NotExecuted:
		stage = "not_executed"
	case rpc.Completed:
		stage = "completed"
	}
	result := "ok"
	switch {
	case r.Err == nil:
	case errors.Is(r.Err, rpc.ErrBusy):
		result = "busy"
	case errors.Is(r.Err, rpc.ErrOpen):
		result = "circuit_open"
	default:
		result = "error"
	}
	i.rpcTime.WithLabelValues(r.Method).Observe(r.Duration.Seconds())
	i.rpcResults.WithLabelValues(r.Method, stage, result).Inc()
}

// snapshot 为一次采集只读取一次组件状态。描述符在注册时构造，采集时不再修改。
type snapshot struct {
	desc map[string]*prometheus.Desc // 静态指标定义，名称在本采集器内唯一。
	in   inputs                      // 节点提供的快照来源。
}

type emit func(name, help string, typ prometheus.ValueType, value float64, labels ...string)

func (s *snapshot) Describe(ch chan<- *prometheus.Desc) {
	for _, desc := range s.desc {
		ch <- desc
	}
}

func (s *snapshot) Collect(ch chan<- prometheus.Metric) {
	s.read(func(name, _ string, typ prometheus.ValueType, value float64, labels ...string) {
		ch <- prometheus.MustNewConstMetric(s.desc[name], typ, value, labels...)
	}, false)
}

func registerSnapshots(reg *prometheus.Registry, in inputs) {
	s := &snapshot{in: in, desc: make(map[string]*prometheus.Desc)}
	s.read(func(name, help string, _ prometheus.ValueType, _ float64, labels ...string) {
		s.desc[name] = prometheus.NewDesc("mote_"+name, help, labels, nil)
	}, true)
	reg.MustRegister(s)
}

const (
	counter = prometheus.CounterValue
	gauge   = prometheus.GaugeValue
)

func emitLimits(send emit, service string, l actor.LimiterStats) {
	send("actor_active", "Active execution slots.", gauge, float64(l.Active), service)
	send("actor_concurrency_limit", "Normal execution limit.", gauge, float64(l.Limits.Concurrency), service)
	send("actor_reserved", "Control slots in use.", gauge, float64(l.Reserved), service)
	send("actor_control_limit", "Control slot limit.", gauge, float64(l.Limits.Control), service)
	send("actor_pending", "Messages waiting in service mailboxes.", gauge, float64(l.Pending), service)
	send("actor_pending_limit", "Normal waiting limit.", gauge, float64(l.Limits.Pending), service)
	send("actor_rejected_total", "Limiter rejections.", counter, float64(l.Rejected), service)
}

// 构建期只生成描述符，抓取时各组件最多读取一次本地快照。
func (s *snapshot) read(send emit, describe bool) {
	in := &s.in
	if log := in.Logger.Value; log != nil {
		var l logger.Stats
		if !describe {
			l = log.Stats()
		}
		send("logger_queue_size", "Queued log entries.", gauge, float64(l.QueueSize))
		send("logger_queue_capacity", "Log queue capacity.", gauge, float64(l.QueueCapacity))
		send("logger_queue_high_watermark", "Maximum queued log entries.", gauge, float64(l.HighWatermark))
		send("logger_written_total", "Log entries written.", counter, float64(l.Written))
		send("logger_file_written_total", "File log entries written.", counter, float64(l.FileWritten))
		send("logger_file_errors_total", "Log file errors.", counter, float64(l.FileErrors))
		send("logger_batches_total", "Log batches written.", counter, float64(l.Batches))
		send("logger_write_errors_total", "Log write errors.", counter, float64(l.WriteErrors))
		send("logger_fallback_total", "Emergency log writes attempted.", counter, float64(l.Fallback))
		levels := []string{"debug", "info", "warn", "error"}
		if describe {
			levels = []string{"level"}
		}
		drops := [...]uint64{l.DroppedDebug, l.DroppedInfo, l.DroppedWarn, l.DroppedError}
		for j, level := range levels {
			send("logger_dropped_total", "Dropped log entries.", counter, float64(drops[j]), level)
		}
	}
	if cache := in.RPC.Value; cache != nil {
		var c rpc.CacheStats
		if !describe {
			c = cache.Stats()
		}
		send("rpc_cached_targets", "Remote targets in the client cache.", gauge, float64(c.Targets))
		send("rpc_in_flight", "Unary client calls in flight.", gauge, float64(c.InFlight))
		send("rpc_breakers_open", "Open circuit breakers.", gauge, float64(c.Open))
		send("rpc_breakers_half_open", "Half-open circuit breakers.", gauge, float64(c.HalfOpen))
	}
	if get := in.MQ.Value; get != nil {
		var m mq.Stats
		if !describe {
			m = get()
		}
		send("mq_published_total", "Events sent or acknowledged by JetStream.", counter, float64(m.Published))
		send("mq_handled_total", "Successful event deliveries.", counter, float64(m.Handled))
		send("mq_failed_total", "Failed delivery attempts.", counter, float64(m.Failed))
		send("mq_retried_total", "Redeliveries received.", counter, float64(m.Retried))
		send("mq_dead_total", "Events written to the failed stream.", counter, float64(m.Dead))
		send("mq_in_flight", "Active event deliveries.", gauge, float64(m.InFlight))
	}
	if reg := in.Registry.Value; reg != nil {
		var r registry.Stats
		if !describe {
			r = reg.Stats()
		}
		valid := 0.0
		if r.LeaseValid {
			valid = 1
		}
		send("registry_lease_valid", "Local lease is valid.", gauge, valid)
		send("registry_lease_remaining_seconds", "Time until the local lease deadline.", gauge, r.LeaseRemaining.Seconds())
		send("registry_lease_losses_total", "Revoked leases.", counter, float64(r.LeaseLosses))
		send("registry_renewals_total", "Successful renewals.", counter, float64(r.Renewals))
		send("registry_renew_errors_total", "Failed renewals.", counter, float64(r.RenewErrors))
		send("registry_cached_nodes", "Nodes in discovery cache.", gauge, float64(r.CachedNodes))
		send("registry_discoveries_total", "Discovery requests.", counter, float64(r.Discoveries))
		send("registry_discover_errors_total", "Failed discovery requests.", counter, float64(r.DiscoverErrors))
		send("registry_sync_errors_total", "Discovery sync errors.", counter, float64(r.SyncErrors))
		send("registry_published_services", "Published services.", gauge, float64(r.PublishedServices))
	}

	if runtime := in.Runtime.Value; runtime != nil {
		// 服务在节点组件之后构造，先声明维度，抓取时只遍历活跃服务。
		if describe {
			emitLimits(send, "service", actor.LimiterStats{})
		} else {
			runtime.RangeLimits(func(service string, l actor.LimiterStats) { emitLimits(send, service, l) })
		}
	}
}
