package gateway

import (
	"context"
	"errors"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/secacy/tide-artisan/internal/wsprotocol"
)

// Metrics records events for one Gateway. Use a separate registry per process.
type Metrics struct {
	replayBytes          prometheus.Gauge
	migrations           prometheus.Gauge
	slowMigrations       prometheus.Gauge
	migrationEvents      *prometheus.CounterVec
	rejected             *prometheus.CounterVec
	ended                *prometheus.CounterVec
	audioBytes           prometheus.Gauge
	audioChunks          prometheus.Gauge
	resultEntries        prometheus.Gauge
	peakAudioBytes       prometheus.Histogram
	sendSeconds          prometheus.Histogram
	ingressToSendSeconds prometheus.Histogram
	recvToWSWriteSeconds prometheus.Histogram
}

// NewMetrics registers v2 session and buffer metrics on a fresh registry.
func NewMetrics(registry prometheus.Registerer) *Metrics {
	internalBuckets := []float64{.0001, .00025, .0005, .001, .002, .005, .01, .025, .05, .1, .25, .5, 1}
	m := &Metrics{
		replayBytes:          prometheus.NewGauge(prometheus.GaugeOpts{Name: "tide_gateway_replay_pcm_bytes", Help: "Migration history PCM including staged and in-flight allocations; excludes transport buffers."}),
		migrations:           prometheus.NewGauge(prometheus.GaugeOpts{Name: "tide_gateway_migrations_active", Help: "Logical sessions holding a migration permit."}),
		slowMigrations:       prometheus.NewGauge(prometheus.GaugeOpts{Name: "tide_gateway_slow_migrations_active", Help: "Logical sessions currently in slow migration catchup."}),
		migrationEvents:      prometheus.NewCounterVec(prometheus.CounterOpts{Name: "tide_gateway_migration_events_total", Help: "Fixed Worker migration events; catchup is an execution fence, not a text callback."}, []string{"event"}),
		rejected:             prometheus.NewCounterVec(prometheus.CounterOpts{Name: "tide_gateway_entry_rejections_total", Help: "Gateway entry failures by protocol and public reason."}, []string{"protocol", "reason"}),
		ended:                prometheus.NewCounterVec(prometheus.CounterOpts{Name: "tide_gateway_v2_sessions_ended_total", Help: "V2 logical sessions after local cleanup by outcome."}, []string{"outcome"}),
		audioBytes:           prometheus.NewGauge(prometheus.GaugeOpts{Name: "tide_gateway_v2_audio_buffer_bytes", Help: "Retained v2 PCM bytes, including in-flight sends."}),
		audioChunks:          prometheus.NewGauge(prometheus.GaugeOpts{Name: "tide_gateway_v2_audio_buffer_chunks", Help: "Retained v2 PCM chunks, including in-flight sends."}),
		resultEntries:        prometheus.NewGauge(prometheus.GaugeOpts{Name: "tide_gateway_v2_result_buffer_entries", Help: "V2 result updates retained until acknowledged."}),
		peakAudioBytes:       prometheus.NewHistogram(prometheus.HistogramOpts{Name: "tide_gateway_v2_session_peak_audio_buffer_bytes", Help: "Peak retained PCM bytes per ended v2 logical session.", Buckets: []float64{0, 3200, 6400, 16000, 32000, 64000, 128000, 256000, 512000, 1048576}}),
		sendSeconds:          prometheus.NewHistogram(prometheus.HistogramOpts{Name: "tide_gateway_v2_worker_send_seconds", Help: "Physical gRPC audio Send duration, including replay attempts and errors; not model processing time.", Buckets: []float64{.0001, .0005, .001, .005, .01, .025, .05, .1, .25, .5, 1, 2, 5}}),
		ingressToSendSeconds: prometheus.NewHistogram(prometheus.HistogramOpts{Name: "tide_gateway_internal_ingress_to_grpc_send_seconds", Help: "Gateway internal uplink latency from WS audio read to physical gRPC Send completion.", Buckets: internalBuckets}),
		recvToWSWriteSeconds: prometheus.NewHistogram(prometheus.HistogramOpts{Name: "tide_gateway_internal_grpc_recv_to_ws_write_seconds", Help: "Gateway internal downlink latency from Worker gRPC Recv to WS Write completion.", Buckets: internalBuckets}),
	}
	// 初始化计数器，使 Prometheus 能看到第一次事件从 0 增至 1。
	for _, reason := range []string{"service_stopping", "session_limit"} {
		m.rejected.WithLabelValues("v1", reason)
	}
	for _, reason := range []wsprotocol.V2ErrorCode{
		wsprotocol.V2ErrorServiceStopping, wsprotocol.V2ErrorHandshakeLimit, wsprotocol.V2ErrorSessionLimit,
		wsprotocol.V2ErrorInvalidHandshake, wsprotocol.V2ErrorResumeUnavailable, wsprotocol.V2ErrorSessionBusy,
		wsprotocol.V2ErrorReplayGap, wsprotocol.V2ErrorInvalidResumePosition, wsprotocol.V2ErrorWorkerUnavailable,
		wsprotocol.V2ErrorEntryTimeout, wsprotocol.V2ErrorInternalError,
	} {
		m.rejected.WithLabelValues("v2", string(reason))
	}
	for _, outcome := range []string{
		"completed", "cleanup_failed", "processing_backlog", "audio_buffer_full",
		"replay_buffer_full", "replay_mismatch", "migration_failed", "worker_protocol_error",
		"result_buffer_full", "worker_send_timeout", "timed_out", "canceled", "failed",
	} {
		m.ended.WithLabelValues(outcome)
	}
	for _, event := range []string{"started", "attempt", "caught_up", "stale_event", "slow_drain_started", "slow_prefuse_started", "slow_caught_up", "slow_rejected", "backlog_hard_fuse"} {
		m.migrationEvents.WithLabelValues(event)
	}
	registry.MustRegister(m.replayBytes, m.migrations, m.slowMigrations, m.migrationEvents, m.rejected, m.ended, m.audioBytes, m.audioChunks, m.resultEntries, m.peakAudioBytes, m.sendSeconds, m.ingressToSendSeconds, m.recvToWSWriteSeconds)
	return m
}

func (m *Metrics) reject(protocol, reason string) {
	if m != nil {
		m.rejected.WithLabelValues(protocol, reason).Inc()
	}
}

func (m *Metrics) finish(acknowledged bool, err error) {
	if m == nil {
		return
	}
	outcome := "failed"
	switch {
	case acknowledged && err == nil:
		outcome = "completed"
	case acknowledged:
		outcome = "cleanup_failed"
	case errors.Is(err, ErrReplayBudget):
		outcome = "replay_buffer_full"
	case errors.Is(err, ErrReplayMismatch):
		outcome = "replay_mismatch"
	case errors.Is(err, ErrMigrationExpired):
		outcome = "migration_failed"
	case errors.Is(err, errReplayProtocol):
		outcome = "worker_protocol_error"
	case errors.Is(err, ErrAudioBacklogExceeded):
		outcome = "processing_backlog"
	case errors.Is(err, errAudioBufferFull):
		outcome = "audio_buffer_full"
	case errors.Is(err, errResultBufferFull):
		outcome = "result_buffer_full"
	case errors.Is(err, ErrWorkerSendTimeout):
		outcome = "worker_send_timeout"
	case errors.Is(err, ErrTailTimeout), errors.Is(err, context.DeadlineExceeded):
		outcome = "timed_out"
	case errors.Is(err, context.Canceled):
		outcome = "canceled"
	}
	m.ended.WithLabelValues(outcome).Inc()
}

func (w *sessionWorker) observeBuffers() {
	w.buffers.update(w.input.retainedBytes, w.input.count, w.results.count)
}

// bufferMetrics holds this session's last published values. Only the coordinator
// or its final cleanup may update them. Delta updates require no registry scan.
type bufferMetrics struct {
	metrics               *Metrics
	audioBytes, peakBytes uint64
	audioChunks, results  int
}

func (b *bufferMetrics) update(bytes uint64, chunks, results int) {
	if b.metrics == nil {
		return
	}
	if bytes != b.audioBytes {
		b.metrics.audioBytes.Add(float64(bytes) - float64(b.audioBytes))
		b.audioBytes = bytes
		b.peakBytes = max(b.peakBytes, bytes)
	}
	if chunks != b.audioChunks {
		b.metrics.audioChunks.Add(float64(chunks - b.audioChunks))
		b.audioChunks = chunks
	}
	if results != b.results {
		b.metrics.resultEntries.Add(float64(results - b.results))
		b.results = results
	}
}

// workerMetricsCollector 导出各 Worker 的延迟、名额、追赶与健康态 Prometheus 指标。
type workerMetricsCollector struct {
	runtime       *failoverRuntime
	ewmaMs        *prometheus.Desc
	activeLeases  *prometheus.Desc
	catchingUp    *prometheus.Desc
	healthState   *prometheus.Desc
	decodeSamples *prometheus.Desc
	admissions    *prometheus.Desc
}

// WorkerMetricsCollector 返回 Worker 调度指标采集器。
func (g *Gateway) WorkerMetricsCollector() prometheus.Collector {
	if g == nil || g.failover == nil || g.failover.pool == nil {
		return nil
	}
	return &workerMetricsCollector{
		runtime: g.failover,
		ewmaMs: prometheus.NewDesc(
			"tide_gateway_worker_ewma_ms",
			"Time-decayed Peak-EWMA execution latency per Worker in milliseconds.",
			[]string{"worker"}, nil,
		),
		activeLeases: prometheus.NewDesc(
			"tide_gateway_worker_active_leases",
			"Currently held local Worker leases.",
			[]string{"worker"}, nil,
		),
		catchingUp: prometheus.NewDesc(
			"tide_gateway_worker_catching_up",
			"Active replay catchup migrations currently targeting this Worker.",
			[]string{"worker"}, nil,
		),
		healthState: prometheus.NewDesc(
			"tide_gateway_worker_health_state",
			"Worker health state enum (0=healthy, 1=slow_degraded, 2=half_open, 3=unhealthy).",
			[]string{"worker"}, nil,
		),
		decodeSamples: prometheus.NewDesc(
			"tide_gateway_worker_decode_samples_total",
			"Cumulative real Decode timing samples observed for this Worker.",
			[]string{"worker"}, nil,
		),
		admissions: prometheus.NewDesc(
			"tide_gateway_worker_admissions_total",
			"Cumulative new session admissions routed to this Worker.",
			[]string{"worker"}, nil,
		),
	}
}

func (c *workerMetricsCollector) Describe(out chan<- *prometheus.Desc) {
	out <- c.ewmaMs
	out <- c.activeLeases
	out <- c.catchingUp
	out <- c.healthState
	out <- c.decodeSamples
	out <- c.admissions
}

func (c *workerMetricsCollector) Collect(out chan<- prometheus.Metric) {
	for _, s := range c.runtime.pool.WorkerSnapshots() {
		out <- prometheus.MustNewConstMetric(c.ewmaMs, prometheus.GaugeValue, s.EWMAMs, s.WorkerID)
		out <- prometheus.MustNewConstMetric(c.activeLeases, prometheus.GaugeValue, float64(s.ActiveLeases), s.WorkerID)
		out <- prometheus.MustNewConstMetric(c.catchingUp, prometheus.GaugeValue, float64(s.CatchingUp), s.WorkerID)
		out <- prometheus.MustNewConstMetric(c.healthState, prometheus.GaugeValue, float64(s.Health), s.WorkerID)
		out <- prometheus.MustNewConstMetric(c.decodeSamples, prometheus.CounterValue, float64(s.DecodeSamples), s.WorkerID)
		out <- prometheus.MustNewConstMetric(c.admissions, prometheus.CounterValue, float64(s.Admissions), s.WorkerID)
	}
}
