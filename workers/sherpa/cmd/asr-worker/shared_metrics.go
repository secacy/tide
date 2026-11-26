package main

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/secacy/tide-artisan/internal/realasr"
)

// sharedMetrics 只使用固定命令/结果标签，owner 不进行网络或日志 I/O。
// executor 在启动 HTTP 服务前设置一次；之后不再修改。
type sharedMetrics struct {
	executor         *realasr.Executor
	queue, execution *prometheus.HistogramVec
	outcomes         *prometheus.CounterVec
	state            [4]*prometheus.Desc
}

func newSharedMetrics(registry *prometheus.Registry) *sharedMetrics {
	buckets := []float64{.00001, .0001, .001, .005, .01, .025, .05, .1, .25, .5, 1, 2, 5}
	m := &sharedMetrics{
		queue:     prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "tide_asr_executor_queue_seconds", Help: "Accepted command enqueue to owner start; skipped commands excluded.", Buckets: buckets}, []string{"command"}),
		execution: prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "tide_asr_executor_execution_seconds", Help: "Owner command duration including decode snapshot and local cleanup; not pure native Decode.", Buckets: buckets}, []string{"command"}),
		outcomes:  prometheus.NewCounterVec(prometheus.CounterOpts{Name: "tide_asr_executor_commands_total", Help: "Accepted commands by fixed kind and terminal outcome."}, []string{"command", "outcome"}),
	}
	for i, name := range []string{"sessions", "queued_commands", "running_commands", "retained_sample_bytes"} {
		m.state[i] = prometheus.NewDesc("tide_asr_executor_"+name, "Local executor state; sessions include opening and actual cleanup.", nil, nil)
	}
	registry.MustRegister(m.queue, m.execution, m.outcomes, m)
	return m
}

func (m *sharedMetrics) observe(o realasr.ExecutorObservation) {
	outcome := "completed"
	if o.Failed {
		outcome = "failed"
	}
	if o.Skipped {
		outcome = "skipped"
	}
	m.outcomes.WithLabelValues(o.Kind, outcome).Inc()
	if !o.Skipped {
		m.queue.WithLabelValues(o.Kind).Observe(o.StartedAt.Sub(o.EnqueuedAt).Seconds())
		m.execution.WithLabelValues(o.Kind).Observe(o.FinishedAt.Sub(o.StartedAt).Seconds())
	}
}

func (m *sharedMetrics) Describe(out chan<- *prometheus.Desc) {
	for _, d := range m.state {
		out <- d
	}
}
func (m *sharedMetrics) Collect(out chan<- prometheus.Metric) {
	var s realasr.ExecutorSnapshot
	if m.executor != nil {
		s = m.executor.Snapshot()
	}
	values := []float64{float64(s.Sessions), float64(s.QueuedCommands), float64(s.RunningCommands), float64(s.RetainedSampleBytes)}
	for i, value := range values {
		out <- prometheus.MustNewConstMetric(m.state[i], prometheus.GaugeValue, value)
	}
}
