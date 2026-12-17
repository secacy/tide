package main

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/secacy/tide-artisan/internal/mockasr"
)

// registerWorkerMetrics 将 Mock Worker 的核心流统计与共享处理名额导出至独立 Prometheus Registry。
func registerWorkerMetrics(registry *prometheus.Registry, worker *mockasr.Worker) {
	registry.MustRegister(
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "tide_mock_worker_active_streams",
			Help: "Currently active gRPC StreamingRecognize streams on this mock worker.",
		}, func() float64 {
			return float64(worker.StatsSnapshot().ActiveStreams)
		}),
		prometheus.NewCounterFunc(prometheus.CounterOpts{
			Name: "tide_mock_worker_streams_total",
			Help: "Total gRPC StreamingRecognize streams handled by this mock worker.",
		}, func() float64 {
			return float64(worker.StatsSnapshot().TotalStreams)
		}),
		prometheus.NewCounterFunc(prometheus.CounterOpts{
			Name: "tide_mock_worker_chunks_processed_total",
			Help: "Total audio chunks processed by this mock worker.",
		}, func() float64 {
			return float64(worker.StatsSnapshot().ChunksProcessed)
		}),
		prometheus.NewCounterFunc(prometheus.CounterOpts{
			Name: "tide_mock_worker_fences_processed_total",
			Help: "Total ReplayFence requests acknowledged by this mock worker.",
		}, func() float64 {
			return float64(worker.StatsSnapshot().FencesProcessed)
		}),
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "tide_mock_worker_processing_in_use",
			Help: "In-use shared processing slots on this mock worker (0 when limit disabled).",
		}, func() float64 {
			snap, enabled := worker.ProcessingSnapshot()
			if !enabled {
				return 0
			}
			return float64(snap.InUse)
		}),
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "tide_mock_worker_processing_waiting",
			Help: "Requests waiting for shared processing slots on this mock worker (0 when limit disabled).",
		}, func() float64 {
			snap, enabled := worker.ProcessingSnapshot()
			if !enabled {
				return 0
			}
			return float64(snap.Waiting)
		}),
	)
}
