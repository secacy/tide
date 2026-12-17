package loadgen

import (
	"math"
	"sort"
	"time"

	"github.com/secacy/tide-artisan/internal/wsclient"
)

// LatencySummary 描述一组毫秒级时延观测的分位数与最大值。
type LatencySummary struct {
	Count  int      `json:"count"`
	P50Ms  *float64 `json:"p50_ms"`
	P95Ms  *float64 `json:"p95_ms"`
	P99Ms  *float64 `json:"p99_ms"`
	P999Ms *float64 `json:"p999_ms"`
	MaxMs  *float64 `json:"max_ms"`
}

// SteadySummary 描述稳态并发窗口的聚合压测报告。
type SteadySummary struct {
	SteadyConcurrency       int            `json:"steady_concurrency"`
	AudioSeconds            int            `json:"audio_seconds"`
	RampDurationSeconds     float64        `json:"ramp_duration_seconds"`
	SteadyDurationSeconds   float64        `json:"steady_duration_seconds"`
	SteadyStartAt           time.Time      `json:"steady_start_at"`
	SteadyEndAt             time.Time      `json:"steady_end_at"`
	CancelRate              float64        `json:"cancel_rate"`
	SessionsTotal           int            `json:"sessions_total"`
	SessionsSteadyWindow    int            `json:"sessions_steady_window"`
	SessionsCompleted       int            `json:"sessions_completed"`
	SessionsPlannedCanceled int            `json:"sessions_planned_canceled"`
	SessionsFailed          int            `json:"sessions_failed"`
	SeqErrors               int            `json:"seq_errors"`
	FailureBreakdown        map[string]int `json:"failure_breakdown"`
	ChunkSendLagMs          LatencySummary `json:"chunk_send_lag_ms"`
	SendLagMs               LatencySummary `json:"send_lag_ms"`
	AudioPartialMs          LatencySummary `json:"audio_partial_ms"`
	EndToCompletedMs        LatencySummary `json:"end_to_completed_ms"`
}

// SummarizeLagBuckets 从 AudioWriteLagBoundsMs 固定直方图桶估算分位数。
func SummarizeLagBuckets(buckets []int, maxMs float64) LatencySummary {
	var total int
	for _, c := range buckets {
		total += c
	}
	if total == 0 {
		return LatencySummary{}
	}
	pct := func(q float64) *float64 {
		target := max(1, int(math.Ceil(q*float64(total))))
		acc := 0
		for i, c := range buckets {
			acc += c
			if acc >= target {
				var v float64
				if i < len(wsclient.AudioWriteLagBoundsMs) {
					v = wsclient.AudioWriteLagBoundsMs[i]
				} else {
					v = math.Round(maxMs*1000) / 1000
				}
				return &v
			}
		}
		v := math.Round(maxMs*1000) / 1000
		return &v
	}
	maxV := math.Round(maxMs*1000) / 1000
	return LatencySummary{
		Count:  total,
		P50Ms:  pct(0.50),
		P95Ms:  pct(0.95),
		P99Ms:  pct(0.99),
		P999Ms: pct(0.999),
		MaxMs:  &maxV,
	}
}

// SummarizeMs 从原始毫秒样本计算精确顺序统计分位数（不修改入参切片）。
func SummarizeMs(vals []float64) LatencySummary {
	n := len(vals)
	if n == 0 {
		return LatencySummary{}
	}
	sorted := append([]float64(nil), vals...)
	sort.Float64s(sorted)
	pct := func(q float64) *float64 {
		idx := max(1, int(math.Ceil(q*float64(n)))) - 1
		if idx >= n {
			idx = n - 1
		}
		v := math.Round(sorted[idx]*1000) / 1000
		return &v
	}
	maxV := math.Round(sorted[n-1]*1000) / 1000
	return LatencySummary{
		Count:  n,
		P50Ms:  pct(0.50),
		P95Ms:  pct(0.95),
		P99Ms:  pct(0.99),
		P999Ms: pct(0.999),
		MaxMs:  &maxV,
	}
}
