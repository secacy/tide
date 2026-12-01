package workerpool

import (
	"math"
	"sort"
	"time"
)

const (
	DefaultEWMARiseTau  = 2 * time.Second
	DefaultEWMADecayTau = 5 * time.Second
	DefaultEWMAInitial  = 30.0 // 冷启动保守先验（ms）
	minEWMAStep         = 10 * time.Millisecond
)

// WorkerHealth 表示 Worker 的调度健康状态。
type WorkerHealth uint8

const (
	HealthHealthy      WorkerHealth = 0
	HealthSlowDegraded WorkerHealth = 1
	HealthHalfOpen     WorkerHealth = 2
	HealthUnhealthy    WorkerHealth = 3
)

func (h WorkerHealth) String() string {
	switch h {
	case HealthHealthy:
		return "healthy"
	case HealthSlowDegraded:
		return "slow_degraded"
	case HealthHalfOpen:
		return "half_open"
	case HealthUnhealthy:
		return "unhealthy"
	default:
		return "unknown"
	}
}

// EWMAConfig 是 Peak-EWMA 延迟估计器的配置。
type EWMAConfig struct {
	RiseTau   time.Duration // 变慢时的上升时间常数
	DecayTau  time.Duration // 恢复时的下降时间常数
	InitialMs float64       // 冷启动默认延迟（ms）
}

func normalizeEWMAConfig(cfg EWMAConfig) EWMAConfig {
	if cfg.RiseTau <= 0 {
		cfg.RiseTau = DefaultEWMARiseTau
	}
	if cfg.DecayTau <= 0 {
		cfg.DecayTau = DefaultEWMADecayTau
	}
	if cfg.InitialMs <= 0 || math.IsNaN(cfg.InitialMs) || math.IsInf(cfg.InitialMs, 0) {
		cfg.InitialMs = DefaultEWMAInitial
	}
	return cfg
}

// PeakEWMA 按时间衰减估计单个 Worker 的实时执行延迟。
type PeakEWMA struct {
	cfg     EWMAConfig
	valueMs float64
	lastAt  time.Time
	samples uint64
}

// NewPeakEWMA 创建 PeakEWMA 实例。
func NewPeakEWMA(cfg EWMAConfig) PeakEWMA {
	cfg = normalizeEWMAConfig(cfg)
	return PeakEWMA{
		cfg:     cfg,
		valueMs: cfg.InitialMs,
	}
}

// ValueMs 返回当前延迟估计值（ms）。
func (e *PeakEWMA) ValueMs() float64 {
	if e.samples == 0 {
		return e.cfg.InitialMs
	}
	return e.valueMs
}

// ValueOrPriorMs 返回延迟估计值，尚无样本时使用外部先验值（如集群中位数）。
func (e *PeakEWMA) ValueOrPriorMs(priorMs float64) float64 {
	if e.samples > 0 {
		return e.valueMs
	}
	if priorMs > 0 && !math.IsNaN(priorMs) && !math.IsInf(priorMs, 0) {
		return priorMs
	}
	return e.cfg.InitialMs
}

// Samples 返回已采集的 Decode 样本总数。
func (e *PeakEWMA) Samples() uint64 { return e.samples }

// LastUpdated 返回最近一次更新时间。
func (e *PeakEWMA) LastUpdated() time.Time { return e.lastAt }

// ObserveDecode 用真实 Decode 耗时更新 EWMA（变慢用峰值快速响应，恢复用均值平滑回落）。
func (e *PeakEWMA) ObserveDecode(now time.Time, count uint32, sumTotalUs, maxTotalUs uint64) {
	if count == 0 {
		return
	}
	meanMs := float64(sumTotalUs) / float64(count) / 1000.0
	maxMs := float64(maxTotalUs) / 1000.0
	if maxMs < meanMs {
		maxMs = meanMs
	}
	if e.samples == 0 {
		e.valueMs = meanMs
		e.lastAt = now
		e.samples = uint64(count)
		if maxMs > e.valueMs {
			e.blend(now, maxMs, e.cfg.RiseTau)
		}
		return
	}
	if maxMs > e.valueMs {
		e.blend(now, maxMs, e.cfg.RiseTau)
	} else {
		e.blend(now, meanMs, e.cfg.DecayTau)
	}
	e.samples += uint64(count)
}

// ObserveFencePeak 用无 Decode 时的 Fence 排队耗时补充观测（只升不降，防静音洗白）。
func (e *PeakEWMA) ObserveFencePeak(now time.Time, fenceQueueWaitUs uint64) {
	waitMs := float64(fenceQueueWaitUs) / 1000.0
	if e.samples == 0 || waitMs <= e.valueMs {
		return
	}
	e.blend(now, waitMs, e.cfg.RiseTau)
}

func (e *PeakEWMA) blend(now time.Time, obsMs float64, tau time.Duration) {
	dt := now.Sub(e.lastAt)
	if dt < minEWMAStep {
		dt = minEWMAStep
	}
	alpha := 1.0 - math.Exp(-dt.Seconds()/tau.Seconds())
	e.valueMs = alpha*obsMs + (1.0-alpha)*e.valueMs
	if now.After(e.lastAt) {
		e.lastAt = now
	}
}

// WorkerStatsSnapshot 保存单个 Worker 当前的延迟、名额和健康态快照。
type WorkerStatsSnapshot struct {
	WorkerID      string
	Health        WorkerHealth
	EWMAMs        float64
	DecodeSamples uint64
	Admissions    uint64
	ActiveLeases  int
	Limit         int
	CatchingUp    int
}

func medianFloat64(values []float64) (float64, bool) {
	if len(values) == 0 {
		return 0, false
	}
	sorted := make([]float64, len(values))
	copy(sorted, values)
	sort.Float64s(sorted)
	mid := len(sorted) / 2
	if len(sorted)%2 == 1 {
		return sorted[mid], true
	}
	return (sorted[mid-1] + sorted[mid]) / 2.0, true
}
