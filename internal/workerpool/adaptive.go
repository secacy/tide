package workerpool

import (
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"time"
)

// ErrNoSlowTarget 表示当前没有满足健康、空槽、无追赶且达到相对收益门槛的慢迁移目标。
var ErrNoSlowTarget = errors.New("no eligible slow migration target")

// RoutingStrategy 定义 Worker 调度池的选路策略。
type RoutingStrategy string

const (
	StrategyHealthyMaxFree RoutingStrategy = "healthy_max_free" // 方向 4 原默认策略：优先剩余本地名额最多
	StrategySWRR           RoutingStrategy = "swrr"             // Baseline A：静态平滑加权轮询（过滤满载和硬故障，不感知慢态）
	StrategyP2CEWMA        RoutingStrategy = "p2c_ewma"         // Baseline B / Target C：P2C + Peak-EWMA + 追赶惩罚
	StrategyFullScanEWMA   RoutingStrategy = "fullscan_ewma"    // Control D：全量遍历最小代价 + Peak-EWMA
)

const (
	DefaultAbsThresholdMs  = 120.0
	DefaultRelativeRatio   = 2.0
	DefaultMinSamples      = 5
	DefaultSustainedWindow = 3 * time.Second
	DefaultInitialCooldown = 10 * time.Second
	DefaultMaxCooldown     = 60 * time.Second
	DefaultProbeWindow     = 5 * time.Second
	DefaultProbeMinSamples = 10
	DefaultCatchUpPenalty  = 1.5
	maxProbeStepAccum      = 1 * time.Second
)

// HealthTransition 记录单次 Worker 健康态迁移，用于日志与离线不变量分析。
type HealthTransition struct {
	At       time.Time
	WorkerID string
	From     WorkerHealth
	To       WorkerHealth
	Reason   string
	EWMAMs   float64
	MedianMs float64
}

// AdaptiveConfig 配置统一调度池的策略、EWMA 与节点慢态恢复状态机。
type AdaptiveConfig struct {
	Strategy        RoutingStrategy
	Weights         []int64       // 仅 SWRR 使用；为空时默认各节点权重为 1
	EWMA            EWMAConfig    // Peak-EWMA 参数
	AbsThresholdMs  float64       // 判定变慢的绝对阈值（ms）
	RelativeRatio   float64       // 判定变慢的相对中位数倍率
	MinSamples      uint64        // 判定变慢前至少需要的 Decode 样本数
	SustainedWindow time.Duration // 持续超标多久后转入 SlowDegraded
	InitialCooldown time.Duration // SlowDegraded 初始冷却时间
	MaxCooldown     time.Duration // 假恢复退避的冷却上限
	ProbeWindow     time.Duration // HalfOpen 转 Healthy 所需的持续健康流量时长
	ProbeMinSamples uint64        // HalfOpen 转 Healthy 所需的最少 Decode 样本数
	CatchUpPenalty  float64       // 代价函数中的追赶惩罚系数 λ
	Seed            uint64        // P2C 随机种子，用于实验可复现
	Now             func() time.Time
	OnHealthChange  func(HealthTransition)
}

func normalizeAdaptiveConfig(cfg AdaptiveConfig, n int) (AdaptiveConfig, error) {
	if cfg.Strategy == "" {
		cfg.Strategy = StrategyHealthyMaxFree
	}
	switch cfg.Strategy {
	case StrategyHealthyMaxFree, StrategySWRR, StrategyP2CEWMA, StrategyFullScanEWMA:
	default:
		return cfg, fmt.Errorf("unknown routing strategy %q", cfg.Strategy)
	}
	if len(cfg.Weights) > 0 {
		if len(cfg.Weights) != n {
			return cfg, fmt.Errorf("worker weights count %d does not match workers count %d", len(cfg.Weights), n)
		}
		var total int64
		for _, w := range cfg.Weights {
			if w <= 0 {
				return cfg, fmt.Errorf("worker weight must be positive")
			}
			if w > MaxTotalWeight-total {
				return cfg, fmt.Errorf("total worker weight exceeds limit")
			}
			total += w
		}
	}
	cfg.EWMA = normalizeEWMAConfig(cfg.EWMA)
	if cfg.AbsThresholdMs <= 0 {
		cfg.AbsThresholdMs = DefaultAbsThresholdMs
	}
	if cfg.RelativeRatio <= 0 {
		cfg.RelativeRatio = DefaultRelativeRatio
	}
	if cfg.MinSamples == 0 {
		cfg.MinSamples = DefaultMinSamples
	}
	if cfg.SustainedWindow <= 0 {
		cfg.SustainedWindow = DefaultSustainedWindow
	}
	if cfg.InitialCooldown <= 0 {
		cfg.InitialCooldown = DefaultInitialCooldown
	}
	if cfg.MaxCooldown <= 0 {
		cfg.MaxCooldown = DefaultMaxCooldown
	}
	if cfg.MaxCooldown < cfg.InitialCooldown {
		cfg.MaxCooldown = cfg.InitialCooldown
	}
	if cfg.ProbeWindow <= 0 {
		cfg.ProbeWindow = DefaultProbeWindow
	}
	if cfg.ProbeMinSamples == 0 {
		cfg.ProbeMinSamples = DefaultProbeMinSamples
	}
	if cfg.CatchUpPenalty <= 0 || math.IsNaN(cfg.CatchUpPenalty) || math.IsInf(cfg.CatchUpPenalty, 0) {
		cfg.CatchUpPenalty = DefaultCatchUpPenalty
	}
	if cfg.Seed == 0 {
		cfg.Seed = 1
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	return cfg, nil
}

// workerHealthState 维护单个 Worker 的慢态降级、冷却退避与半开探针状态。
type workerHealthState struct {
	state           WorkerHealth
	breachSince     time.Time
	degradedSince   time.Time
	cooldown        time.Duration
	cooldownUntil   time.Time
	halfOpenSince   time.Time
	probeInFlight   bool
	probeEWMA       PeakEWMA
	probeLastAt     time.Time
	probeElapsed    time.Duration
	probeSamples    uint64
	probeBadSamples uint64
}

func (p *FailoverPool) healthFSMEnabled() bool {
	return p.cfg.Strategy == StrategyP2CEWMA || p.cfg.Strategy == StrategyFullScanEWMA
}

func (p *FailoverPool) now() time.Time {
	if p.cfg.Now != nil {
		return p.cfg.Now()
	}
	return time.Now()
}

const maxHealthHistory = 512

func (p *FailoverPool) recordTransitionLocked(tr HealthTransition) {
	if len(p.healthHistory) >= maxHealthHistory {
		copy(p.healthHistory, p.healthHistory[1:])
		p.healthHistory[len(p.healthHistory)-1] = tr
		return
	}
	p.healthHistory = append(p.healthHistory, tr)
}

// HealthHistory 返回记录的健康态变更历史副本。
func (p *FailoverPool) HealthHistory() []HealthTransition {
	p.base.mu.Lock()
	defer p.base.mu.Unlock()
	out := make([]HealthTransition, len(p.healthHistory))
	copy(out, p.healthHistory)
	return out
}

func (p *FailoverPool) emitTransitions(transitions []HealthTransition) {
	if p.cfg.OnHealthChange == nil {
		return
	}
	for _, tr := range transitions {
		p.cfg.OnHealthChange(tr)
	}
}

// EvaluateHealth 推进冷却到期的 SlowDegraded 节点进入 HalfOpen。
func (p *FailoverPool) EvaluateHealth(now time.Time) {
	if !p.healthFSMEnabled() {
		return
	}
	p.base.mu.Lock()
	transitions := p.advanceCooldownsLocked(now)
	p.base.mu.Unlock()
	p.emitTransitions(transitions)
}

func (p *FailoverPool) advanceCooldownsLocked(now time.Time) []HealthTransition {
	if !p.healthFSMEnabled() {
		return nil
	}
	var transitions []HealthTransition
	median, _ := p.healthyMedianLocked()
	for i, e := range p.base.entries {
		if p.quarantined[e.worker.ID] {
			continue
		}
		h := &p.health[i]
		if h.state == HealthSlowDegraded && !h.cooldownUntil.IsZero() && !now.Before(h.cooldownUntil) {
			h.state = HealthHalfOpen
			h.halfOpenSince = now
			h.probeInFlight = false
			h.probeEWMA = NewPeakEWMA(p.cfg.EWMA)
			h.probeLastAt = time.Time{}
			h.probeElapsed = 0
			h.probeSamples = 0
			h.probeBadSamples = 0
			tr := HealthTransition{
				At:       now,
				WorkerID: e.worker.ID,
				From:     HealthSlowDegraded,
				To:       HealthHalfOpen,
				Reason:   "cooldown_expired",
				EWMAMs:   p.ewma[i].ValueMs(),
				MedianMs: median,
			}
			p.recordTransitionLocked(tr)
			transitions = append(transitions, tr)
			p.notifyLocked()
		}
	}
	return transitions
}

func (p *FailoverPool) thresholdLocked() (thresholdMs, medianMs float64, hasMedian bool) {
	medianMs, hasMedian = p.healthyMedianLocked()
	thresholdMs = p.cfg.AbsThresholdMs
	if hasMedian {
		if rel := p.cfg.RelativeRatio * medianMs; rel > thresholdMs {
			thresholdMs = rel
		}
	}
	return thresholdMs, medianMs, hasMedian
}

// evaluateWorkerOnObservation 在收到新观测后推进指定 Worker 的健康状态机。
func (p *FailoverPool) evaluateWorkerOnObservationLocked(idx int, now time.Time, decodeCount uint32, sumTotalUs, maxTotalUs uint64) []HealthTransition {
	if !p.healthFSMEnabled() {
		return nil
	}
	id := p.base.entries[idx].worker.ID
	if p.quarantined[id] {
		return nil
	}
	transitions := p.advanceCooldownsLocked(now)
	h := &p.health[idx]

	switch h.state {
	case HealthHealthy:
		// 只有存在健康中位数且样本数足够时，才按绝对+相对双门槛判定变慢。
		thresholdMs, medianMs, hasMedian := p.thresholdLocked()
		if !hasMedian || p.ewma[idx].Samples() < p.cfg.MinSamples {
			h.breachSince = time.Time{}
			return transitions
		}
		curMs := p.ewma[idx].ValueMs()
		if curMs > thresholdMs {
			if h.breachSince.IsZero() {
				h.breachSince = now
			} else if now.Sub(h.breachSince) >= p.cfg.SustainedWindow {
				h.state = HealthSlowDegraded
				h.breachSince = time.Time{}
				h.degradedSince = now
				if h.cooldown <= 0 {
					h.cooldown = p.cfg.InitialCooldown
				}
				h.cooldownUntil = now.Add(h.cooldown)
				tr := HealthTransition{
					At:       now,
					WorkerID: id,
					From:     HealthHealthy,
					To:       HealthSlowDegraded,
					Reason:   "sustained_slow",
					EWMAMs:   curMs,
					MedianMs: medianMs,
				}
				p.recordTransitionLocked(tr)
				transitions = append(transitions, tr)
				p.notifyLocked()
			}
		} else {
			h.breachSince = time.Time{}
		}

	case HealthHalfOpen:
		// HalfOpen 阶段使用独立的 probeEWMA 评估真实 Decode 表现，避免降级前高位旧值误杀真恢复。
		if decodeCount == 0 {
			return transitions
		}
		h.probeEWMA.ObserveDecode(now, decodeCount, sumTotalUs, maxTotalUs)
		h.probeSamples += uint64(decodeCount)
		thresholdMs, medianMs, _ := p.thresholdLocked()
		probeMs := h.probeEWMA.ValueMs()

		if probeMs > thresholdMs {
			h.probeBadSamples++
			h.probeElapsed = 0
			h.probeLastAt = time.Time{}
			// 连续 2 次探针观测超标即判定假恢复，立即回退并指数退避。
			if h.probeBadSamples >= 2 {
				h.state = HealthSlowDegraded
				h.degradedSince = now
				h.probeInFlight = false
				if h.cooldown <= 0 {
					h.cooldown = p.cfg.InitialCooldown
				} else {
					h.cooldown = min(h.cooldown*2, p.cfg.MaxCooldown)
				}
				h.cooldownUntil = now.Add(h.cooldown)
				p.ewma[idx] = h.probeEWMA
				tr := HealthTransition{
					At:       now,
					WorkerID: id,
					From:     HealthHalfOpen,
					To:       HealthSlowDegraded,
					Reason:   "probe_failed",
					EWMAMs:   probeMs,
					MedianMs: medianMs,
				}
				p.recordTransitionLocked(tr)
				transitions = append(transitions, tr)
				p.notifyLocked()
			}
			return transitions
		}

		// 探针表现健康：累计真实活跃时长与样本数，双门槛均满足后恢复 Healthy。
		h.probeBadSamples = 0
		if !h.probeLastAt.IsZero() && now.After(h.probeLastAt) {
			step := now.Sub(h.probeLastAt)
			if step > maxProbeStepAccum {
				step = maxProbeStepAccum
			}
			h.probeElapsed += step
		}
		h.probeLastAt = now
		if h.probeElapsed >= p.cfg.ProbeWindow && h.probeSamples >= p.cfg.ProbeMinSamples {
			h.state = HealthHealthy
			h.degradedSince = time.Time{}
			h.probeInFlight = false
			h.cooldown = p.cfg.InitialCooldown
			h.cooldownUntil = time.Time{}
			h.breachSince = time.Time{}
			p.ewma[idx] = h.probeEWMA
			tr := HealthTransition{
				At:       now,
				WorkerID: id,
				From:     HealthHalfOpen,
				To:       HealthHealthy,
				Reason:   "probe_recovered",
				EWMAMs:   probeMs,
				MedianMs: medianMs,
			}
			p.recordTransitionLocked(tr)
			transitions = append(transitions, tr)
			p.notifyLocked()
		}
	}
	return transitions
}

// scoreLocked 计算单个 Worker 的调度代价分：ewma_ms * (active_leases + 1 + λ * catching_up)。
func (p *FailoverPool) scoreLocked(idx int, priorMs float64) float64 {
	ewmaMs := p.ewma[idx].ValueOrPriorMs(priorMs)
	e := &p.base.entries[idx]
	load := float64(e.inUse) + 1.0 + p.cfg.CatchUpPenalty*float64(p.catchingUp[idx])
	return ewmaMs * load
}

func (p *FailoverPool) selectSWRRLocked(excluded map[string]bool) int {
	b := p.base
	chosen := -1
	var eligibleTotal int64
	for i := range b.entries {
		e := &b.entries[i]
		if p.quarantined[e.worker.ID] || excluded[e.worker.ID] || e.inUse >= e.limit {
			continue
		}
		eligibleTotal += p.swrrWeight[i]
		p.swrrCurrent[i] += p.swrrWeight[i]
		if chosen < 0 || p.swrrCurrent[i] > p.swrrCurrent[chosen] {
			chosen = i
		}
	}
	if chosen >= 0 {
		p.swrrCurrent[chosen] -= eligibleTotal
	}
	return chosen
}

// selectAdaptiveLocked 执行 P2C+EWMA 或 FullScan+EWMA 选路，新流入口优先放行单路 HalfOpen 探针。
func (p *FailoverPool) selectAdaptiveLocked(excluded map[string]bool, forMigration bool) (chosen int, isHalfOpenProbe bool) {
	b := p.base
	// 新会话准入时，若有空闲且无在途探针的 HalfOpen 节点，确定性放行 1 路探针流避免饿死。
	if !forMigration {
		probeIdx := -1
		for i := range b.entries {
			e := &b.entries[i]
			if p.quarantined[e.worker.ID] || excluded[e.worker.ID] || e.inUse > 0 || e.limit <= 0 {
				continue
			}
			h := &p.health[i]
			if h.state == HealthHalfOpen && !h.probeInFlight {
				if probeIdx < 0 || h.halfOpenSince.Before(p.health[probeIdx].halfOpenSince) {
					probeIdx = i
				}
			}
		}
		if probeIdx >= 0 {
			return probeIdx, true
		}
	}

	healthy := make([]int, 0, len(b.entries))
	slow := make([]int, 0, len(b.entries))
	for step := range len(b.entries) {
		i := (b.next + step) % len(b.entries)
		e := &b.entries[i]
		if p.quarantined[e.worker.ID] || excluded[e.worker.ID] || e.inUse >= e.limit {
			continue
		}
		switch p.health[i].state {
		case HealthHealthy:
			healthy = append(healthy, i)
		case HealthSlowDegraded:
			if !forMigration {
				slow = append(slow, i)
			}
		}
	}

	candidates := healthy
	if len(candidates) == 0 {
		candidates = slow
	}
	if len(candidates) == 0 {
		return -1, false
	}
	if len(candidates) == 1 {
		return candidates[0], false
	}

	prior, _ := p.healthyMedianLocked()
	if p.cfg.Strategy == StrategyP2CEWMA {
		a := p.rng.IntN(len(candidates))
		c := p.rng.IntN(len(candidates) - 1)
		if c >= a {
			c++
		}
		ia, ic := candidates[a], candidates[c]
		if p.scoreLocked(ia, prior) <= p.scoreLocked(ic, prior) {
			return ia, false
		}
		return ic, false
	}

	// StrategyFullScanEWMA：遍历全部候选取最小代价分，同分按 b.next 顺序轮转。
	best := candidates[0]
	bestScore := p.scoreLocked(best, prior)
	for _, idx := range candidates[1:] {
		s := p.scoreLocked(idx, prior)
		if s < bestScore {
			best = idx
			bestScore = s
		}
	}
	return best, false
}

func newSeededRand(seed uint64) *rand.Rand {
	return rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))
}

// SlowDegradedWorkers 返回处于 SlowDegraded 且持续超过 minAge 的 Worker ID 列表。
func (p *FailoverPool) SlowDegradedWorkers(now time.Time, minAge time.Duration) []string {
	if !p.healthFSMEnabled() {
		return nil
	}
	p.base.mu.Lock()
	transitions := p.advanceCooldownsLocked(now)
	var out []string
	for i, e := range p.base.entries {
		if p.quarantined[e.worker.ID] {
			continue
		}
		h := &p.health[i]
		if h.state == HealthSlowDegraded && !h.degradedSince.IsZero() && now.Sub(h.degradedSince) >= minAge {
			out = append(out, e.worker.ID)
		}
	}
	p.base.mu.Unlock()
	p.emitTransitions(transitions)
	return out
}

// TryAcquireSlowTarget 为慢迁移原子预占一个健康、空闲、无追赶且满足收益门槛的目标 Worker。
func (p *FailoverPool) TryAcquireSlowTarget(sourceWorkerID string, minGainRatio float64) (*WorkerLease, error) {
	if minGainRatio <= 0 || minGainRatio >= 1.0 {
		minGainRatio = 0.6
	}
	b := p.base
	b.mu.Lock()
	now := p.now()
	transitions := p.advanceCooldownsLocked(now)

	srcIdx, ok := p.indexByID[sourceWorkerID]
	if !ok {
		b.mu.Unlock()
		p.emitTransitions(transitions)
		return nil, ErrNoSlowTarget
	}
	var srcEWMA float64
	if p.health[srcIdx].state == HealthHalfOpen && p.health[srcIdx].probeSamples > 0 {
		srcEWMA = p.health[srcIdx].probeEWMA.ValueMs()
	} else if p.ewma[srcIdx].Samples() > 0 {
		srcEWMA = p.ewma[srcIdx].ValueMs()
	} else {
		b.mu.Unlock()
		p.emitTransitions(transitions)
		return nil, ErrNoSlowTarget
	}
	// 源节点必须实际跨过绝对慢阈值，防止健康区间内的轻微波动误触发软水位前置慢迁移。
	if srcEWMA < p.cfg.AbsThresholdMs {
		b.mu.Unlock()
		p.emitTransitions(transitions)
		return nil, ErrNoSlowTarget
	}

	maxTargetEWMA := srcEWMA * minGainRatio
	prior, _ := p.healthyMedianLocked()
	candidates := make([]int, 0, len(b.entries))
	for step := range len(b.entries) {
		i := (b.next + step) % len(b.entries)
		if i == srcIdx {
			continue
		}
		e := &b.entries[i]
		if p.quarantined[e.worker.ID] || p.health[i].state != HealthHealthy || e.inUse >= e.limit || p.catchingUp[i] > 0 {
			continue
		}
		targetEWMA := p.ewma[i].ValueOrPriorMs(prior)
		if targetEWMA > maxTargetEWMA {
			continue
		}
		candidates = append(candidates, i)
	}
	if len(candidates) == 0 {
		b.mu.Unlock()
		p.emitTransitions(transitions)
		return nil, ErrNoSlowTarget
	}

	chosen := candidates[0]
	if len(candidates) >= 2 {
		if p.cfg.Strategy == StrategyP2CEWMA {
			a := p.rng.IntN(len(candidates))
			c := p.rng.IntN(len(candidates) - 1)
			if c >= a {
				c++
			}
			ia, ic := candidates[a], candidates[c]
			if p.scoreLocked(ia, prior) <= p.scoreLocked(ic, prior) {
				chosen = ia
			} else {
				chosen = ic
			}
		} else {
			bestScore := p.scoreLocked(chosen, prior)
			for _, idx := range candidates[1:] {
				if s := p.scoreLocked(idx, prior); s < bestScore {
					chosen = idx
					bestScore = s
				}
			}
		}
	}

	b.entries[chosen].inUse++
	b.next = (chosen + 1) % len(b.entries)
	worker := b.entries[chosen].worker
	b.mu.Unlock()
	p.emitTransitions(transitions)

	return &WorkerLease{
		worker: worker,
		release: func() {
			b.mu.Lock()
			b.entries[chosen].inUse--
			p.notifyLocked()
			b.mu.Unlock()
		},
	}, nil
}
