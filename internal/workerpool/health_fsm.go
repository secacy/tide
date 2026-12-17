package workerpool

import "time"

const maxHealthHistory = 512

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
	p.mu.Lock()
	defer p.mu.Unlock()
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
	p.mu.Lock()
	transitions := p.advanceCooldownsLocked(now)
	p.mu.Unlock()
	p.emitTransitions(transitions)
}

func (p *FailoverPool) advanceCooldownsLocked(now time.Time) []HealthTransition {
	if !p.healthFSMEnabled() {
		return nil
	}
	var transitions []HealthTransition
	median, _ := p.healthyMedianLocked()
	for i, e := range p.entries {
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

// evaluateWorkerOnObservationLocked 在收到新观测后推进指定 Worker 的健康状态机。
func (p *FailoverPool) evaluateWorkerOnObservationLocked(idx int, now time.Time, decodeCount uint32, sumTotalUs, maxTotalUs uint64) []HealthTransition {
	if !p.healthFSMEnabled() {
		return nil
	}
	id := p.entries[idx].worker.ID
	if p.quarantined[id] {
		return nil
	}
	transitions := p.advanceCooldownsLocked(now)
	switch p.health[idx].state {
	case HealthHealthy:
		if tr, ok := p.evaluateHealthyLocked(idx, id, now); ok {
			transitions = append(transitions, tr)
		}
	case HealthHalfOpen:
		if tr, ok := p.evaluateHalfOpenLocked(idx, id, now, decodeCount, sumTotalUs, maxTotalUs); ok {
			transitions = append(transitions, tr)
		}
	}
	return transitions
}

func (p *FailoverPool) evaluateHealthyLocked(idx int, id string, now time.Time) (HealthTransition, bool) {
	h := &p.health[idx]
	// 只有存在健康中位数且样本数足够时，才按绝对+相对双门槛判定变慢。
	thresholdMs, medianMs, hasMedian := p.thresholdLocked()
	if !hasMedian || p.ewma[idx].Samples() < p.cfg.MinSamples {
		h.breachSince = time.Time{}
		return HealthTransition{}, false
	}
	curMs := p.ewma[idx].ValueMs()
	if curMs <= thresholdMs {
		h.breachSince = time.Time{}
		return HealthTransition{}, false
	}
	if h.breachSince.IsZero() {
		h.breachSince = now
		return HealthTransition{}, false
	}
	if now.Sub(h.breachSince) < p.cfg.SustainedWindow {
		return HealthTransition{}, false
	}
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
	p.notifyLocked()
	return tr, true
}

func (p *FailoverPool) evaluateHalfOpenLocked(idx int, id string, now time.Time, decodeCount uint32, sumTotalUs, maxTotalUs uint64) (HealthTransition, bool) {
	// HalfOpen 阶段使用独立的 probeEWMA 评估真实 Decode 表现，避免降级前高位旧值误杀真恢复。
	if decodeCount == 0 {
		return HealthTransition{}, false
	}
	h := &p.health[idx]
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
			p.notifyLocked()
			return tr, true
		}
		return HealthTransition{}, false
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
	if h.probeElapsed < p.cfg.ProbeWindow || h.probeSamples < p.cfg.ProbeMinSamples {
		return HealthTransition{}, false
	}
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
	p.notifyLocked()
	return tr, true
}

// SlowDegradedWorkers 返回处于 SlowDegraded 且持续超过 minAge 的 Worker ID 列表。
func (p *FailoverPool) SlowDegradedWorkers(now time.Time, minAge time.Duration) []string {
	if !p.healthFSMEnabled() {
		return nil
	}
	p.mu.Lock()
	transitions := p.advanceCooldownsLocked(now)
	var out []string
	for i, e := range p.entries {
		if p.quarantined[e.worker.ID] {
			continue
		}
		h := &p.health[i]
		if h.state == HealthSlowDegraded && !h.degradedSince.IsZero() && now.Sub(h.degradedSince) >= minAge {
			out = append(out, e.worker.ID)
		}
	}
	p.mu.Unlock()
	p.emitTransitions(transitions)
	return out
}
