package workerpool

import (
	"math/rand/v2"
	"sync"
	"time"
)

// FailoverPool 统一管理多 Worker 的本地容量占位、延迟观测、健康状态机与选路策略。
type FailoverPool struct {
	mu            sync.Mutex
	entries       []capacityEntry
	next          int
	cfg           AdaptiveConfig
	indexByID     map[string]int
	quarantined   map[string]bool
	ewma          []PeakEWMA
	health        []workerHealthState
	catchingUp    []int
	admissions    []uint64
	healthHistory []HealthTransition
	swrrWeight    []int64
	swrrCurrent   []int64
	rng           *rand.Rand
	changed       chan struct{}
}

// NewFailoverPool 使用方向 4 原默认策略（healthy_max_free）创建调度池。
func NewFailoverPool(workers []WorkerCapacity) (*FailoverPool, error) {
	return NewAdaptivePool(workers, AdaptiveConfig{Strategy: StrategyHealthyMaxFree})
}

// NewAdaptivePool 按指定策略（swrr / p2c_ewma / fullscan_ewma / healthy_max_free）创建统一调度池。
func NewAdaptivePool(workers []WorkerCapacity, cfg AdaptiveConfig) (*FailoverPool, error) {
	entries, err := buildCapacityEntries(workers)
	if err != nil {
		return nil, err
	}
	cfg, err = normalizeAdaptiveConfig(cfg, len(entries))
	if err != nil {
		return nil, err
	}
	n := len(entries)
	indexByID := make(map[string]int, n)
	ewmas := make([]PeakEWMA, n)
	health := make([]workerHealthState, n)
	weights := make([]int64, n)
	for i, e := range entries {
		indexByID[e.worker.ID] = i
		ewmas[i] = NewPeakEWMA(cfg.EWMA)
		health[i] = workerHealthState{
			state:    HealthHealthy,
			cooldown: cfg.InitialCooldown,
		}
		if len(cfg.Weights) > 0 {
			weights[i] = cfg.Weights[i]
		} else {
			weights[i] = 1
		}
	}
	return &FailoverPool{
		entries:     entries,
		cfg:         cfg,
		indexByID:   indexByID,
		quarantined: map[string]bool{},
		ewma:        ewmas,
		health:      health,
		catchingUp:  make([]int, n),
		admissions:  make([]uint64, n),
		swrrWeight:  weights,
		swrrCurrent: make([]int64, n),
		rng:         newSeededRand(cfg.Seed),
		changed:     make(chan struct{}),
	}, nil
}

// Strategy 返回当前生效的选路策略。
func (p *FailoverPool) Strategy() RoutingStrategy { return p.cfg.Strategy }

// ObserveDecodeTiming 上报单个 Worker 的 Decode 耗时，并推进健康状态机。
func (p *FailoverPool) ObserveDecodeTiming(workerID string, now time.Time, count uint32, sumTotalUs, maxTotalUs uint64) {
	if count == 0 {
		return
	}
	p.mu.Lock()
	idx, ok := p.indexByID[workerID]
	if !ok {
		p.mu.Unlock()
		return
	}
	if p.health[idx].state != HealthHalfOpen {
		p.ewma[idx].ObserveDecode(now, count, sumTotalUs, maxTotalUs)
	}
	transitions := p.evaluateWorkerOnObservationLocked(idx, now, count, sumTotalUs, maxTotalUs)
	p.mu.Unlock()
	p.emitTransitions(transitions)
}

// ObserveFenceWait 上报无 Decode 时的 Fence 排队耗时，并推进健康状态机。
func (p *FailoverPool) ObserveFenceWait(workerID string, now time.Time, fenceQueueWaitUs uint64) {
	p.mu.Lock()
	idx, ok := p.indexByID[workerID]
	if !ok {
		p.mu.Unlock()
		return
	}
	if p.health[idx].state != HealthHalfOpen {
		p.ewma[idx].ObserveFencePeak(now, fenceQueueWaitUs)
	}
	transitions := p.evaluateWorkerOnObservationLocked(idx, now, 0, 0, 0)
	p.mu.Unlock()
	p.emitTransitions(transitions)
}

// BeginCatchingUp 标记目标 Worker 增加一路迁移追赶，返回结束追赶的释放函数。
func (p *FailoverPool) BeginCatchingUp(workerID string) func() {
	p.mu.Lock()
	idx, ok := p.indexByID[workerID]
	if !ok {
		p.mu.Unlock()
		return func() {}
	}
	p.catchingUp[idx]++
	p.mu.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			p.mu.Lock()
			if p.catchingUp[idx] > 0 {
				p.catchingUp[idx]--
			}
			p.notifyLocked()
			p.mu.Unlock()
		})
	}
}

func (p *FailoverPool) healthyMedianLocked() (float64, bool) {
	// 小集群（<=16 Worker）在栈上原地插入排序求中位数，消除持锁期间的堆分配。
	var stack [16]float64
	vals := stack[:0]
	if len(p.entries) > len(stack) {
		vals = make([]float64, 0, len(p.entries))
	}
	for i, e := range p.entries {
		if p.quarantined[e.worker.ID] || p.health[i].state != HealthHealthy || p.ewma[i].Samples() == 0 {
			continue
		}
		v := p.ewma[i].ValueMs()
		vals = append(vals, v)
		for j := len(vals) - 1; j > 0 && vals[j-1] > vals[j]; j-- {
			vals[j-1], vals[j] = vals[j], vals[j-1]
		}
	}
	n := len(vals)
	if n == 0 {
		return 0, false
	}
	mid := n / 2
	if n%2 == 1 {
		return vals[mid], true
	}
	return (vals[mid-1] + vals[mid]) / 2.0, true
}

// WorkerSnapshots 返回全部 Worker 的当前观测快照。
func (p *FailoverPool) WorkerSnapshots() []WorkerStatsSnapshot {
	p.mu.Lock()
	transitions := p.advanceCooldownsLocked(p.now())
	prior, _ := p.healthyMedianLocked()
	out := make([]WorkerStatsSnapshot, len(p.entries))
	for i, e := range p.entries {
		health := p.health[i].state
		if p.quarantined[e.worker.ID] {
			health = HealthUnhealthy
		}
		ewmaMs := p.ewma[i].ValueOrPriorMs(prior)
		samples := p.ewma[i].Samples()
		if health == HealthHalfOpen && p.health[i].probeSamples > 0 {
			ewmaMs = p.health[i].probeEWMA.ValueMs()
			samples += p.health[i].probeSamples
		}
		out[i] = WorkerStatsSnapshot{
			WorkerID:      e.worker.ID,
			Health:        health,
			EWMAMs:        ewmaMs,
			DecodeSamples: samples,
			Admissions:    p.admissions[i],
			ActiveLeases:  e.inUse,
			Limit:         e.limit,
			CatchingUp:    p.catchingUp[i],
		}
	}
	p.mu.Unlock()
	p.emitTransitions(transitions)
	return out
}

func (p *FailoverPool) notifyLocked() { close(p.changed); p.changed = make(chan struct{}) }

// Changed 返回状态变更通知通道，调用方须在尝试获取名额前先获取。
func (p *FailoverPool) Changed() <-chan struct{} {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.changed
}

// Quarantine 将硬故障 Worker 标记为永久 Unhealthy（优先级高于慢态状态机）；未知 ID 静默忽略。
func (p *FailoverPool) Quarantine(id string) {
	p.mu.Lock()
	idx, ok := p.indexByID[id]
	if !ok || p.quarantined[id] {
		p.mu.Unlock()
		return
	}
	p.quarantined[id] = true
	prev := p.health[idx].state
	p.health[idx].state = HealthUnhealthy
	p.health[idx].probeInFlight = false
	median, _ := p.healthyMedianLocked()
	tr := HealthTransition{
		At:       p.now(),
		WorkerID: id,
		From:     prev,
		To:       HealthUnhealthy,
		Reason:   "quarantined",
		EWMAMs:   p.ewma[idx].ValueMs(),
		MedianMs: median,
	}
	p.recordTransitionLocked(tr)
	p.notifyLocked()
	p.mu.Unlock()
	p.emitTransitions([]HealthTransition{tr})
}

// TryAcquire 为新会话申请一个 Worker 本地名额。
func (p *FailoverPool) TryAcquire() (*WorkerLease, error) {
	return p.tryAcquire(nil, false)
}

// TryAcquireExcluding 为迁移申请目标 Worker 名额（排除 excluded；自适应策略下仅选 Healthy 节点）。
func (p *FailoverPool) TryAcquireExcluding(excluded map[string]bool) (*WorkerLease, error) {
	return p.tryAcquire(excluded, true)
}

func (p *FailoverPool) tryAcquire(excluded map[string]bool, forMigration bool) (*WorkerLease, error) {
	p.mu.Lock()
	transitions := p.advanceCooldownsLocked(p.now())

	chosen := -1
	isHalfOpenProbe := false
	switch p.cfg.Strategy {
	case StrategySWRR:
		chosen = p.selectSWRRLocked(excluded)
	case StrategyP2CEWMA, StrategyFullScanEWMA:
		chosen, isHalfOpenProbe = p.selectAdaptiveLocked(excluded, forMigration)
	default:
		// StrategyHealthyMaxFree：选剩余本地名额最多者，同额轮转。
		free := 0
		for step := range len(p.entries) {
			i := (p.next + step) % len(p.entries)
			e := &p.entries[i]
			n := e.limit - e.inUse
			if !p.quarantined[e.worker.ID] && !excluded[e.worker.ID] && n > free {
				chosen, free = i, n
			}
		}
	}

	if chosen < 0 {
		p.mu.Unlock()
		p.emitTransitions(transitions)
		return nil, ErrNoWorkerCapacity
	}

	p.entries[chosen].inUse++
	if !forMigration {
		p.admissions[chosen]++
	}
	p.next = (chosen + 1) % len(p.entries)
	if isHalfOpenProbe {
		p.health[chosen].probeInFlight = true
	}
	worker := p.entries[chosen].worker
	p.mu.Unlock()
	p.emitTransitions(transitions)

	return p.newLease(chosen, worker), nil
}

// newLease 构造统一释放语义的本地租约：归还槽位、必要时复位 HalfOpen 探针占位并广播变更。
func (p *FailoverPool) newLease(idx int, worker Worker) *WorkerLease {
	return &WorkerLease{
		worker: worker,
		release: func() {
			p.mu.Lock()
			p.entries[idx].inUse--
			if p.entries[idx].inUse == 0 && p.health[idx].state == HealthHalfOpen {
				p.health[idx].probeInFlight = false
			}
			p.notifyLocked()
			p.mu.Unlock()
		},
	}
}
