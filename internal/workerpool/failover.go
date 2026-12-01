package workerpool

import (
	"sync"
	"time"
)

// FailoverPool is a fixed-instance pool. Quarantine is permanent for its
// lifetime; replacing a process requires a fresh unique ID/pool, never resetting
// a counter still owned by an old Lease. Local availability is not remote ACK.
type FailoverPool struct {
	base        *CapacityRoundRobin
	indexByID   map[string]int
	quarantined map[string]bool
	ewma        []PeakEWMA
	catchingUp  []int
	changed     chan struct{}
}

func NewFailoverPool(workers []WorkerCapacity) (*FailoverPool, error) {
	return NewFailoverPoolWithEWMA(workers, EWMAConfig{})
}

func NewFailoverPoolWithEWMA(workers []WorkerCapacity, ewmaCfg EWMAConfig) (*FailoverPool, error) {
	p, err := NewCapacityRoundRobin(workers)
	if err != nil {
		return nil, err
	}
	indexByID := make(map[string]int, len(p.entries))
	ewmas := make([]PeakEWMA, len(p.entries))
	for i, e := range p.entries {
		indexByID[e.worker.ID] = i
		ewmas[i] = NewPeakEWMA(ewmaCfg)
	}
	return &FailoverPool{
		base:        p,
		indexByID:   indexByID,
		quarantined: map[string]bool{},
		ewma:        ewmas,
		catchingUp:  make([]int, len(p.entries)),
		changed:     make(chan struct{}),
	}, nil
}

// ObserveDecodeTiming 上报单个 Worker 的 Decode 耗时。
func (p *FailoverPool) ObserveDecodeTiming(workerID string, now time.Time, count uint32, sumTotalUs, maxTotalUs uint64) {
	if count == 0 {
		return
	}
	p.base.mu.Lock()
	defer p.base.mu.Unlock()
	idx, ok := p.indexByID[workerID]
	if !ok {
		return
	}
	p.ewma[idx].ObserveDecode(now, count, sumTotalUs, maxTotalUs)
}

// ObserveFenceWait 上报无 Decode 时的 Fence 排队耗时。
func (p *FailoverPool) ObserveFenceWait(workerID string, now time.Time, fenceQueueWaitUs uint64) {
	p.base.mu.Lock()
	defer p.base.mu.Unlock()
	idx, ok := p.indexByID[workerID]
	if !ok {
		return
	}
	p.ewma[idx].ObserveFencePeak(now, fenceQueueWaitUs)
}

// BeginCatchingUp 标记目标 Worker 增加一路迁移追赶，返回结束追赶的释放函数。
func (p *FailoverPool) BeginCatchingUp(workerID string) func() {
	p.base.mu.Lock()
	idx, ok := p.indexByID[workerID]
	if !ok {
		p.base.mu.Unlock()
		return func() {}
	}
	p.catchingUp[idx]++
	p.base.mu.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			p.base.mu.Lock()
			if p.catchingUp[idx] > 0 {
				p.catchingUp[idx]--
			}
			p.notifyLocked()
			p.base.mu.Unlock()
		})
	}
}

// HealthyMedianEWMAMs 计算健康 Worker 的 EWMA 中位数。
func (p *FailoverPool) HealthyMedianEWMAMs() (float64, bool) {
	p.base.mu.Lock()
	defer p.base.mu.Unlock()
	return p.healthyMedianLocked()
}

func (p *FailoverPool) healthyMedianLocked() (float64, bool) {
	vals := make([]float64, 0, len(p.base.entries))
	for i, e := range p.base.entries {
		if p.quarantined[e.worker.ID] || p.ewma[i].Samples() == 0 {
			continue
		}
		vals = append(vals, p.ewma[i].ValueMs())
	}
	return medianFloat64(vals)
}

// WorkerSnapshots 返回全部 Worker 的当前观测快照。
func (p *FailoverPool) WorkerSnapshots() []WorkerStatsSnapshot {
	p.base.mu.Lock()
	defer p.base.mu.Unlock()
	prior, _ := p.healthyMedianLocked()
	out := make([]WorkerStatsSnapshot, len(p.base.entries))
	for i, e := range p.base.entries {
		health := HealthHealthy
		if p.quarantined[e.worker.ID] {
			health = HealthUnhealthy
		}
		out[i] = WorkerStatsSnapshot{
			WorkerID:      e.worker.ID,
			Health:        health,
			EWMAMs:        p.ewma[i].ValueOrPriorMs(prior),
			DecodeSamples: p.ewma[i].Samples(),
			ActiveLeases:  e.inUse,
			Limit:         e.limit,
			CatchingUp:    p.catchingUp[i],
		}
	}
	return out
}
func (p *FailoverPool) notifyLocked() { close(p.changed); p.changed = make(chan struct{}) }

// Changed must be captured BEFORE trying acquisition to avoid a lost wakeup.
func (p *FailoverPool) Changed() <-chan struct{} {
	p.base.mu.Lock()
	defer p.base.mu.Unlock()
	return p.changed
}
func (p *FailoverPool) Quarantine(id string) {
	p.base.mu.Lock()
	defer p.base.mu.Unlock()
	if !p.quarantined[id] {
		p.quarantined[id] = true
		p.notifyLocked()
	}
}
func (p *FailoverPool) TryAcquire() (*WorkerLease, error) { return p.TryAcquireExcluding(nil) }

// TryAcquireExcluding selects greatest remaining local capacity; ties rotate.
// Selection and reservation share one lock, with no external callbacks or I/O.
func (p *FailoverPool) TryAcquireExcluding(excluded map[string]bool) (*WorkerLease, error) {
	b := p.base
	b.mu.Lock()
	defer b.mu.Unlock()
	chosen, free := -1, 0
	for step := range len(b.entries) {
		i := (b.next + step) % len(b.entries)
		e := &b.entries[i]
		n := e.limit - e.inUse
		if !p.quarantined[e.worker.ID] && !excluded[e.worker.ID] && n > free {
			chosen, free = i, n
		}
	}
	if chosen < 0 {
		return nil, ErrNoWorkerCapacity
	}
	b.entries[chosen].inUse++
	b.next = (chosen + 1) % len(b.entries)
	return &WorkerLease{worker: b.entries[chosen].worker, release: func() { b.mu.Lock(); defer b.mu.Unlock(); b.entries[chosen].inUse--; p.notifyLocked() }}, nil
}
