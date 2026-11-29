package workerpool

// FailoverPool is a fixed-instance pool. Quarantine is permanent for its
// lifetime; replacing a process requires a fresh unique ID/pool, never resetting
// a counter still owned by an old Lease. Local availability is not remote ACK.
type FailoverPool struct {
	base        *CapacityRoundRobin
	quarantined map[string]bool
	changed     chan struct{}
}

func NewFailoverPool(workers []WorkerCapacity) (*FailoverPool, error) {
	p, err := NewCapacityRoundRobin(workers)
	if err != nil {
		return nil, err
	}
	return &FailoverPool{base: p, quarantined: map[string]bool{}, changed: make(chan struct{})}, nil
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
