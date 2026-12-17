package workerpool

import (
	"errors"
	"sync"
	"testing"
)

func TestFailoverPoolCapacityExclusionAndPermanentQuarantine(t *testing.T) {
	_, config := mustCapacityPool(t, 1, 2)
	p, err := NewFailoverPool(config)
	if err != nil {
		t.Fatal(err)
	}
	first, err := p.TryAcquire()
	if err != nil || first.Worker().ID != config[1].Worker.ID {
		t.Fatal("did not choose largest free capacity")
	}
	p.Quarantine(first.Worker().ID)
	first.Release()
	first.Release()
	lease, err := p.TryAcquireExcluding(map[string]bool{config[0].Worker.ID: true})
	if !errors.Is(err, ErrNoWorkerCapacity) || lease != nil {
		t.Fatal("quarantine/exclusion bypassed")
	}
	lease, err = p.TryAcquire()
	if err != nil || lease.Worker().ID != config[0].Worker.ID {
		t.Fatal(err)
	}
	lease.Release()
	p.Quarantine("unknown-worker")
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.quarantined["unknown-worker"] {
		t.Fatal("unknown worker should not pollute quarantine map")
	}
	for _, e := range p.entries {
		if e.inUse != 0 {
			t.Fatal("duplicate release corrupted occupancy")
		}
	}
}
func TestFailoverPoolConcurrentReservationsAndWakeup(t *testing.T) {
	_, config := mustCapacityPool(t, 2, 3)
	p, _ := NewFailoverPool(config)
	wake := p.Changed()
	var wg sync.WaitGroup
	var mu sync.Mutex
	var leases []*WorkerLease
	barrier := make(chan struct{})
	for range 64 {
		wg.Go(func() {
			<-barrier
			if l, e := p.TryAcquire(); e == nil {
				mu.Lock()
				leases = append(leases, l)
				mu.Unlock()
			}
		})
	}
	close(barrier)
	wg.Wait()
	if len(leases) != 5 {
		t.Fatal(len(leases))
	}
	leases[0].Release()
	select {
	case <-wake:
	default:
		t.Fatal("missing release notification")
	}
	for _, l := range leases {
		l.Release()
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, e := range p.entries {
		if e.inUse != 0 {
			t.Fatal(e.inUse)
		}
	}
}
