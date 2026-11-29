package gateway

import "sync/atomic"

// FailoverSnapshot is bounded instance accounting, never labeled by session ID.
// CaughtUp counts execution-fence catchup, not a first nonempty text result.
type FailoverSnapshot struct {
	Started, Attempts, CaughtUp, StaleEvents uint64
	ReplayBytes                              uint64
	ActiveMigrations                         int
}
type failoverCounters struct{ started, attempts, caughtUp, stale atomic.Uint64 }

func (r *failoverRuntime) snapshot() FailoverSnapshot {
	r.budget.mu.Lock()
	defer r.budget.mu.Unlock()
	return FailoverSnapshot{r.stats.started.Load(), r.stats.attempts.Load(), r.stats.caughtUp.Load(), r.stats.stale.Load(), r.budget.bytes, r.budget.active}
}
func (g *Gateway) FailoverSnapshot() FailoverSnapshot {
	if g.failover == nil {
		return FailoverSnapshot{}
	}
	return g.failover.snapshot()
}

func (r *failoverRuntime) event(name string) {
	if r.metrics != nil {
		r.metrics.migrationEvents.WithLabelValues(name).Inc()
	}
}
