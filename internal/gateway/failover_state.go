package gateway

import (
	"sync/atomic"

	"github.com/secacy/tide-artisan/internal/workerpool"
)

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

// WorkerSnapshots 返回各 Worker 当前的延迟、名额、追赶与健康态快照。
func (g *Gateway) WorkerSnapshots() []workerpool.WorkerStatsSnapshot {
	if g == nil || g.failover == nil || g.failover.pool == nil {
		return nil
	}
	return g.failover.pool.WorkerSnapshots()
}

// WorkerStrategy 返回故障迁移池当前生效的选路策略。
func (g *Gateway) WorkerStrategy() workerpool.RoutingStrategy {
	if g == nil || g.failover == nil || g.failover.pool == nil {
		return ""
	}
	return g.failover.pool.Strategy()
}

// WorkerHealthHistory 返回记录的 Worker 健康态变更历史。
func (g *Gateway) WorkerHealthHistory() []workerpool.HealthTransition {
	if g == nil || g.failover == nil || g.failover.pool == nil {
		return nil
	}
	return g.failover.pool.HealthHistory()
}

func (r *failoverRuntime) event(name string) {
	if r.metrics != nil {
		r.metrics.migrationEvents.WithLabelValues(name).Inc()
	}
}
