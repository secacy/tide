package gateway

import (
	"context"
	"errors"
	"github.com/secacy/tide-artisan/internal/workerpool"
	"strings"
	"sync"
	"time"
)

var (
	ErrReplayBudget     = errors.New("worker replay budget exceeded")
	ErrReplayMismatch   = errors.New("worker replay result mismatch")
	ErrMigrationExpired = errors.New("worker migration budget expired")
	errFenceTimeout     = errors.New("worker execution fence timeout")
	errReplayProtocol   = errors.New("invalid worker replay protocol")
)

// FailoverConfig explicitly opts v2 into replay. Profile identifies immutable
// model/SDK/decoding configuration, not an arbitrary model display name.
type FailoverConfig struct {
	Profile                                                     string
	SegmentBytes                                                uint64
	MaxAudioBytes                                               uint64 // logical whole-session cap, must match Ready.
	MaxReplayBytes                                              uint64 // PCM including pinned/in-flight history per session.
	MaxReplayChunks                                             int
	MaxRevisions                                                int // fingerprint entries, retained independently of client ACK.
	GlobalReplayBytes                                           uint64
	MaxConcurrentMigrations                                     int
	MaxAttempts                                                 int // replacement attempts for the whole logical session.
	ReadyTimeout, FenceInterval, FenceTimeout, MigrationTimeout time.Duration
	SlowMigration                                               SlowMigrationConfig // 可选慢节点迁移与积压软/硬水位配置
}

func normalizeFailover(c FailoverConfig) (FailoverConfig, error) {
	if strings.TrimSpace(c.Profile) == "" || len(c.Profile) > 256 || c.SegmentBytes == 0 || c.SegmentBytes%2 != 0 || c.MaxAudioBytes > (1<<62) || c.SegmentBytes > (1<<30) || c.MaxAudioBytes < c.SegmentBytes || c.MaxAudioBytes%2 != 0 {
		return c, errReplayProtocol
	}
	if c.MaxReplayBytes == 0 {
		c.MaxReplayBytes = 2 << 20
	}
	if c.MaxReplayChunks == 0 {
		c.MaxReplayChunks = 2048
	}
	if c.MaxRevisions == 0 {
		c.MaxRevisions = 2048
	}
	if c.GlobalReplayBytes == 0 {
		c.GlobalReplayBytes = 64 << 20
	}
	if c.MaxConcurrentMigrations == 0 {
		c.MaxConcurrentMigrations = 8
	}
	if c.MaxAttempts == 0 {
		c.MaxAttempts = 2
	}
	if c.ReadyTimeout == 0 {
		c.ReadyTimeout = 3 * time.Second
	}
	if c.FenceInterval == 0 {
		c.FenceInterval = 500 * time.Millisecond
	}
	if c.FenceTimeout == 0 {
		c.FenceTimeout = 3 * time.Second
	}
	if c.MigrationTimeout == 0 {
		c.MigrationTimeout = 10 * time.Second
	}
	if c.MaxReplayBytes < c.SegmentBytes || c.GlobalReplayBytes < c.MaxReplayBytes || c.MaxReplayChunks < 1 || c.MaxRevisions < 1 || c.MaxAttempts < 1 || c.MaxAttempts > 8 || c.MaxConcurrentMigrations < 1 || c.ReadyTimeout < 0 || c.FenceInterval < 0 || c.FenceTimeout < 0 || c.MigrationTimeout < 0 {
		return c, errReplayProtocol
	}
	var err error
	c.SlowMigration, err = normalizeSlowMigration(c.SlowMigration)
	if err != nil {
		return c, err
	}
	return c, nil
}

type replayBudget struct {
	metrics *Metrics
	mu      sync.Mutex
	bytes   uint64
	active  int
	cfg     FailoverConfig
	changed chan struct{}
}

func (b *replayBudget) reserve(n uint64) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if n > b.cfg.GlobalReplayBytes-b.bytes {
		return false
	}
	b.bytes += n
	if b.metrics != nil {
		b.metrics.replayBytes.Add(float64(n))
	}
	return true
}
func (b *replayBudget) release(n uint64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.bytes -= n
	if b.metrics != nil {
		b.metrics.replayBytes.Sub(float64(n))
	}
}
func (b *replayBudget) tryMigration() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.active >= b.cfg.MaxConcurrentMigrations {
		return false
	}
	b.active++
	if b.metrics != nil {
		b.metrics.migrations.Inc()
	}
	return true
}
func (b *replayBudget) releaseMigration() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.active--
	if b.metrics != nil {
		b.metrics.migrations.Dec()
	}
	close(b.changed)
	b.changed = make(chan struct{})
}
func (b *replayBudget) wake() <-chan struct{} { b.mu.Lock(); defer b.mu.Unlock(); return b.changed }

// NewWithFailover retains all old constructors/defaults. Only this constructor
// enables replacing v2 Worker RPCs. v1 continues its previous failure semantics.
func NewWithFailover(ctx context.Context, pool *workerpool.FailoverPool, cfg Config, fc FailoverConfig) (*Gateway, error) {
	if pool == nil || cfg.V2 == nil || cfg.MaxPendingAudioBytes != 0 {
		return nil, errReplayProtocol
	}
	fc, err := normalizeFailover(fc)
	if err != nil {
		return nil, err
	}
	g, err := NewWithAllocator(ctx, pool, cfg)
	if err != nil {
		return nil, err
	}
	rt := &failoverRuntime{metrics: g.cfg.Metrics, latency: g.latency, cfg: fc, pool: pool, budget: &replayBudget{cfg: fc, metrics: g.cfg.Metrics, changed: make(chan struct{})}}
	if fc.SlowMigration.Enabled || fc.SlowMigration.BacklogHardBytes > 0 {
		rt.slow = newSlowMigrationController(rt, fc.SlowMigration)
		if fc.SlowMigration.Enabled {
			rt.slow.startDrainLoop(ctx)
		}
	}
	g.failover = rt
	return g, nil
}

type failoverRuntime struct {
	metrics *Metrics
	latency *internalLatencyTracker
	stats   failoverCounters
	cfg     FailoverConfig
	pool    *workerpool.FailoverPool
	budget  *replayBudget
	slow    *slowMigrationController
}
