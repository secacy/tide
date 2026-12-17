package gateway

import (
	"context"
	"errors"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/secacy/tide-artisan/internal/workerpool"
)

const (
	defaultSlowBacklogSoftBytes = 24_000 // 0.75s @ 16kHz mono S16LE
	defaultSlowBacklogHardBytes = 35_200 // 1.1s  @ 16kHz mono S16LE
	defaultMaxConcurrentSlow    = 1
	defaultSlowDrainDebounce    = 3 * time.Second
	defaultSlowDrainScan        = 250 * time.Millisecond
	defaultSlowSessionCooldown  = 30 * time.Second
	defaultMaxSlowAttempts      = 2
	defaultSlowMinGainRatio     = 0.6
	maxSlowMigrationEvents      = 512
)

var errSlowMigrationSwitch = errors.New("slow migration worker switch")

// SlowMigrationConfig 控制慢节点主动排空、积压软水位前置迁移与硬熔断协同。
type SlowMigrationConfig struct {
	Enabled           bool          // 是否启用慢迁移（开启时两级触发均生效）
	BacklogHardBytes  uint64        // 未确认音频硬熔断水位（字节，0 表示关闭；仅在新 FenceAck 到达时判定）
	BacklogSoftBytes  uint64        // 未确认音频软水位（字节，开启慢迁移时默认 24000B ≈ 0.75s）
	MaxConcurrentSlow int           // 全局慢迁移最大并发数，默认 1
	DrainDebounce     time.Duration // 节点进入 SlowDegraded 后多久开始排空，默认 3s
	DrainScanInterval time.Duration // 慢节点排空扫描周期，默认 250ms
	SessionCooldown   time.Duration // 单会话慢迁移冷却期，默认 30s
	MaxSlowAttempts   int           // 单会话生命周期最多允许的慢迁移次数，默认 2
	MinGainRatio      float64       // 目标收益门槛 target_ewma <= current_ewma * MinGainRatio，默认 0.6
}

func normalizeSlowMigration(c SlowMigrationConfig) (SlowMigrationConfig, error) {
	if !c.Enabled && c.BacklogHardBytes == 0 && c.BacklogSoftBytes == 0 {
		return c, nil
	}
	if c.Enabled {
		if c.BacklogHardBytes == 0 {
			c.BacklogHardBytes = defaultSlowBacklogHardBytes
		}
		if c.BacklogSoftBytes == 0 {
			c.BacklogSoftBytes = defaultSlowBacklogSoftBytes
		}
		if c.MaxConcurrentSlow == 0 {
			c.MaxConcurrentSlow = defaultMaxConcurrentSlow
		}
		if c.DrainDebounce == 0 {
			c.DrainDebounce = defaultSlowDrainDebounce
		}
		if c.DrainScanInterval == 0 {
			c.DrainScanInterval = defaultSlowDrainScan
		}
		if c.SessionCooldown == 0 {
			c.SessionCooldown = defaultSlowSessionCooldown
		}
		if c.MaxSlowAttempts == 0 {
			c.MaxSlowAttempts = defaultMaxSlowAttempts
		}
		if c.MinGainRatio == 0 {
			c.MinGainRatio = defaultSlowMinGainRatio
		}
	}
	if c.MaxConcurrentSlow < 0 || c.MaxSlowAttempts < 0 || c.DrainDebounce < 0 || c.DrainScanInterval < 0 || c.SessionCooldown < 0 {
		return c, errReplayProtocol
	}
	if c.Enabled {
		if c.BacklogSoftBytes >= c.BacklogHardBytes {
			return c, errReplayProtocol
		}
		if c.MinGainRatio <= 0 || c.MinGainRatio >= 1.0 {
			return c, errReplayProtocol
		}
	}
	return c, nil
}

// SlowMigrationEvent 记录慢迁移与积压熔断的关键时间线事件，供观测与离线校验使用。
type SlowMigrationEvent struct {
	At         time.Time
	Kind       string // migration_started / migration_caught_up / migration_failed / migration_ended / backlog_hard_fuse
	SessionID  uint64
	Reason     string // slow_drain / slow_prefuse / fault / audio_backlog_exceeded
	FromWorker string
	ToWorker   string
}

// slowMigrationPermit 托管单次慢迁移原子预占的目标名额、全局并发令牌与追赶计数。
type slowMigrationPermit struct {
	sessionID    uint64
	fromWorker   string
	toWorker     string
	reason       string
	lease        *workerpool.WorkerLease
	leaseTaken   bool
	releaseToken func(kind string)
	releaseCU    func()
	once         sync.Once
}

func (p *slowMigrationPermit) takeLease() *workerpool.WorkerLease {
	p.leaseTaken = true
	return p.lease
}

// releaseProgress 在追赶完成、迁移失败或会话结束时释放全局慢迁移令牌与目标追赶计数。
func (p *slowMigrationPermit) releaseProgress(kind string) {
	if p == nil {
		return
	}
	p.once.Do(func() {
		if p.releaseCU != nil {
			p.releaseCU()
		}
		if p.releaseToken != nil {
			p.releaseToken(kind)
		}
	})
}

// releaseAll 在移交失败或拒绝时释放全部预占资源（含未移交的目标 Lease）。
func (p *slowMigrationPermit) releaseAll(kind string) {
	if p == nil {
		return
	}
	if !p.leaseTaken && p.lease != nil {
		p.lease.Release()
	}
	p.releaseProgress(kind)
}

// trackedStreamState 保存单条活跃 failoverStream 供慢迁移控制器读取的轻量状态。
type trackedStreamState struct {
	id           uint64
	stream       *failoverStream
	workerID     string
	unackedBytes uint64
	eligible     bool // Active、未迁移、未收尾且具备基础资格
	slowAttempts int
	lastSlowAt   time.Time
}

// slowMigrationController 协调节点级慢排空与会话级软水位前置迁移。
type slowMigrationController struct {
	runtime *failoverRuntime
	cfg     SlowMigrationConfig

	mu         sync.Mutex
	nextID     uint64
	streams    map[uint64]*trackedStreamState
	activeSlow int
	events     []SlowMigrationEvent

	started  atomic.Bool
	stopCh   chan struct{}
	done     chan struct{}
	stopOnce sync.Once
}

func newSlowMigrationController(r *failoverRuntime, cfg SlowMigrationConfig) *slowMigrationController {
	return &slowMigrationController{
		runtime: r,
		cfg:     cfg,
		streams: map[uint64]*trackedStreamState{},
		stopCh:  make(chan struct{}),
		done:    make(chan struct{}),
	}
}

func (c *slowMigrationController) register(s *failoverStream) uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.nextID++
	id := c.nextID
	c.streams[id] = &trackedStreamState{id: id, stream: s}
	return id
}

func (c *slowMigrationController) unregister(id uint64) {
	c.mu.Lock()
	delete(c.streams, id)
	c.mu.Unlock()
}

func (c *slowMigrationController) updateStream(id uint64, workerID string, unacked uint64, eligible bool, slowAttempts int, lastSlowAt time.Time) {
	c.mu.Lock()
	if st, ok := c.streams[id]; ok {
		st.workerID = workerID
		st.unackedBytes = unacked
		st.eligible = eligible
		st.slowAttempts = slowAttempts
		st.lastSlowAt = lastSlowAt
	}
	c.mu.Unlock()
}

func (c *slowMigrationController) recordEventLocked(e SlowMigrationEvent) {
	if len(c.events) >= maxSlowMigrationEvents {
		copy(c.events, c.events[1:])
		c.events[len(c.events)-1] = e
		return
	}
	c.events = append(c.events, e)
}

func (c *slowMigrationController) recordEvent(e SlowMigrationEvent) {
	c.mu.Lock()
	c.recordEventLocked(e)
	c.mu.Unlock()
}

func (c *slowMigrationController) snapshotEvents() []SlowMigrationEvent {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]SlowMigrationEvent, len(c.events))
	copy(out, c.events)
	return out
}

func (c *slowMigrationController) activeCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.activeSlow
}

// tryAcquirePermit 通过五道防风暴闸门并原子预占慢迁移目标名额、并发令牌与追赶计数。
func (c *slowMigrationController) tryAcquirePermit(sessionID uint64, sourceWorkerID, reason string, slowAttempts int, lastSlowAt, now time.Time) *slowMigrationPermit {
	if !c.cfg.Enabled || sourceWorkerID == "" {
		return nil
	}
	// 闸门 1：单会话次数上限与冷却期。
	if slowAttempts >= c.cfg.MaxSlowAttempts {
		return nil
	}
	if !lastSlowAt.IsZero() && now.Sub(lastSlowAt) < c.cfg.SessionCooldown {
		return nil
	}
	// 硬故障迁移优先级高于慢迁移：已有硬故障在途时不发起慢迁移争抢目标。
	c.runtime.budget.mu.Lock()
	faultActive := c.runtime.budget.active
	c.runtime.budget.mu.Unlock()
	if faultActive > 0 {
		return nil
	}

	// 闸门 2：全局慢迁移并发上限（默认 1）。
	c.mu.Lock()
	if c.activeSlow >= c.cfg.MaxConcurrentSlow {
		c.mu.Unlock()
		return nil
	}
	c.activeSlow++
	if c.runtime.metrics != nil {
		c.runtime.metrics.slowMigrations.Inc()
	}
	c.mu.Unlock()

	releaseSlot := func(eventKind string, toWorker string) {
		c.mu.Lock()
		if c.activeSlow > 0 {
			c.activeSlow--
		}
		if eventKind != "" {
			c.recordEventLocked(SlowMigrationEvent{
				At:         time.Now(),
				Kind:       eventKind,
				SessionID:  sessionID,
				Reason:     reason,
				FromWorker: sourceWorkerID,
				ToWorker:   toWorker,
			})
		}
		c.mu.Unlock()
		if c.runtime.metrics != nil {
			c.runtime.metrics.slowMigrations.Dec()
		}
	}

	// 闸门 3+5：健康、空槽、无追赶、收益门槛 + 原子预占目标 Lease。
	lease, err := c.runtime.pool.TryAcquireSlowTarget(sourceWorkerID, c.cfg.MinGainRatio)
	if err != nil {
		releaseSlot("", "")
		c.runtime.event("slow_rejected")
		return nil
	}
	toWorker := lease.Worker().ID
	releaseCU := c.runtime.pool.BeginCatchingUp(toWorker)

	c.recordEvent(SlowMigrationEvent{
		At:         now,
		Kind:       "migration_started",
		SessionID:  sessionID,
		Reason:     reason,
		FromWorker: sourceWorkerID,
		ToWorker:   toWorker,
	})
	c.runtime.event(reason + "_started")

	return &slowMigrationPermit{
		sessionID:  sessionID,
		fromWorker: sourceWorkerID,
		toWorker:   toWorker,
		reason:     reason,
		lease:      lease,
		releaseCU:  releaseCU,
		releaseToken: func(kind string) {
			releaseSlot(kind, toWorker)
		},
	}
}

// startDrainLoop 启动后台慢节点有序排空扫描（仅在 SlowMigration.Enabled 时运行）。
func (c *slowMigrationController) startDrainLoop(ctx context.Context) {
	if !c.cfg.Enabled || !c.started.CompareAndSwap(false, true) {
		return
	}
	go func() {
		defer close(c.done)
		ticker := time.NewTicker(c.cfg.DrainScanInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-c.stopCh:
				return
			case now := <-ticker.C:
				c.drainOnce(ctx, now)
			}
		}
	}()
}

// stopAndWait 通知后台排空协程退出并等待其完成；未启动时立即返回 nil，可重复调用。
func (c *slowMigrationController) stopAndWait(ctx context.Context) error {
	if !c.started.Load() {
		return nil
	}
	c.stopOnce.Do(func() { close(c.stopCh) })
	select {
	case <-c.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// drainOnce 扫描稳定变慢的节点，按未确认积压从高到低挑选 1 场活跃会话发起慢迁移。
func (c *slowMigrationController) drainOnce(ctx context.Context, now time.Time) {
	slowWorkers := c.runtime.pool.SlowDegradedWorkers(now, c.cfg.DrainDebounce)
	if len(slowWorkers) == 0 {
		return
	}
	slowSet := make(map[string]bool, len(slowWorkers))
	for _, id := range slowWorkers {
		slowSet[id] = true
	}

	type candidate struct {
		id           uint64
		stream       *failoverStream
		workerID     string
		unackedBytes uint64
		slowAttempts int
		lastSlowAt   time.Time
	}
	c.mu.Lock()
	if c.activeSlow >= c.cfg.MaxConcurrentSlow {
		c.mu.Unlock()
		return
	}
	var cands []candidate
	for _, st := range c.streams {
		if !st.eligible || !slowSet[st.workerID] {
			continue
		}
		if st.slowAttempts >= c.cfg.MaxSlowAttempts {
			continue
		}
		if !st.lastSlowAt.IsZero() && now.Sub(st.lastSlowAt) < c.cfg.SessionCooldown {
			continue
		}
		cands = append(cands, candidate{
			id:           st.id,
			stream:       st.stream,
			workerID:     st.workerID,
			unackedBytes: st.unackedBytes,
			slowAttempts: st.slowAttempts,
			lastSlowAt:   st.lastSlowAt,
		})
	}
	c.mu.Unlock()

	if len(cands) == 0 {
		return
	}
	// 按未确认积压从高到低排序，优先迁移最危险的存量会话。
	sort.Slice(cands, func(i, j int) bool {
		if cands[i].unackedBytes != cands[j].unackedBytes {
			return cands[i].unackedBytes > cands[j].unackedBytes
		}
		return cands[i].id < cands[j].id
	})

	for _, cand := range cands {
		permit := c.tryAcquirePermit(cand.id, cand.workerID, "slow_drain", cand.slowAttempts, cand.lastSlowAt, now)
		if permit == nil {
			continue
		}
		if !cand.stream.offerSlowMigration(ctx, permit) {
			permit.releaseAll("migration_failed")
			continue
		}
		return
	}
}
