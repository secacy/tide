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

// scoreLocked 计算单个 Worker 的调度代价分：ewma_ms * (active_leases + 1 + λ * catching_up)。
func (p *FailoverPool) scoreLocked(idx int, priorMs float64) float64 {
	ewmaMs := p.ewma[idx].ValueOrPriorMs(priorMs)
	e := &p.entries[idx]
	load := float64(e.inUse) + 1.0 + p.cfg.CatchUpPenalty*float64(p.catchingUp[idx])
	return ewmaMs * load
}

// pickByScoreLocked 按当前策略（P2C 或 FullScan）从非空候选集合选出代价最低的 Worker 索引。
func (p *FailoverPool) pickByScoreLocked(candidates []int, priorMs float64) int {
	if len(candidates) == 1 {
		return candidates[0]
	}
	if p.cfg.Strategy == StrategyP2CEWMA {
		a := p.rng.IntN(len(candidates))
		c := p.rng.IntN(len(candidates) - 1)
		if c >= a {
			c++
		}
		ia, ic := candidates[a], candidates[c]
		if p.scoreLocked(ia, priorMs) <= p.scoreLocked(ic, priorMs) {
			return ia
		}
		return ic
	}
	// FullScan：遍历全部候选取最小代价分，同分按 p.next 顺序轮转。
	best := candidates[0]
	bestScore := p.scoreLocked(best, priorMs)
	for _, idx := range candidates[1:] {
		if s := p.scoreLocked(idx, priorMs); s < bestScore {
			best = idx
			bestScore = s
		}
	}
	return best
}

func (p *FailoverPool) selectSWRRLocked(excluded map[string]bool) int {
	chosen := -1
	var eligibleTotal int64
	for i := range p.entries {
		e := &p.entries[i]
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
	// 新会话准入时，若有空闲且无在途探针的 HalfOpen 节点，确定性放行 1 路探针流避免饿死。
	if !forMigration {
		probeIdx := -1
		for i := range p.entries {
			e := &p.entries[i]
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

	healthy := make([]int, 0, len(p.entries))
	slow := make([]int, 0, len(p.entries))
	for step := range len(p.entries) {
		i := (p.next + step) % len(p.entries)
		e := &p.entries[i]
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

	prior, _ := p.healthyMedianLocked()
	return p.pickByScoreLocked(candidates, prior), false
}

func newSeededRand(seed uint64) *rand.Rand {
	return rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))
}

// TryAcquireSlowTarget 为慢迁移原子预占一个健康、空闲、无追赶且满足收益门槛的目标 Worker。
func (p *FailoverPool) TryAcquireSlowTarget(sourceWorkerID string, minGainRatio float64) (*WorkerLease, error) {
	if minGainRatio <= 0 || minGainRatio >= 1.0 {
		minGainRatio = 0.6
	}
	p.mu.Lock()
	transitions := p.advanceCooldownsLocked(p.now())

	srcIdx, ok := p.indexByID[sourceWorkerID]
	if !ok {
		p.mu.Unlock()
		p.emitTransitions(transitions)
		return nil, ErrNoSlowTarget
	}
	var srcEWMA float64
	if p.health[srcIdx].state == HealthHalfOpen && p.health[srcIdx].probeSamples > 0 {
		srcEWMA = p.health[srcIdx].probeEWMA.ValueMs()
	} else if p.ewma[srcIdx].Samples() > 0 {
		srcEWMA = p.ewma[srcIdx].ValueMs()
	} else {
		p.mu.Unlock()
		p.emitTransitions(transitions)
		return nil, ErrNoSlowTarget
	}
	// 源节点必须实际跨过绝对慢阈值，防止健康区间内的轻微波动误触发软水位前置慢迁移。
	if srcEWMA < p.cfg.AbsThresholdMs {
		p.mu.Unlock()
		p.emitTransitions(transitions)
		return nil, ErrNoSlowTarget
	}

	maxTargetEWMA := srcEWMA * minGainRatio
	prior, _ := p.healthyMedianLocked()
	candidates := make([]int, 0, len(p.entries))
	for step := range len(p.entries) {
		i := (p.next + step) % len(p.entries)
		if i == srcIdx {
			continue
		}
		e := &p.entries[i]
		if p.quarantined[e.worker.ID] || p.health[i].state != HealthHealthy || e.inUse >= e.limit || p.catchingUp[i] > 0 {
			continue
		}
		if p.ewma[i].ValueOrPriorMs(prior) > maxTargetEWMA {
			continue
		}
		candidates = append(candidates, i)
	}
	if len(candidates) == 0 {
		p.mu.Unlock()
		p.emitTransitions(transitions)
		return nil, ErrNoSlowTarget
	}

	chosen := p.pickByScoreLocked(candidates, prior)
	p.entries[chosen].inUse++
	p.next = (chosen + 1) % len(p.entries)
	worker := p.entries[chosen].worker
	p.mu.Unlock()
	p.emitTransitions(transitions)

	return p.newLease(chosen, worker), nil
}
