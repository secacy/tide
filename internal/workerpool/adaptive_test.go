package workerpool

import (
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"
)

func makeAdaptiveWorkers(n, limit int) []WorkerCapacity {
	out := make([]WorkerCapacity, n)
	for i := range n {
		out[i] = WorkerCapacity{
			Worker: Worker{ID: fmt.Sprintf("w%d", i), Client: &selectionOnlyClient{name: fmt.Sprintf("w%d", i)}},
			Limit:  limit,
		}
	}
	return out
}

func TestAdaptivePoolSWRRRespectsCapacityAndIgnoresSlow(t *testing.T) {
	_, cfg := mustCapacityPool(t, 2, 2, 2)
	p, err := NewAdaptivePool(cfg, AdaptiveConfig{
		Strategy: StrategySWRR,
		Weights:  []int64{2, 1, 1},
	})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Unix(1000, 0)
	// SWRR 不感知慢态：即使 w0 持续 300ms 仍照常按权重选中。
	for i := range 20 {
		p.ObserveDecodeTiming(cfg[0].Worker.ID, now.Add(time.Duration(i)*250*time.Millisecond), 1, 300_000, 300_000)
		p.ObserveDecodeTiming(cfg[1].Worker.ID, now.Add(time.Duration(i)*250*time.Millisecond), 1, 30_000, 30_000)
		p.ObserveDecodeTiming(cfg[2].Worker.ID, now.Add(time.Duration(i)*250*time.Millisecond), 1, 30_000, 30_000)
	}
	for _, s := range p.WorkerSnapshots() {
		if s.Health != HealthHealthy {
			t.Fatalf("SWRR should not mark slow_degraded: %+v", s)
		}
	}

	counts := map[string]int{}
	for range 8 {
		lease, err := p.TryAcquire()
		if err != nil {
			t.Fatal(err)
		}
		counts[lease.Worker().ID]++
		lease.Release()
	}
	if counts[cfg[0].Worker.ID] != 4 || counts[cfg[1].Worker.ID] != 2 || counts[cfg[2].Worker.ID] != 2 {
		t.Fatalf("unexpected SWRR distribution: %+v", counts)
	}

	// 占满 w0 后跳过 w0，只分给未满节点。
	l1, _ := p.TryAcquire()
	l2, _ := p.TryAcquire()
	defer l1.Release()
	defer l2.Release()
	// 继续占满 w0 直到它有 2 路。
	var held []*WorkerLease
	for {
		snaps := p.WorkerSnapshots()
		if snaps[0].ActiveLeases == 2 {
			break
		}
		l, err := p.TryAcquire()
		if err != nil {
			t.Fatal(err)
		}
		if l.Worker().ID == cfg[0].Worker.ID {
			held = append(held, l)
		} else {
			l.Release()
		}
	}
	defer func() {
		for _, l := range held {
			l.Release()
		}
	}()
	next, err := p.TryAcquire()
	if err != nil {
		t.Fatal(err)
	}
	defer next.Release()
	if next.Worker().ID == cfg[0].Worker.ID {
		t.Fatalf("SWRR picked full worker %s", next.Worker().ID)
	}
}

func TestAdaptiveDualThresholdPreventsClusterWideAndIdleFalseSlow(t *testing.T) {
	cfg := makeAdaptiveWorkers(6, 2)
	now := time.Unix(2000, 0)
	p, err := NewAdaptivePool(cfg, AdaptiveConfig{
		Strategy:        StrategyP2CEWMA,
		SustainedWindow: 2 * time.Second,
		MinSamples:      3,
		Now:             func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}

	// 场景 1：全集群很闲（15ms vs 40ms），40ms 超过 2x 但低于绝对阈值 120ms -> 0 误标。
	for range 15 {
		now = now.Add(250 * time.Millisecond)
		for i, wc := range cfg {
			us := uint64(15_000)
			if i == 0 {
				us = 40_000
			}
			p.ObserveDecodeTiming(wc.Worker.ID, now, 1, us, us)
		}
	}
	for _, s := range p.WorkerSnapshots() {
		if s.Health != HealthHealthy {
			t.Fatalf("idle worker falsely degraded: %+v", s)
		}
	}

	// 场景 2：全员 6 台同时变慢到 200ms，中位数也是 200ms -> 不满足相对 2x -> 0 误标。
	for range 25 {
		now = now.Add(250 * time.Millisecond)
		for _, wc := range cfg {
			p.ObserveDecodeTiming(wc.Worker.ID, now, 1, 200_000, 200_000)
		}
	}
	for _, s := range p.WorkerSnapshots() {
		if s.Health != HealthHealthy {
			t.Fatalf("global slowdown falsely degraded worker: %+v", s)
		}
	}
}

func TestAdaptiveHalfOpenDeterministicProbeTrueAndFakeRecovery(t *testing.T) {
	_, cfg := mustCapacityPool(t, 2, 2, 2)
	now := time.Unix(3000, 0)
	var mu sync.Mutex
	var transitions []HealthTransition

	p, err := NewAdaptivePool(cfg, AdaptiveConfig{
		Strategy:        StrategyP2CEWMA,
		AbsThresholdMs:  120,
		RelativeRatio:   2.0,
		MinSamples:      3,
		SustainedWindow: 2 * time.Second,
		InitialCooldown: 10 * time.Second,
		MaxCooldown:     60 * time.Second,
		ProbeWindow:     5 * time.Second,
		ProbeMinSamples: 10,
		Seed:            42,
		Now:             func() time.Time { return now },
		OnHealthChange: func(tr HealthTransition) {
			mu.Lock()
			transitions = append(transitions, tr)
			mu.Unlock()
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	w0, w1, w2 := cfg[0].Worker.ID, cfg[1].Worker.ID, cfg[2].Worker.ID

	// 让 w0 持续 220ms 变慢，w1/w2 保持 30ms -> w0 转入 SlowDegraded。
	for range 25 {
		now = now.Add(250 * time.Millisecond)
		p.ObserveDecodeTiming(w0, now, 1, 220_000, 220_000)
		p.ObserveDecodeTiming(w1, now, 1, 30_000, 30_000)
		p.ObserveDecodeTiming(w2, now, 1, 30_000, 30_000)
	}
	snaps := p.WorkerSnapshots()
	if snaps[0].Health != HealthSlowDegraded {
		t.Fatalf("w0 expected SlowDegraded, got %+v", snaps[0])
	}

	// SlowDegraded 期间，新流和迁移目标均避开 w0。
	for range 10 {
		l, err := p.TryAcquire()
		if err != nil || l.Worker().ID == w0 {
			t.Fatalf("new session routed to SlowDegraded w0: l=%v err=%v", l, err)
		}
		l.Release()
	}

	// 推进 10s 冷却到期 -> w0 进入 HalfOpen。
	now = now.Add(10 * time.Second)
	p.EvaluateHealth(now)
	if p.WorkerSnapshots()[0].Health != HealthHalfOpen {
		t.Fatalf("w0 did not enter HalfOpen after 10s cooldown: %+v", p.WorkerSnapshots()[0])
	}

	// 迁移目标绝不选 HalfOpen 节点。
	if mig, err := p.TryAcquireExcluding(map[string]bool{w1: true, w2: true}); !errors.Is(err, ErrNoWorkerCapacity) || mig != nil {
		t.Fatalf("migration must not select HalfOpen worker: mig=%v err=%v", mig, err)
	}

	// 新会话确定性放行 1 路探针流给 HalfOpen 的 w0，即使 w1/w2 空闲且延迟低。
	probe1, err := p.TryAcquire()
	if err != nil || probe1.Worker().ID != w0 {
		t.Fatalf("expected deterministic HalfOpen probe to w0, got %v err=%v", probe1, err)
	}
	// 第二路新会话不得进入 HalfOpen（并发硬锁 1）。
	other, err := p.TryAcquire()
	if err != nil || other.Worker().ID == w0 {
		t.Fatalf("HalfOpen concurrency cap=1 violated: got %v err=%v", other, err)
	}
	other.Release()

	// 假恢复：探针流遇到 220ms 慢解码 -> 立即退回 SlowDegraded 且冷却指数退避到 20s。
	now = now.Add(250 * time.Millisecond)
	p.ObserveDecodeTiming(w0, now, 1, 220_000, 220_000)
	now = now.Add(250 * time.Millisecond)
	p.ObserveDecodeTiming(w0, now, 1, 220_000, 220_000)
	probe1.Release()
	if p.WorkerSnapshots()[0].Health != HealthSlowDegraded {
		t.Fatalf("fake recovery did not demote w0 to SlowDegraded: %+v", p.WorkerSnapshots()[0])
	}

	// 10s 后不应提前进入 HalfOpen（已指数退避至 20s）。
	now = now.Add(15 * time.Second)
	p.EvaluateHealth(now)
	if p.WorkerSnapshots()[0].Health != HealthSlowDegraded {
		t.Fatalf("exponential backoff violated: entered %v at 15s", p.WorkerSnapshots()[0].Health)
	}

	// 再过 5s（满 20s）进入 HalfOpen -> 真恢复：连续 5s + >=10 个 30ms Decode 样本 -> 晋升 Healthy。
	now = now.Add(5 * time.Second)
	probe2, err := p.TryAcquire()
	if err != nil || probe2.Worker().ID != w0 {
		t.Fatalf("expected second HalfOpen probe to w0, got %v err=%v", probe2, err)
	}
	for range 22 { // 22 * 250ms = 5.5s, 22 samples
		now = now.Add(250 * time.Millisecond)
		p.ObserveDecodeTiming(w0, now, 1, 30_000, 30_000)
		p.ObserveDecodeTiming(w1, now, 1, 30_000, 30_000)
	}
	probe2.Release()

	finalSnap := p.WorkerSnapshots()[0]
	if finalSnap.Health != HealthHealthy || finalSnap.EWMAMs > 40.0 {
		t.Fatalf("true recovery failed: %+v", finalSnap)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(transitions) < 5 {
		t.Fatalf("expected >=5 health transitions (degrade->halfopen->fail->halfopen->healthy), got %+v", transitions)
	}
}

func TestAdaptiveCatchUpPenaltyAndFullScanDeterminism(t *testing.T) {
	_, cfg := mustCapacityPool(t, 2, 2, 2)
	now := time.Unix(4000, 0)
	p, err := NewAdaptivePool(cfg, AdaptiveConfig{
		Strategy:       StrategyFullScanEWMA,
		CatchUpPenalty: 1.5,
		Now:            func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, wc := range cfg {
		p.ObserveDecodeTiming(wc.Worker.ID, now, 1, 30_000, 30_000)
	}
	// w0 正在追赶（score = 30*(0+1+1.5)=75），w1/w2 均空闲（score = 30），按轮转先选 w1 再选 w2。
	doneCU := p.BeginCatchingUp(cfg[0].Worker.ID)
	defer doneCU()

	l1, err := p.TryAcquire()
	if err != nil || l1.Worker().ID != cfg[1].Worker.ID {
		t.Fatalf("FullScan should pick idle w1 first, got %v err=%v", l1, err)
	}
	defer l1.Release()

	l2, err := p.TryAcquire()
	if err != nil || l2.Worker().ID != cfg[2].Worker.ID {
		t.Fatalf("FullScan should pick idle w2 next, got %v err=%v", l2, err)
	}
	defer l2.Release()

	// 现在 w1/w2 各有 1 路（score=60），w0 虽 0 路但在追赶（score=75），应优先选 w1/w2 而非正在追赶的 w0。
	l3, err := p.TryAcquire()
	if err != nil || l3.Worker().ID == cfg[0].Worker.ID {
		t.Fatalf("FullScan failed to penalize catching_up worker w0: got %v err=%v", l3, err)
	}
	l3.Release()
}

func TestTryAcquireSlowTargetRejectsSourceBelowAbsThreshold(t *testing.T) {
	_, cfg := mustCapacityPool(t, 2, 2, 2)
	now := time.Unix(5000, 0)
	p, err := NewAdaptivePool(cfg, AdaptiveConfig{
		Strategy:       StrategyP2CEWMA,
		AbsThresholdMs: 120,
		Seed:           7,
		Now:            func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	w0, w1, w2 := cfg[0].Worker.ID, cfg[1].Worker.ID, cfg[2].Worker.ID
	p.ObserveDecodeTiming(w0, now, 5, 475_000, 95_000) // 95ms < 120ms，虽满足 15 <= 95*0.6 但未达慢门槛
	p.ObserveDecodeTiming(w1, now, 5, 75_000, 15_000)
	p.ObserveDecodeTiming(w2, now, 5, 75_000, 15_000)

	if lease, err := p.TryAcquireSlowTarget(w0, 0.6); !errors.Is(err, ErrNoSlowTarget) {
		if lease != nil {
			lease.Release()
		}
		t.Fatalf("expected ErrNoSlowTarget when source EWMA < AbsThresholdMs, got lease=%v err=%v", lease, err)
	}

	// 源节点真正进入慢区间（>= 120ms）后应允许迁往健康目标。
	now = now.Add(5 * time.Second)
	p.ObserveDecodeTiming(w0, now, 5, 900_000, 180_000)
	lease, err := p.TryAcquireSlowTarget(w0, 0.6)
	if err != nil {
		t.Fatalf("expected slow target once source EWMA >= AbsThresholdMs, got err=%v", err)
	}
	if lease.Worker().ID == w0 {
		t.Fatalf("slow target must differ from source %s", w0)
	}
	lease.Release()
}
