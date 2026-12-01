package workerpool

import (
	"math"
	"testing"
	"time"
)

func TestPeakEWMARiseDecayAndSpikeFiltering(t *testing.T) {
	e := NewPeakEWMA(EWMAConfig{
		RiseTau:   2 * time.Second,
		DecayTau:  5 * time.Second,
		InitialMs: 30,
	})
	if e.ValueMs() != 30 || e.Samples() != 0 {
		t.Fatalf("unexpected cold-start state: val=%v samples=%d", e.ValueMs(), e.Samples())
	}
	t0 := time.Unix(1000, 0)
	// First sample initializes directly to 30ms.
	e.ObserveDecode(t0, 1, 30_000, 30_000)
	if math.Abs(e.ValueMs()-30.0) > 1e-6 || e.Samples() != 1 {
		t.Fatalf("after first sample: val=%v samples=%d", e.ValueMs(), e.Samples())
	}

	// Single 120ms GC spike over 250ms should be damped well below 120ms threshold.
	e.ObserveDecode(t0.Add(250*time.Millisecond), 1, 120_000, 120_000)
	if e.ValueMs() >= 50.0 {
		t.Fatalf("single spike moved EWMA too aggressively: %v", e.ValueMs())
	}

	// Reset to 30ms steady state, then apply sustained 180ms slowdown every 250ms for 2.5s.
	e = NewPeakEWMA(EWMAConfig{RiseTau: 2 * time.Second, DecayTau: 5 * time.Second, InitialMs: 30})
	e.ObserveDecode(t0, 1, 30_000, 30_000)
	now := t0
	for range 10 {
		now = now.Add(250 * time.Millisecond)
		e.ObserveDecode(now, 2, 360_000, 180_000)
	}
	if e.ValueMs() <= 120.0 {
		t.Fatalf("sustained 180ms slowdown for 2.5s should exceed 120ms, got %v", e.ValueMs())
	}

	// Recovery back to 30ms decays more slowly (DecayTau=5s) than rise (RiseTau=2s).
	peak := e.ValueMs()
	for range 10 {
		now = now.Add(250 * time.Millisecond)
		e.ObserveDecode(now, 2, 60_000, 30_000)
	}
	if e.ValueMs() >= peak || e.ValueMs() <= 60.0 {
		t.Fatalf("expected smooth recovery decay from %v, got %v", peak, e.ValueMs())
	}
}

func TestPeakEWMAFencePeakOnlyNeverWashesOutSlowDecode(t *testing.T) {
	e := NewPeakEWMA(EWMAConfig{RiseTau: 2 * time.Second, DecayTau: 5 * time.Second, InitialMs: 30})
	t0 := time.Unix(2000, 0)
	// Cold start: fence alone must not initialize or count as decode samples.
	e.ObserveFencePeak(t0, 500_000)
	if e.Samples() != 0 || e.ValueMs() != 30 {
		t.Fatalf("cold-start fence mutated EWMA: val=%v samples=%d", e.ValueMs(), e.Samples())
	}

	// Establish high Decode EWMA = 160ms.
	e.ObserveDecode(t0, 1, 160_000, 160_000)
	// Quiet interval with 0.5ms fence queue_wait must NOT pull EWMA down.
	for i := 1; i <= 20; i++ {
		e.ObserveFencePeak(t0.Add(time.Duration(i)*250*time.Millisecond), 500)
	}
	if math.Abs(e.ValueMs()-160.0) > 1e-6 || e.Samples() != 1 {
		t.Fatalf("quiet fence washed out slow EWMA: val=%v samples=%d", e.ValueMs(), e.Samples())
	}

	// Higher fence queue_wait (300ms) pushes EWMA upward (peak-only), without incrementing decode samples.
	e.ObserveFencePeak(t0.Add(6*time.Second), 300_000)
	if e.ValueMs() <= 160.0 || e.Samples() != 1 {
		t.Fatalf("congested fence should push EWMA up without adding decode samples: val=%v samples=%d", e.ValueMs(), e.Samples())
	}
}

func TestPeakEWMABatchPreservesSpike(t *testing.T) {
	e := NewPeakEWMA(EWMAConfig{RiseTau: 2 * time.Second, DecayTau: 5 * time.Second, InitialMs: 30})
	t0 := time.Unix(3000, 0)
	e.ObserveDecode(t0, 1, 30_000, 30_000)
	// Batch of 3 decodes: 180ms, 30ms, 30ms (sum=240ms, mean=80ms, max=180ms).
	// Upward rise should react to max=180ms rather than averaging down to 80ms.
	e.ObserveDecode(t0.Add(500*time.Millisecond), 3, 240_000, 180_000)
	// With dt=500ms, tau=2s -> alpha=1-e^-0.25 ≈ 0.2212.
	// Against 80ms -> ~41ms; against 180ms -> ~63ms.
	if e.ValueMs() < 55.0 {
		t.Fatalf("batch max spike was masked: val=%v", e.ValueMs())
	}
}

func TestFailoverPoolStatsAndCatchingUpAccounting(t *testing.T) {
	_, cfg := mustCapacityPool(t, 2, 2)
	p, err := NewFailoverPool(cfg)
	if err != nil {
		t.Fatal(err)
	}
	w1, w2 := cfg[0].Worker.ID, cfg[1].Worker.ID
	t0 := time.Unix(4000, 0)
	p.ObserveDecodeTiming(w1, t0, 2, 80_000, 45_000)
	// w2 has no samples yet; its snapshot should inherit healthy cluster median.
	lease, err := p.TryAcquire()
	if err != nil {
		t.Fatal(err)
	}
	defer lease.Release()
	doneCatchUp := p.BeginCatchingUp(w2)
	snaps := p.WorkerSnapshots()
	if len(snaps) != 2 {
		t.Fatalf("len(snaps) = %d", len(snaps))
	}
	if snaps[0].WorkerID != w1 || snaps[0].DecodeSamples != 2 || snaps[0].ActiveLeases != 1 || snaps[0].CatchingUp != 0 {
		t.Fatalf("unexpected w1 snap: %+v", snaps[0])
	}
	if snaps[1].WorkerID != w2 || snaps[1].DecodeSamples != 0 || math.Abs(snaps[1].EWMAMs-snaps[0].EWMAMs) > 1e-6 || snaps[1].CatchingUp != 1 {
		t.Fatalf("unexpected w2 snap: %+v", snaps[1])
	}
	// Release is idempotent.
	doneCatchUp()
	doneCatchUp()
	snaps = p.WorkerSnapshots()
	if snaps[1].CatchingUp != 0 {
		t.Fatalf("catchingUp did not return to 0: %+v", snaps[1])
	}
	p.Quarantine(w1)
	snaps = p.WorkerSnapshots()
	if snaps[0].Health != HealthUnhealthy {
		t.Fatalf("expected HealthUnhealthy after Quarantine, got %v", snaps[0].Health)
	}
}
