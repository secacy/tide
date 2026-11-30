package main

import (
	"context"
	"fmt"
	"math"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/secacy/tide-artisan/internal/streamtrace"
)

// evaluationSettings opts a new trial into randomized, balanced evaluation.
// Nil retains every historical plan's timing, topology and stopping behavior.
type evaluationSettings struct {
	TrialID  string  `json:"trial_id"`
	Fraction float64 `json:"position_fraction"`
	Sessions int     `json:"sessions"`
	Baseline bool    `json:"baseline"`
}

func (p loadedPlan) evaluationSessions() int {
	if p.Evaluation != nil {
		return p.Evaluation.Sessions
	}
	return 10
}
func (p loadedPlan) evaluationBaseline() bool { return p.Evaluation != nil && p.Evaluation.Baseline }
func (p loadedPlan) validateEvaluation() error {
	e := p.Evaluation
	if p.ResourceMode == "phase-diagnostic" && (e == nil || !e.Baseline) {
		return fmt.Errorf("phase diagnostic requires explicit no-fault evaluation")
	}
	if e == nil {
		return nil
	}
	if !p.Enabled || p.Workers != 6 || p.Overlap != "" || !p.ObserveCommands || !p.ObservePacing || p.Diagnostic || len(e.TrialID) == 0 || len(e.TrialID) > 80 || e.Sessions != 10 && e.Sessions != 12 || math.IsNaN(e.Fraction) || e.Fraction <= 0 || e.Fraction >= 1 || p.Fault != "kill" && p.Fault != "stop" {
		return fmt.Errorf("invalid explicit evaluation plan")
	}
	switch p.Window {
	case "mid", "boundary", "end", "resume":
	default:
		return fmt.Errorf("invalid evaluation window")
	}
	return nil
}
func (p loadedPlan) evaluationOffset() uint64 {
	if p.Evaluation == nil {
		if p.Window == "boundary" {
			return 636800
		}
		return 256000
	}
	if p.Window == "boundary" {
		return uint64(197+int(p.Evaluation.Fraction*3)) * 3200
	}
	return uint64(32+int(p.Evaluation.Fraction*118)) * 3200 // 3.2..14.9 seconds, retained original 100ms chunks.
}
func (p loadedPlan) evaluationDelay() time.Duration {
	if p.Evaluation == nil {
		return 0
	}
	return time.Duration(p.Evaluation.Fraction * float64(25*time.Millisecond))
}

type evaluationEvent struct {
	Reason   string `json:"reason,omitempty"`
	Kind     string `json:"kind"`
	AtNS     int64  `json:"at_ns"`
	StreamID uint64 `json:"stream_id"`
	Attempt  uint64 `json:"attempt"`
	WorkerID string `json:"worker_id"`
	RPC      uint64 `json:"rpc"`
	Offset   uint64 `json:"offset"`
}
type evaluationObservation struct {
	Events  []evaluationEvent `json:"events"`
	Dropped int               `json:"dropped"`
}
type evaluationTrace struct {
	mu    sync.Mutex
	epoch time.Time
	data  evaluationObservation
}

func (o *evaluationTrace) observe(e streamtrace.Event) {
	if !strings.HasPrefix(e.Kind, "replay.") {
		return
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if len(o.data.Events) >= 512 {
		o.data.Dropped++
		return
	}
	o.data.Events = append(o.data.Events, evaluationEvent{e.Reason, e.Kind, e.At.Sub(o.epoch).Nanoseconds(), e.StreamID, e.Attempt, e.WorkerID, e.RPC, e.Offset})
}
func (o *evaluationTrace) snapshot() *evaluationObservation {
	if o == nil {
		return nil
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	copy := o.data
	copy.Events = append([]evaluationEvent(nil), copy.Events...)
	return &copy
}
func TestReliabilityEvaluationPlanIsExplicitAndBounded(t *testing.T) {
	p := loadedPlan{Workers: 6, Enabled: true, Window: "mid", Fault: "kill", ObserveCommands: true, ObservePacing: true, Evaluation: &evaluationSettings{TrialID: "trial", Sessions: 10, Fraction: .5}}
	if err := p.validateEvaluation(); err != nil {
		t.Fatal(err)
	}
	for _, f := range []float64{0, 1, math.NaN(), math.Inf(1)} {
		copy := p
		e := *p.Evaluation
		e.Fraction = f
		copy.Evaluation = &e
		if copy.validateEvaluation() == nil {
			t.Fatal(f)
		}
	}
	for _, w := range []string{"mid", "boundary", "end", "resume"} {
		p.Window = w
		if err := p.validateEvaluation(); err != nil {
			t.Fatal(err)
		}
		offset := p.evaluationOffset()
		if offset%3200 != 0 || offset >= 640000 {
			t.Fatal(offset)
		}
	}
	historical := loadedPlan{Window: "boundary"}
	if historical.evaluationSessions() != 10 || historical.evaluationOffset() != 636800 || historical.evaluationDelay() != 0 || historical.validateEvaluation() != nil {
		t.Fatal("historical behavior changed")
	}
}
func TestReliabilityStageCaptureIsBoundedAndCopied(t *testing.T) {
	o := &evaluationTrace{epoch: time.Now()}
	for i := 0; i < 514; i++ {
		o.observe(streamtrace.Event{Kind: "replay.ready", At: o.epoch.Add(time.Duration(i)), StreamID: 1, Attempt: 2})
	}
	s := o.snapshot()
	if len(s.Events) != 512 || s.Dropped != 2 {
		t.Fatal(len(s.Events), s.Dropped)
	}
	s.Events[0].Kind = "mutation"
	if o.snapshot().Events[0].Kind != "replay.ready" {
		t.Fatal("mutable snapshot")
	}
	o.observe(streamtrace.Event{Kind: "unrelated"})
	if o.snapshot().Dropped != 2 {
		t.Fatal("unrelated events consumed budget")
	}
}

func loadedFullDistribution(s loadedStatus) bool {
	if s.Gateway.ActiveSessions != 12 {
		return false
	}
	seen := map[int]bool{}
	counts := make([]int, 6)
	for _, b := range s.Bindings {
		if b.Phase != "formal" || b.Terminal || !b.Ready {
			continue
		}
		if b.Variant < 0 || b.Variant >= 12 || seen[b.Variant] || b.Worker < 0 || b.Worker >= 6 || b.Worker != b.Variant%6 {
			return false
		}
		seen[b.Variant] = true
		counts[b.Worker]++
	}
	if len(seen) != 12 {
		return false
	}
	for _, n := range counts {
		if n != 2 {
			return false
		}
	}
	return true
}

// The fault marker is emitted only after an actual resume frame is read. The
// parent releases this gate after the real signal (or matched control marker).
func (p *loadedProxy) evaluationResumeGate(ctx context.Context, trigger chan<- struct{}) {
	p.mu.Lock()
	if p.data.ResumeGateBeginNS != 0 {
		p.mu.Unlock()
		return
	}
	p.data.ResumeGateBeginNS = time.Since(p.epoch).Nanoseconds()
	p.eventLocked("resume_gate_begin", p.epoch)
	p.mu.Unlock()
	timer := time.NewTimer(50 * time.Millisecond)
	defer timer.Stop()
	reason := ""
	select {
	case trigger <- struct{}{}:
		select {
		case <-p.resumeRelease:
		case <-ctx.Done():
			reason = "resume gate canceled"
		case <-timer.C:
			reason = "resume gate exceeded 50ms"
		}
	case <-ctx.Done():
		reason = "resume gate canceled"
	case <-timer.C:
		reason = "resume trigger exceeded 50ms"
	}
	p.mu.Lock()
	p.data.ResumeGateEndNS = time.Since(p.epoch).Nanoseconds()
	p.data.ResumeGateError = reason
	p.eventLocked("resume_gate_end", p.epoch)
	p.mu.Unlock()
}

func TestReliabilityFullDistributionRequiresAllTwelveSlots(t *testing.T) {
	s := loadedStatus{}
	s.Gateway.ActiveSessions = 12
	for i := 0; i < 12; i++ {
		s.Bindings = append(s.Bindings, loadedBinding{Phase: "formal", Worker: i % 6, Variant: i, Ready: true})
	}
	if !loadedFullDistribution(s) {
		t.Fatal("valid twelve-slot layout rejected")
	}
	s.Bindings[11].Worker = 4
	if loadedFullDistribution(s) {
		t.Fatal("wrong worker accepted")
	}
	s.Bindings[11].Worker = 5
	s.Bindings[11].Ready = false
	if loadedFullDistribution(s) {
		t.Fatal("missing ready accepted")
	}
}
func TestReliabilityResumeGateIsCausalAndBounded(t *testing.T) {
	for _, mode := range []string{"release", "timeout", "cancel"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				p := &loadedProxy{epoch: time.Now().Add(-time.Nanosecond), resumeRelease: make(chan struct{})}
				trigger := make(chan struct{})
				done := make(chan struct{})
				go func() { p.evaluationResumeGate(ctx, trigger); close(done) }()
				<-trigger
				snapshot := p.snapshot()
				if snapshot.ResumeGateBeginNS == 0 || snapshot.ResumeGateEndNS != 0 {
					t.Fatal(snapshot)
				}
				switch mode {
				case "release":
					close(p.resumeRelease)
				case "cancel":
					cancel()
				case "timeout":
					time.Sleep(60 * time.Millisecond)
				}
				<-done
				snapshot = p.snapshot()
				if snapshot.ResumeGateEndNS < snapshot.ResumeGateBeginNS || (snapshot.ResumeGateError != "") != (mode != "release") {
					t.Fatal(snapshot)
				}
			})
		})
	}
}
