package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime/trace"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/secacy/tide-artisan/internal/streamtrace"
	"github.com/secacy/tide-artisan/internal/telemetry"
	"github.com/secacy/tide-artisan/internal/wsprotocol"
)

// All recorders use bounded primitive events; no synchronous file I/O in the
// client read/write observer. State and resource records have separate budgets.
type loadedPacing struct {
	resultMissingWrites atomic.Uint64 // Eligible results lacking a trustworthy first-write observation.
	epoch               time.Time
	out                 string
	mu                  sync.Mutex
	cases               map[string]*pacingRecorder
	resource, status    *pacingRecorder
	resultFlight        *pacingFlight // Independent first healthy-partial trigger.
	flight              *pacingFlight
}

func newLoadedPacing(t *testing.T, out string, epoch time.Time) *loadedPacing {
	return newLoadedPacingBudget(t, out, epoch, 8192)
}

// newLoadedPacingBudget fixes whole-run observer budgets before starting tasks.
func newLoadedPacingBudget(t *testing.T, out string, epoch time.Time, globalLimit int) *loadedPacing {
	t.Helper()
	for _, dir := range []string{"timeline"} {
		if e := os.Mkdir(filepath.Join(out, dir), 0700); e != nil {
			t.Fatal(e)
		}
	}
	f := trace.NewFlightRecorder(trace.FlightRecorderConfig{MinAge: 5 * time.Second, MaxBytes: 16 << 20})
	if err := f.Start(); err != nil {
		t.Fatal(err)
	}
	return &loadedPacing{epoch: epoch, out: out, cases: map[string]*pacingRecorder{}, resource: &pacingRecorder{epoch: epoch, limit: globalLimit}, status: &pacingRecorder{epoch: epoch, limit: globalLimit}, flight: &pacingFlight{recorder: f, out: out, epoch: epoch}}
}
func (d *loadedPacing) resourceContext(ctx context.Context) context.Context {
	return streamtrace.WithObserver(ctx, func(e streamtrace.Event) {
		rec := d.resource
		if e.Kind == "sampler.status" {
			rec = d.status
		}
		rec.observe(e)
		if trace.IsEnabled() {
			trace.Logf(ctx, "pacing.sampler", "kind=%s start_ns=%d end_ns=%d", e.Kind, rec.ns(e.StartedAt), rec.ns(e.At))
		}
	})
}
func (d *loadedPacing) caseContext(ctx context.Context, id string) (context.Context, *pacingRecorder) {
	return d.caseContextWithTrigger(ctx, id, true)
}

// caseContextWithTrigger keeps expected reconnect/fast writes in the trace,
// while reserving the single flight snapshot for unexpected realtime lag.
func (d *loadedPacing) caseContextWithTrigger(ctx context.Context, id string, capture bool) (context.Context, *pacingRecorder) {
	rec := &pacingRecorder{epoch: d.epoch, records: make([]pacingRecord, 0, 8192)}
	d.mu.Lock()
	d.cases[id] = rec
	d.mu.Unlock()
	trace.Logf(ctx, "pacing.anchor", "case=%s elapsed_ns=%d", id, time.Since(d.epoch).Nanoseconds())
	return streamtrace.WithObserver(ctx, func(e streamtrace.Event) {
		rec.observe(e)
		if capture {
			d.flight.trigger(id, e, rec)
		}
		if trace.IsEnabled() && e.Kind == "client.audio_write" {
			trace.Logf(ctx, "pacing.write", "case=%s offset=%d start_ns=%d end_ns=%d", id, e.Offset, rec.ns(e.StartedAt), rec.ns(e.At))
		}
	}), rec
}
func (d *loadedPacing) save() error {
	if d.resultFlight != nil {
		data, err := json.Marshal(map[string]any{"scope": "until first healthy snapshot", "missing_or_failed_first_writes": d.resultMissingWrites.Load(), "snapshot_triggered": d.resultFlight.fired.Load()})
		if err != nil {
			return err
		}
		if err = os.WriteFile(filepath.Join(d.resultFlight.out, "quality.json"), data, 0600); err != nil {
			return err
		}
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	for id, r := range d.cases {
		if e := r.save(filepath.Join(d.out, "timeline", id+".json")); e != nil {
			return e
		}
	}
	if e := d.resource.save(filepath.Join(d.out, "client-resource-timeline.json")); e != nil {
		return e
	}
	return d.status.save(filepath.Join(d.out, "client-status-timeline.json"))
}
func (d *loadedPacing) close(t *testing.T) {
	d.flight.tasks.Wait()
	if d.resultFlight != nil {
		d.resultFlight.tasks.Wait()
	}
	d.flight.recorder.Stop()
}

// enableResults must run before starting clients. Both triggers share one ring,
// but keep separate one-shot budgets so a pacing anomaly cannot consume this one.
func (d *loadedPacing) enableResults(t *testing.T) {
	t.Helper()
	out := filepath.Join(d.out, "result-anomaly")
	if err := os.Mkdir(out, 0700); err != nil {
		t.Fatal(err)
	}
	mu := &sync.Mutex{}
	d.flight.writeMu = mu
	d.resultFlight = &pacingFlight{recorder: d.flight.recorder, out: out, epoch: d.epoch, writeMu: mu}
	writeGatewayJSON(t, filepath.Join(out, "config.json"), map[string]any{"threshold_ns": int64(100 * time.Millisecond), "max_snapshots": 1, "max_bytes": 16 << 20, "only_healthy_realtime_audio_partial": true})
}

// resultTrigger uses the original first write and the recorded receive time,
// never callback time or a later replay write. Caller selects healthy real-time cases.
func resultTrigger(id string, m wsprotocol.SequencedResultMessage, received time.Time, r *pacingRecorder) map[string]any {
	a := m.InputAnchor
	if r == nil || m.IsFinal || a == nil || a.Origin != "AUDIO_CHUNK" || a.EndOffset == 0 || received.IsZero() {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, e := range r.records {
		if e.Kind != "client.audio_write" || e.Bytes <= 0 || a.EndOffset <= e.Offset || a.EndOffset > e.Offset+uint64(e.Bytes) {
			continue
		}
		if e.Failed {
			return nil
		}
		lag := r.ns(received) - e.StartNS
		if lag <= int64(100*time.Millisecond) {
			return nil
		}
		return map[string]any{"case": id, "offset": e.Offset, "end_offset": a.EndOffset, "seq": m.Seq, "segment": m.SegmentID, "received_ns": r.ns(received), "write_start_ns": e.StartNS, "lag_ns": lag, "trigger_kind": "healthy_partial"}
	}
	return nil
}
func (d *loadedPacing) resultReceived(id string, m wsprotocol.SequencedResultMessage, received time.Time, r *pacingRecorder) {
	if d.resultFlight == nil || d.resultFlight.fired.Load() {
		return
	}
	if !m.IsFinal && m.InputAnchor != nil && m.InputAnchor.Origin == wsprotocol.InputOriginAudioChunk && m.InputAnchor.EndOffset > 0 {
		known := false
		if r != nil {
			r.mu.Lock()
			for _, e := range r.records {
				if e.Kind == "client.audio_write" && e.Bytes > 0 && m.InputAnchor.EndOffset > e.Offset && m.InputAnchor.EndOffset <= e.Offset+uint64(e.Bytes) {
					known = !e.Failed
					break
				}
			}
			r.mu.Unlock()
		}
		if !known {
			d.resultMissingWrites.Add(1)
			return
		}
	}
	if info := resultTrigger(id, m, received, r); info != nil {
		trace.Logf(context.Background(), "pacing.result", "case=%s seq=%d elapsed_ns=%d", id, m.Seq, r.ns(received))
		d.resultFlight.capture(info)
	}
}

type loadedResourceConfig struct {
	Targets map[string]string `json:"targets"`
	PIDs    []int             `json:"pids"`
}

func TestLoadedResourceCollectorChild(t *testing.T) {
	out := os.Getenv("TIDE_LOADED_RESOURCE_CHILD")
	if out == "" {
		t.Skip("explicit external resource collector")
	}
	var cfg loadedResourceConfig
	raw, e := os.ReadFile(filepath.Join(out, "collector-config.json"))
	if e != nil {
		t.Fatal(e)
	}
	if e = json.Unmarshal(raw, &cfg); e != nil {
		t.Fatal(e)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() { _, _ = io.Copy(io.Discard, os.Stdin); cancel() }()
	server := httptest.NewServer(promhttp.HandlerFor(telemetry.NewRegistry(), promhttp.HandlerOpts{}))
	defer server.Close()
	cfg.Targets["collector"] = server.URL
	epoch := time.Now()
	rec := &pacingRecorder{epoch: epoch}
	ctx = streamtrace.WithObserver(ctx, func(e streamtrace.Event) { rec.observe(e) })
	writeGatewayJSON(t, filepath.Join(out, "collector-ready.json"), map[string]any{"pid": os.Getpid(), "epoch": epoch, "url": server.URL, "mode": "external"})
	var mu sync.Mutex
	faulted := false
	e = sampleLoaded(ctx, out, epoch, cfg.Targets, &mu, &faulted, cfg.PIDs, cancel)
	if err := rec.save(filepath.Join(out, "collector-resource-timeline.json")); err != nil {
		t.Error(err)
	}
	writeGatewayJSON(t, filepath.Join(out, "collector-completion.json"), map[string]any{"error": fmt.Sprint(e), "pid": os.Getpid()})
	if e != nil {
		t.Error(e)
	}
}
func startLoadedResourceProcess(t *testing.T, ctx context.Context, out string, targets map[string]string, pids []int) func() error {
	t.Helper()
	writeGatewayJSON(t, filepath.Join(out, "collector-config.json"), loadedResourceConfig{targets, pids})
	bin, e := os.Executable()
	if e != nil {
		t.Fatal(e)
	}
	cmd := exec.CommandContext(ctx, bin, "-test.run=^TestLoadedResourceCollectorChild$", "-test.v", "-test.timeout=8m")
	cmd.Env = append(os.Environ(), "TIDE_LOADED_RESOURCE_CHILD="+out)
	pipe, e := cmd.StdinPipe()
	if e != nil {
		t.Fatal(e)
	}
	log, e := os.Create(filepath.Join(out, "collector-process.log"))
	if e != nil {
		t.Fatal(e)
	}
	cmd.Stdout = log
	cmd.Stderr = log
	if e = cmd.Start(); e != nil {
		pipe.Close()
		log.Close()
		t.Fatal(e)
	}
	waited := make(chan error, 1)
	go func() { waited <- cmd.Wait() }()
	var once sync.Once
	var result error
	stop := func() error {
		once.Do(func() {
			_ = pipe.Close()
			select {
			case result = <-waited:
			case <-time.After(5 * time.Second):
				_ = cmd.Process.Kill()
				result = <-waited
				if result == nil {
					result = fmt.Errorf("collector stop timeout")
				}
			}
			_ = log.Close()
		})
		return result
	}
	t.Cleanup(func() {
		if err := stop(); err != nil {
			t.Error(err)
		}
	})
	deadline := time.Now().Add(5 * time.Second)
	for {
		raw, e := os.ReadFile(filepath.Join(out, "collector-ready.json"))
		var v struct {
			PID int `json:"pid"`
		}
		if e == nil && json.Unmarshal(raw, &v) == nil && v.PID == cmd.Process.Pid && v.PID != os.Getpid() {
			return stop
		}
		if time.Now().After(deadline) {
			_ = stop()
			t.Fatal("collector did not publish its distinct identity")
		}
		time.Sleep(time.Millisecond)
	}
}

// Exercises the external collector's ready/EOF/join contract without models.
func TestLoadedExternalCollectorLifecycle(t *testing.T) {
	out := t.TempDir()
	server := httptest.NewServer(promhttp.HandlerFor(telemetry.NewRegistry(), promhttp.HandlerOpts{}))
	defer server.Close()
	targets := map[string]string{"driver": server.URL, "gateway": server.URL, "worker-00": server.URL}
	stop := startLoadedResourceProcess(t, t.Context(), out, targets, []int{os.Getpid()})
	if err := stop(); err != nil {
		t.Fatal(err)
	}
	if err := stop(); err != nil {
		t.Fatal(err)
	}
	var ready struct {
		PID int `json:"pid"`
	}
	raw, e := os.ReadFile(filepath.Join(out, "collector-ready.json"))
	if e != nil || json.Unmarshal(raw, &ready) != nil || ready.PID == os.Getpid() {
		t.Fatal("collector did not use an independent process")
	}
	raw, e = os.ReadFile(filepath.Join(out, "collector-resource-timeline.json"))
	if e != nil {
		t.Fatal(e)
	}
	var rec struct {
		Dropped int            `json:"dropped"`
		Records []pacingRecord `json:"records"`
	}
	if json.Unmarshal(raw, &rec) != nil || rec.Dropped != 0 || len(rec.Records) == 0 {
		t.Fatal("collector did not finish its records")
	}
}

func TestLoadedPacingCapturesReadAndSamplerWithoutMixingBudgets(t *testing.T) {
	out := t.TempDir()
	epoch := time.Now()
	d := newLoadedPacing(t, out, epoch)
	defer d.close(t)
	ctx, rec := d.caseContext(t.Context(), "case")
	at := time.Now()
	streamtrace.Emit(ctx, streamtrace.Event{Kind: "client.source_chunk", Offset: 0, Bytes: 3200, PlannedAt: at})
	streamtrace.Emit(ctx, streamtrace.Event{Kind: "client.audio_write", Offset: 0, Bytes: 3200, StartedAt: at})
	resourceCtx := d.resourceContext(t.Context())
	streamtrace.Emit(resourceCtx, streamtrace.Event{Kind: "sampler.ps", StartedAt: at})
	streamtrace.Emit(resourceCtx, streamtrace.Event{Kind: "sampler.status", StartedAt: at})
	if len(rec.records) != 2 || len(d.resource.records) != 1 || len(d.status.records) != 1 {
		t.Fatal("mixed recorder ownership/budgets")
	}
	if err := d.save(); err != nil {
		t.Fatal(err)
	}
}

func TestLoadedPacingMainlineBudgetAndExpectedReplayCapture(t *testing.T) {
	d := newLoadedPacingBudget(t, t.TempDir(), time.Now(), 16384)
	defer d.close(t)
	if d.resource.limit != 16384 || d.status.limit != 16384 {
		t.Fatal("mainline budget not fixed before capture")
	}
	// Replay/fast writes are recorded but must not consume the healthy-lag flight.
	ctx, rec := d.caseContextWithTrigger(t.Context(), "intentional-outage", false)
	at := time.Now().Add(-time.Second)
	streamtrace.Emit(ctx, streamtrace.Event{Kind: "client.source_chunk", Offset: 0, Bytes: 3200, PlannedAt: at})
	streamtrace.Emit(ctx, streamtrace.Event{Kind: "client.audio_write", Offset: 0, Bytes: 3200, StartedAt: time.Now()})
	if len(rec.records) != 2 || d.flight.fired.Load() {
		t.Fatal("intentional delay consumed the flight snapshot")
	}
	bounded := &pacingRecorder{epoch: time.Now(), limit: 2}
	for range 3 {
		bounded.observe(streamtrace.Event{Kind: "event"})
	}
	if len(bounded.records) != 2 || bounded.dropped != 1 {
		t.Fatal("explicit record budget not enforced")
	}
}
