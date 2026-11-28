package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/secacy/tide-artisan/internal/gateway"
	"github.com/secacy/tide-artisan/internal/telemetry"
	"github.com/secacy/tide-artisan/internal/workerpool"
	"github.com/secacy/tide-artisan/internal/wsclient"
	"github.com/secacy/tide-artisan/internal/wsprotocol"
	"github.com/secacy/tide-artisan/workers/sherpa/internal/native"
)

type soakJob struct {
	ID            string `json:"id"`
	Seconds       int    `json:"seconds"`
	OffsetSeconds int    `json:"offset_seconds"`
}
type soakPhase struct {
	Name     string    `json:"name"`
	Realtime bool      `json:"realtime"`
	Jobs     []soakJob `json:"jobs"`
}
type soakPlan struct {
	WorkerCount      int         `json:"worker_count,omitempty"`
	Phases           []soakPhase `json:"phases"`
	IdleSeconds      int         `json:"idle_seconds"`
	StreamsPerWorker int         `json:"streams_per_worker"`
}

// streamLimit keeps historical plans at four streams and bounds diagnostics.
// This configures fixture Worker/RPC slots and Gateway leases, not defaults.
func (p soakPlan) streamLimit() (int, error) {
	if p.StreamsPerWorker == 0 {
		return 4, nil
	}
	if p.StreamsPerWorker < 1 || p.StreamsPerWorker > 4 {
		return 0, fmt.Errorf("diagnostic streams per Worker must be in [1,4]")
	}
	return p.StreamsPerWorker, nil
}

// workerLimit bounds host-capacity fixtures; historical plans retain two Workers.
func (p soakPlan) workerLimit() (int, error) {
	n := p.WorkerCount
	if n == 0 {
		n = 2
	}
	if n < 1 || n > 16 {
		return 0, fmt.Errorf("worker count must be in [1,16]")
	}
	return n, nil
}

type soakCase struct {
	loadCase
	ID                    string    `json:"id"`
	Phase                 string    `json:"phase"`
	Seconds               int       `json:"seconds"`
	PlannedAt             time.Time `json:"planned_at"`
	FinishedAt            time.Time `json:"finished_at"`
	SourceBytes           int64     `json:"source_bytes"`
	SourceCloses          int32     `json:"source_closes"`
	EndToCompletedSeconds *float64  `json:"end_to_completed_seconds"`
}
type soakSource struct {
	loadReadSource
	read   int64
	closes atomic.Int32
}

func (s *soakSource) Read(p []byte) (int, error) {
	n, err := s.loadReadSource.Read(p)
	s.read += int64(n)
	return n, err
}
func (s *soakSource) Close() error { s.closes.Add(1); return nil }

// soakPCM reuses the pinned 20-second input for finite, explicitly bounded jobs.
func soakPCM(base []byte, seconds int) []byte {
	out := make([]byte, seconds*32000)
	for offset := 0; offset < len(out); {
		offset += copy(out[offset:], base)
	}
	return out
}

// harvestSoakRPCs removes only terminal traces. Snapshot/retirement occurs under
// the client's mutex; disk I/O occurs outside it. No history remains in the
// process merely to retain evidence. Each active trace is bounded by the job.
func harvestSoakRPCs(ctx context.Context, path string, clients []*gatewayObservedClient) error {
	file, err := os.Create(path)
	if err != nil {
		return err
	}
	defer file.Close()
	encoder := json.NewEncoder(file)
	flush := func() error {
		for i, c := range clients {
			var done []gatewayRPCSnapshot
			c.mu.Lock()
			keep := c.calls[:0]
			for _, trace := range c.calls {
				trace.mu.Lock()
				terminal := trace.terminal
				trace.mu.Unlock()
				if terminal != "" {
					done = append(done, trace.snapshot())
				} else {
					keep = append(keep, trace)
				}
			}
			clear(c.calls[len(keep):])
			c.calls = keep
			c.archived += len(done)
			c.mu.Unlock()
			for _, snapshot := range done {
				if err := encoder.Encode(struct {
					Worker int                `json:"worker"`
					RPC    gatewayRPCSnapshot `json:"rpc"`
				}{i, snapshot}); err != nil {
					return err
				}
			}
		}
		return nil
	}
	tick := time.NewTicker(250 * time.Millisecond)
	defer tick.Stop()
	for {
		if err := flush(); err != nil {
			return err
		}
		select {
		case <-tick.C:
		case <-ctx.Done():
			return flush()
		}
	}
}

// runSoakPhase launches against a fixed calendar, not prior completions. Every
// registered job receives its own file, including errors or missed deadlines.
// Completed client histories go out of scope rather than accumulating in RAM.
func runSoakPhase(ctx context.Context, out, url string, base []byte, phase soakPhase, planned time.Time) error {
	var wg sync.WaitGroup
	failures := make(chan error, len(phase.Jobs))
	for i, job := range phase.Jobs {
		at := planned.Add(time.Duration(job.OffsetSeconds) * time.Second)
		timer := time.NewTimer(max(0, time.Until(at)))
		select {
		case <-timer.C:
		case <-ctx.Done():
		}
		timer.Stop()
		wg.Add(1)
		go func() {
			defer wg.Done()
			row := soakCase{ID: job.ID, Phase: phase.Name, Seconds: job.Seconds, PlannedAt: at}
			row.Index = i
			jobCtx, cancel := context.WithTimeout(ctx, time.Duration(job.Seconds+30)*time.Second)
			defer cancel()
			client, err := wsclient.NewV2(wsclient.V2Config{URL: url, Realtime: phase.Realtime, ChunkBytes: 3200, MaxReplayBytes: 1 << 20, MaxReplayChunks: 256, ObserveResultLatencies: true, OnResult: func(_ context.Context, r wsprotocol.SequencedResultMessage, _ time.Time) error {
				if len(row.Messages) >= 4096 {
					return fmt.Errorf("observation result budget exceeded")
				}
				row.Messages = append(row.Messages, r)
				return nil
			}})
			source := &soakSource{loadReadSource: loadReadSource{reader: bytes.NewReader(soakPCM(base, job.Seconds))}}
			row.StartLagSeconds = time.Since(at).Seconds()
			if err == nil {
				row.Result, err = client.Run(jobCtx, source)
			}
			row.FinishedAt = time.Now()
			if !row.Result.Timings.EndWriteStartedAt.IsZero() && !row.Result.Timings.CompletedAt.IsZero() {
				seconds := row.Result.Timings.CompletedAt.Sub(row.Result.Timings.EndWriteStartedAt).Seconds()
				row.EndToCompletedSeconds = &seconds
			}
			row.ReadGapSeconds = source.MaxGap.Seconds()
			row.SourceBytes = source.read
			row.SourceCloses = source.closes.Load()
			if err != nil {
				row.Error = err.Error()
			}
			data, e := json.MarshalIndent(row, "", "  ")
			if e == nil {
				e = os.WriteFile(filepath.Join(out, job.ID+".json"), append(data, '\n'), 0600)
			}
			if e != nil {
				failures <- e
			}
		}()
	}
	wg.Wait()
	close(failures)
	for err := range failures {
		return err
	}
	return nil
}

// TestRealSustainedReferences runs in a separate short-lived process: reference
// model/native allocator memory must not pollute Gateway/load-driver RSS.
func TestRealSustainedReferences(t *testing.T) {
	out := os.Getenv("TIDE_SOAK_REFERENCE_OUTPUT")
	if out == "" {
		t.Skip("explicit independent segmented references")
	}
	if err := os.Mkdir(out, 0700); err != nil {
		t.Fatal(err)
	}
	base, err := os.ReadFile(os.Getenv("TIDE_SOAK_PCM"))
	if err != nil || len(base) != 640000 {
		t.Fatal(err)
	}
	cfg := config{model: native.Config{ModelDir: os.Getenv("TIDE_SHERPA_MODEL_DIR"), Threads: 2}, maxAudioBytes: 3840000, segmentAudioBytes: 640000, resultInputAnchors: true}
	w, _, err := configuredWorker(cfg, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	for _, seconds := range []int{4, 20, 40, 120} {
		s := &sharedReferenceStream{ctx: t.Context(), pcm: soakPCM(base, seconds)}
		if err := w.StreamingRecognize(s); err != nil {
			t.Fatal(err)
		}
		writeGatewayJSON(t, filepath.Join(out, strconv.Itoa(seconds)+".json"), s.results)
	}
}

func TestRealMultistreamSustained(t *testing.T) {
	out := os.Getenv("TIDE_SOAK_OUTPUT")
	if out == "" {
		t.Skip("explicit sustained candidate measurement")
	}
	if err := os.Mkdir(out, 0700); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(os.Getenv("TIDE_SOAK_PLAN"))
	if err != nil {
		t.Fatal(err)
	}
	var plan soakPlan
	if err := json.Unmarshal(data, &plan); err != nil || len(plan.Phases) == 0 || plan.IdleSeconds < 2 {
		t.Fatal("invalid plan", err)
	}
	streams, err := plan.streamLimit()
	if err != nil {
		t.Fatal(err)
	}
	for _, phase := range plan.Phases {
		for _, job := range phase.Jobs {
			if job.Seconds < 1 || job.Seconds > 120 || job.OffsetSeconds < 0 {
				t.Fatal("invalid finite job")
			}
		}
	}
	base, err := os.ReadFile(os.Getenv("TIDE_SOAK_PCM"))
	if err != nil || len(base) != 640000 || fmt.Sprintf("%x", sha256.Sum256(base)) != "f51ebd66caf66c5b51d58386ab9611e9653d6b9f34b0c41c810265a150e045d9" {
		t.Fatal("invalid input", err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 900*time.Second)
	defer cancel()
	var processes []*realWorkerProcess
	var observers []*gatewayObservedClient
	var caps []workerpool.WorkerCapacity
	var urls []string
	for i := 0; i < 2; i++ {
		dir := filepath.Join(out, fmt.Sprintf("worker-%02d", i))
		if err := os.Mkdir(dir, 0700); err != nil {
			t.Fatal(err)
		}
		p := startRealWorkerProcess(t, os.Getenv("TIDE_SHERPA_WORKER_BIN"), os.Getenv("TIDE_SHERPA_MODEL_DIR"), dir, "-model-lifecycle=shared", fmt.Sprintf("-max-sessions=%d", streams), "-max-audio-bytes=3840000", "-segment-audio-bytes=640000", "-result-input-anchors", "-metrics-listen=127.0.0.1:0")
		processes = append(processes, p)
		urls = append(urls, sharedMetricsURL(t, dir))
		observer := &gatewayObservedClient{client: sharedClient(t, p.address)}
		observers = append(observers, observer)
		caps = append(caps, workerpool.WorkerCapacity{Worker: workerpool.Worker{ID: fmt.Sprint(i), Client: observer}, Limit: streams})
	}
	pool, err := workerpool.NewCapacityRoundRobin(caps)
	if err != nil {
		t.Fatal(err)
	}
	registry := telemetry.NewRegistry()
	g, err := gateway.NewWithAllocator(ctx, pool, gateway.Config{MaxSessions: 2 * streams, Metrics: gateway.NewMetrics(registry), V2: &gateway.V2Config{}})
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(http.HandlerFunc(g.ServeV2HTTP))
	defer server.Close()
	url := "ws" + strings.TrimPrefix(server.URL, "http")
	metrics, err := telemetry.Listen("127.0.0.1:0", registry)
	if err != nil {
		t.Fatal(err)
	}
	defer metrics.Close()
	urls = append(urls, "http://"+metrics.Addr+"/metrics")
	for _, name := range []string{"metrics", "cases"} {
		if err := os.Mkdir(filepath.Join(out, name), 0700); err != nil {
			t.Fatal(err)
		}
	}
	sampleCtx, stopSample := context.WithCancel(context.Background())
	sampleDone := make(chan error, 1)
	var guard atomic.Bool
	go func() {
		sampleDone <- sampleLoad(sampleCtx, filepath.Join(out, "metrics"), urls, g, cancel, 8<<30, &guard)
	}()
	harvestCtx, stopHarvest := context.WithCancel(context.Background())
	harvestDone := make(chan error, 1)
	go func() { harvestDone <- harvestSoakRPCs(harvestCtx, filepath.Join(out, "rpc.jsonl"), observers) }()
	var finishOnce sync.Once
	finish := func() {
		finishOnce.Do(func() {
			stopSample()
			stopHarvest()
			if e := <-sampleDone; e != nil {
				t.Error(e)
			}
			if e := <-harvestDone; e != nil {
				t.Error(e)
			}
		})
	}
	defer finish()
	var phaseRecords []map[string]any
	for _, phase := range plan.Phases {
		planned := time.Now().Add(time.Second)
		t.Log("starting", phase.Name)
		if err := runSoakPhase(ctx, filepath.Join(out, "cases"), url, base, phase, planned); err != nil {
			t.Fatal(err)
		}
		finished := time.Now()
		deadline := time.NewTimer(12 * time.Second)
		tick := time.NewTicker(5 * time.Millisecond)
		idleErr := ""
	idle:
		for g.Snapshot().ActiveSessions != 0 {
			select {
			case <-deadline.C:
				idleErr = "natural cleanup expired"
				break idle
			case <-ctx.Done():
				idleErr = ctx.Err().Error()
				break idle
			case <-tick.C:
			}
		}
		deadline.Stop()
		tick.Stop()
		idleStarted := time.Now()
		timer := time.NewTimer(time.Duration(plan.IdleSeconds) * time.Second)
		select {
		case <-timer.C:
		case <-ctx.Done():
		}
		timer.Stop()
		leases := make([]*workerpool.WorkerLease, 0, 2*streams)
		for range 2 * streams {
			l, e := pool.TryAcquire()
			if e != nil {
				break
			}
			leases = append(leases, l)
		}
		for _, l := range leases {
			l.Release()
		}
		phaseRecords = append(phaseRecords, map[string]any{"name": phase.Name, "realtime": phase.Realtime, "planned_at": planned, "finished_at": finished, "idle_started_at": idleStarted, "idle_finished_at": time.Now(), "cleanup_error": idleErr, "returned_leases": len(leases), "active_after_idle": g.Snapshot().ActiveSessions, "memory_guard": guard.Load()})
		writeGatewayJSON(t, filepath.Join(out, "phases.json"), phaseRecords)
		if idleErr != "" || ctx.Err() != nil {
			t.Fatal("phase infrastructure/cleanup", idleErr, ctx.Err())
		}
	}
	g.StopAccepting()
	if err := g.Wait(ctx); err != nil {
		t.Fatal(err)
	}
	finish()
	for _, p := range processes {
		p.stop(t)
	}
	var observed int
	var retained int
	for _, observer := range observers {
		observer.mu.Lock()
		observed += observer.archived
		retained += len(observer.calls)
		observer.mu.Unlock()
	}
	writeGatewayJSON(t, filepath.Join(out, "completion.json"), map[string]any{"archived_rpcs": observed, "retained_traces": retained, "worker_processes": 2, "memory_guard": guard.Load(), "active": g.Snapshot().ActiveSessions})
}

func TestSoakHarvestRetainsActiveAndClearsTerminal(t *testing.T) {
	active := &gatewayRPCTrace{}
	done := &gatewayRPCTrace{terminal: "EOF"}
	// Hash state is part of the record even for empty test streams.
	active.audioHash = sha256.New()
	done.audioHash = sha256.New()
	client := &gatewayObservedClient{calls: []*gatewayRPCTrace{active, done}}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	out := filepath.Join(t.TempDir(), "rpc.jsonl")
	if err := harvestSoakRPCs(ctx, out, []*gatewayObservedClient{client}); err != nil {
		t.Fatal(err)
	}
	if client.archived != 1 || len(client.calls) != 1 || client.calls[0] != active {
		t.Fatal("retired active or retained terminal trace")
	}
	data, err := os.ReadFile(out)
	if err != nil || bytes.Count(data, []byte{'\n'}) != 1 {
		t.Fatal("duplicated/lost terminal record", err)
	}
	active.mu.Lock()
	active.terminal = "EOF"
	active.mu.Unlock()
	if err := harvestSoakRPCs(ctx, out, []*gatewayObservedClient{client}); err != nil {
		t.Fatal(err)
	}
	if client.archived != 2 || len(client.calls) != 0 {
		t.Fatal("trace history retained")
	}
}
