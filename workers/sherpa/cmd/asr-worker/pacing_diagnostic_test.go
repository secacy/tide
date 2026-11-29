package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime/trace"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/secacy/tide-artisan/internal/gateway"
	"github.com/secacy/tide-artisan/internal/streamtrace"
	"github.com/secacy/tide-artisan/internal/telemetry"
	"github.com/secacy/tide-artisan/internal/workerpool"
	"github.com/secacy/tide-artisan/internal/wsclient"
	"github.com/secacy/tide-artisan/internal/wsprotocol"
)

// pacingRecord keeps process-local monotonic times only. No audio, transcript,
// handshake credentials or unbounded labels enter the diagnostic stream.
type pacingRecord struct {
	Kind    string `json:"kind"`
	AtNS    int64  `json:"at_ns"`
	StartNS int64  `json:"start_ns"`
	PlanNS  int64  `json:"plan_ns"`
	Offset  uint64 `json:"offset"`
	Bytes   int    `json:"bytes"`
	Failed  bool   `json:"failed"`
}
type pacingRecorder struct {
	mu      sync.Mutex
	epoch   time.Time
	records []pacingRecord
	dropped int
	limit   int // Optional explicit capture budget; zero preserves 8192.
	planNS  int64
	hasPlan bool
}

func (r *pacingRecorder) ns(t time.Time) int64 {
	if t.IsZero() {
		return 0
	}
	return t.Sub(r.epoch).Nanoseconds()
}
func (r *pacingRecorder) observe(e streamtrace.Event) {
	r.mu.Lock()
	defer r.mu.Unlock()
	limit := r.limit
	if limit == 0 {
		limit = 8192
	}
	if len(r.records) >= limit {
		r.dropped++
		return
	}
	r.records = append(r.records, pacingRecord{e.Kind, r.ns(e.At), r.ns(e.StartedAt), r.ns(e.PlannedAt), e.Offset, e.Bytes, e.Failed})
	if e.Kind == "client.source_chunk" && e.Offset == 0 {
		r.planNS = r.ns(e.PlannedAt)
		r.hasPlan = true
	}
}

// pacingFlight captures at most one anomaly. MaxBytes is a runtime hint, not
// a hard memory guarantee; the output writer separately enforces a file cap.
type pacingFlight struct {
	recorder *trace.FlightRecorder
	fired    atomic.Bool
	tasks    sync.WaitGroup
	out      string
	epoch    time.Time
	writeMu  *sync.Mutex // Shared by independent triggers using the same flight ring.
}
type pacingLimitWriter struct {
	writer    io.Writer
	remaining int64
}

func (w *pacingLimitWriter) Write(p []byte) (int, error) {
	if int64(len(p)) > w.remaining {
		return 0, fmt.Errorf("flight output limit exceeded")
	}
	n, e := w.writer.Write(p)
	w.remaining -= int64(n)
	return n, e
}
func (f *pacingFlight) trigger(id string, e streamtrace.Event, r *pacingRecorder) {
	if f == nil || e.Kind != "client.audio_write" || e.Failed {
		return
	}
	r.mu.Lock()
	lag := r.ns(e.StartedAt) - r.planNS - int64(e.Offset)*int64(time.Second)/32000
	known := r.hasPlan
	r.mu.Unlock()
	if !known || lag <= 50_000_000 {
		return
	}
	f.capture(map[string]any{"case": id, "offset": e.Offset, "lag_ns": lag, "write_start_ns": r.ns(e.StartedAt), "trigger_kind": "pacing"})
}

// capture retains one snapshot per trigger; shared recorders serialize WriteTo.
func (f *pacingFlight) capture(metadata map[string]any) {
	if !f.fired.CompareAndSwap(false, true) {
		return
	}
	f.tasks.Add(1)
	go func() {
		defer f.tasks.Done()
		time.Sleep(time.Second)
		elapsed := time.Since(f.epoch).Nanoseconds()
		trace.Logf(context.Background(), "pacing.anchor", "case=process elapsed_ns=%d", elapsed)
		if f.writeMu != nil {
			f.writeMu.Lock()
			defer f.writeMu.Unlock()
		}
		file, err := os.Create(filepath.Join(f.out, "anomaly-runtime.trace"))
		var n int64
		if err == nil {
			n, err = f.recorder.WriteTo(&pacingLimitWriter{writer: file, remaining: 16 << 20})
			file.Close()
		}
		message := ""
		if err != nil {
			message = err.Error()
		}
		metadata["snapshot_after_seconds"], metadata["runtime_target_bytes"], metadata["hard_file_limit_bytes"] = 1, 16<<20, 16<<20
		metadata["bytes"], metadata["error"] = n, message
		data, _ := json.Marshal(metadata)
		_ = os.WriteFile(filepath.Join(f.out, "anomaly.json"), data, 0600)
	}()
}
func (r *pacingRecorder) save(path string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	data, err := json.Marshal(struct {
		Epoch   time.Time      `json:"epoch"`
		Dropped int            `json:"dropped"`
		Limit   int            `json:"limit,omitempty"`
		Records []pacingRecord `json:"records"`
	}{r.epoch, r.dropped, r.limit, r.records})
	if err != nil {
		return err
	}
	return os.WriteFile(path, data, 0600)
}

type pacingSource struct {
	soakSource
	recorder *pacingRecorder
	ctx      context.Context
	delay    bool
	caseID   string
}

func (s *pacingSource) Read(p []byte) (int, error) {
	offset := s.read
	start := time.Now()
	if s.delay && offset == 32000 {
		timer := time.NewTimer(75 * time.Millisecond)
		select {
		case <-timer.C:
		case <-s.ctx.Done():
			timer.Stop()
			return 0, s.ctx.Err()
		}
	}
	n, err := s.soakSource.Read(p)
	end := time.Now()
	s.recorder.observe(streamtrace.Event{Kind: "diag.source_read", At: end, StartedAt: start, Offset: uint64(offset), Bytes: n, Failed: err != nil && err != io.EOF})
	if trace.IsEnabled() {
		trace.Logf(s.ctx, "pacing.read", "case=%s offset=%d start_ns=%d end_ns=%d", s.caseID, offset, s.recorder.ns(start), s.recorder.ns(end))
	}
	return n, err
}

type pacingStatus struct {
	Snapshot gateway.GatewaySnapshot `json:"snapshot"`
	Leases   int                     `json:"leases"`
	Archived int                     `json:"archived_rpcs"`
	Retained int                     `json:"retained_rpcs"`
}
type pacingGateway struct {
	server      *httptest.Server
	g           *gateway.Gateway
	pool        *workerpool.CapacityRoundRobin
	stopHarvest context.CancelFunc
	harvestDone chan error
	stop        chan struct{}
	stopOnce    sync.Once
	traceMu     sync.Mutex
	traceFile   *os.File
	out         string
	clients     []*gatewayObservedClient
}

func newPacingGateway(t *testing.T, ctx context.Context, addresses []string, out string, streams int) *pacingGateway {
	t.Helper()
	var clients []*gatewayObservedClient
	var capacities []workerpool.WorkerCapacity
	for i, address := range addresses {
		c := &gatewayObservedClient{client: sharedClient(t, address), commandLinks: os.Getenv("TIDE_ISOLATION_LINK_COMMANDS") == "1"}
		clients = append(clients, c)
		capacities = append(capacities, workerpool.WorkerCapacity{Worker: workerpool.Worker{ID: fmt.Sprint(i), Client: c}, Limit: streams})
	}
	pool, err := workerpool.NewCapacityRoundRobin(capacities)
	if err != nil {
		t.Fatal(err)
	}
	registry := telemetry.NewRegistry()
	g, err := gateway.NewWithAllocator(ctx, pool, gateway.Config{MaxSessions: len(addresses) * streams, Metrics: gateway.NewMetrics(registry), V2: &gateway.V2Config{}})
	if err != nil {
		t.Fatal(err)
	}
	hctx, cancel := context.WithCancel(context.Background())
	p := &pacingGateway{g: g, pool: pool, stopHarvest: cancel, harvestDone: make(chan error, 1), stop: make(chan struct{}), out: out, clients: clients}
	go func() { p.harvestDone <- harvestSoakRPCs(hctx, filepath.Join(out, "rpc.jsonl"), clients) }()
	mux := http.NewServeMux()
	mux.HandleFunc("/v2/asr", g.ServeV2HTTP)
	mux.Handle("/metrics", promhttp.HandlerFor(registry, promhttp.HandlerOpts{}))
	mux.HandleFunc("/control", func(w http.ResponseWriter, r *http.Request) {
		op := r.URL.Query().Get("op")
		status := pacingStatus{Snapshot: g.Snapshot()}
		for _, c := range clients {
			c.mu.Lock()
			status.Archived += c.archived
			status.Retained += len(c.calls)
			c.mu.Unlock()
		}
		switch op {
		case "probe":
			var leases []*workerpool.WorkerLease
			for range len(addresses) * streams {
				l, e := pool.TryAcquire()
				if e != nil {
					break
				}
				leases = append(leases, l)
			}
			status.Leases = len(leases)
			for _, l := range leases {
				l.Release()
			}
		case "stop":
			p.stopOnce.Do(func() { close(p.stop) })
		case "trace-start":
			p.traceMu.Lock()
			defer p.traceMu.Unlock()
			if p.traceFile != nil {
				http.Error(w, "trace active", 409)
				return
			}
			f, e := os.Create(filepath.Join(out, "gateway-runtime.trace"))
			if e == nil {
				e = trace.Start(f)
			}
			if e != nil {
				if f != nil {
					f.Close()
				}
				http.Error(w, e.Error(), 500)
				return
			}
			p.traceFile = f
			trace.Logf(context.Background(), "pacing.epoch", "unix_ns=%d", time.Now().UnixNano())
		case "trace-stop":
			p.stopTrace()
		}
		_ = json.NewEncoder(w).Encode(status)
	})
	p.server = httptest.NewServer(mux)
	writeGatewayJSON(t, filepath.Join(out, "ready.json"), map[string]any{"url": p.server.URL, "pid": os.Getpid(), "streams_per_worker": streams, "max_sessions": len(addresses) * streams})
	return p
}
func (p *pacingGateway) stopTrace() {
	p.traceMu.Lock()
	defer p.traceMu.Unlock()
	if p.traceFile != nil {
		trace.Stop()
		p.traceFile.Close()
		p.traceFile = nil
	}
}
func (p *pacingGateway) close(t *testing.T) {
	t.Helper()
	p.g.StopAccepting()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if e := p.g.Wait(ctx); e != nil {
		t.Error(e)
	}
	p.stopTrace()
	p.stopHarvest()
	if e := <-p.harvestDone; e != nil {
		t.Error(e)
	}
	var archived, retained int
	for _, c := range p.clients {
		c.mu.Lock()
		archived += c.archived
		retained += len(c.calls)
		c.mu.Unlock()
	}
	writeGatewayJSON(t, filepath.Join(p.out, "completion.json"), map[string]any{"archived_rpcs": archived, "retained_traces": retained, "active": p.g.Snapshot().ActiveSessions})
	p.server.Close()
}
func pacingControl(url, op string) (pacingStatus, error) {
	client := &http.Client{Timeout: 20 * time.Second}
	response, err := client.Get(url + "/control?op=" + op)
	if err != nil {
		return pacingStatus{}, err
	}
	defer response.Body.Close()
	if response.StatusCode != 200 {
		return pacingStatus{}, fmt.Errorf("control HTTP %d", response.StatusCode)
	}
	var status pacingStatus
	err = json.NewDecoder(response.Body).Decode(&status)
	return status, err
}

func TestPacingGatewayProcess(t *testing.T) {
	out := os.Getenv("TIDE_PACING_GATEWAY_OUTPUT")
	if out == "" {
		t.Skip("external diagnostic Gateway")
	}
	if err := os.Mkdir(out, 0700); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(os.Getenv("TIDE_SOAK_PLAN"))
	if err != nil {
		t.Fatal(err)
	}
	var plan soakPlan
	if err := json.Unmarshal(data, &plan); err != nil {
		t.Fatal(err)
	}
	streams, err := plan.streamLimit()
	if err != nil {
		t.Fatal(err)
	}
	p := newPacingGateway(t, t.Context(), strings.Split(os.Getenv("TIDE_PACING_WORKERS"), ","), out, streams)
	defer p.close(t)
	select {
	case <-p.stop:
	case <-t.Context().Done():
		t.Fatal(t.Context().Err())
	}
}

// samplePacing records process-local resource series and preserves the HTTP
// snapshot of actual Gateway state. Split adds a distinct Gateway target.
func samplePacing(ctx context.Context, out string, targets map[string]string, gateURL string, abort context.CancelFunc, guard *atomic.Bool) error {
	file, e := os.Create(filepath.Join(out, "samples.jsonl"))
	if e != nil {
		return e
	}
	defer file.Close()
	enc := json.NewEncoder(file)
	epoch := time.Now()
	client := &http.Client{Timeout: time.Second}
	tick := time.NewTicker(500 * time.Millisecond)
	defer tick.Stop()
	for seq := 0; ; seq++ {
		row := loadSample{ElapsedNS: time.Since(epoch).Nanoseconds(), WallNS: time.Now().UnixNano()}
		status, e := pacingControl(gateURL, "status")
		if e != nil {
			return e
		}
		row.Gateway = status.Snapshot
		var rss float64
		names := make([]string, 0, len(targets))
		for name := range targets {
			names = append(names, name)
		}
		sort.Strings(names)
		for _, name := range names {
			url, ok := targets[name]
			if !ok {
				continue
			}
			s := loadScrape{Target: name, AtNS: time.Since(epoch).Nanoseconds(), File: fmt.Sprintf("%04d-%s.prom", seq, name)}
			response, err := client.Get(url)
			if err == nil {
				var data []byte
				data, err = io.ReadAll(io.LimitReader(response.Body, 4<<20))
				response.Body.Close()
				if err == nil && response.StatusCode != 200 {
					err = fmt.Errorf("HTTP %d", response.StatusCode)
				}
				if err == nil {
					err = os.WriteFile(filepath.Join(out, s.File), data, 0600)
					if strings.HasPrefix(name, "worker-") {
						if v, ok := loadMetric(data, "process_resident_memory_bytes"); ok {
							rss += v
						}
					}
				}
			}
			if err != nil {
				s.Error = err.Error()
			}
			row.Scrapes = append(row.Scrapes, s)
		}
		row.SpanNS = time.Since(epoch).Nanoseconds() - row.ElapsedNS
		if e := enc.Encode(row); e != nil {
			return e
		}
		if rss > 8<<30 {
			guard.Store(true)
			abort()
		}
		select {
		case <-tick.C:
		case <-ctx.Done():
			return nil
		}
	}
}

func runPacingPhase(ctx context.Context, out, url string, base []byte, phase soakPhase, planned, epoch time.Time, inject bool, flight *pacingFlight) error {
	var wg sync.WaitGroup
	errs := make(chan error, len(phase.Jobs))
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
			rec := &pacingRecorder{epoch: epoch}
			jobCtx, cancel := context.WithTimeout(ctx, time.Duration(job.Seconds+30)*time.Second)
			defer cancel()
			if trace.IsEnabled() {
				var task *trace.Task
				jobCtx, task = trace.NewTask(jobCtx, "pacing/"+job.ID)
				defer task.End()
				elapsed := time.Since(epoch).Nanoseconds()
				trace.Logf(jobCtx, "pacing.anchor", "case=%s elapsed_ns=%d", job.ID, elapsed)
			}
			logCtx := jobCtx
			jobCtx = streamtrace.WithObserver(jobCtx, func(e streamtrace.Event) {
				rec.observe(e)
				if phase.Realtime {
					flight.trigger(job.ID, e, rec)
				}
				if trace.IsEnabled() && e.Kind == "client.audio_write" {
					trace.Logf(logCtx, "pacing.write", "case=%s offset=%d start_ns=%d end_ns=%d", job.ID, e.Offset, rec.ns(e.StartedAt), rec.ns(e.At))
				}
			})
			source := &pacingSource{soakSource: soakSource{loadReadSource: loadReadSource{reader: bytes.NewReader(soakPCM(base, job.Seconds))}}, recorder: rec, ctx: jobCtx, caseID: job.ID, delay: inject && job.ID == "pilot-000"}
			client, e := wsclient.NewV2(wsclient.V2Config{URL: url, Realtime: phase.Realtime, MaxReplayBytes: 1 << 20, MaxReplayChunks: 256, ObserveResultLatencies: true, OnResult: func(_ context.Context, r wsprotocol.SequencedResultMessage, _ time.Time) error {
				if len(row.Messages) >= 4096 {
					return fmt.Errorf("observation overflow")
				}
				row.Messages = append(row.Messages, r)
				return nil
			}})
			row.StartLagSeconds = time.Since(at).Seconds()
			if e == nil {
				row.Result, e = client.Run(jobCtx, source)
			}
			row.FinishedAt = time.Now()
			row.SourceBytes = source.read
			row.SourceCloses = source.closes.Load()
			row.ReadGapSeconds = source.MaxGap.Seconds()
			if e != nil {
				row.Error = e.Error()
			}
			if !row.Result.Timings.EndWriteStartedAt.IsZero() && !row.Result.Timings.CompletedAt.IsZero() {
				v := row.Result.Timings.CompletedAt.Sub(row.Result.Timings.EndWriteStartedAt).Seconds()
				row.EndToCompletedSeconds = &v
			}
			data, e := json.MarshalIndent(row, "", "  ")
			if e == nil {
				e = os.WriteFile(filepath.Join(out, "cases", job.ID+".json"), append(data, '\n'), 0600)
			}
			if e == nil {
				e = rec.save(filepath.Join(out, "timeline", job.ID+".json"))
			}
			if e != nil {
				errs <- e
			}
		}()
	}
	wg.Wait()
	close(errs)
	for e := range errs {
		return e
	}
	return nil
}

func TestRealPacingDiagnostic(t *testing.T) {
	out := os.Getenv("TIDE_PACING_OUTPUT")
	if out == "" {
		t.Skip("explicit pacing topology diagnostic")
	}
	if e := os.Mkdir(out, 0700); e != nil {
		t.Fatal(e)
	}
	data, e := os.ReadFile(os.Getenv("TIDE_SOAK_PLAN"))
	if e != nil {
		t.Fatal(e)
	}
	var plan soakPlan
	if e = json.Unmarshal(data, &plan); e != nil {
		t.Fatal(e)
	}
	streams, e := plan.streamLimit()
	if e != nil {
		t.Fatal(e)
	}
	count, e := plan.workerLimit()
	if e != nil {
		t.Fatal(e)
	}
	base, e := os.ReadFile(os.Getenv("TIDE_SOAK_PCM"))
	if e != nil || len(base) != 640000 {
		t.Fatal(e)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 900*time.Second)
	defer cancel()
	var workers []*realWorkerProcess
	var workerMeta []map[string]any
	var addresses []string
	targets := map[string]string{}
	for i := 0; i < count; i++ {
		dir := filepath.Join(out, fmt.Sprintf("worker-%02d", i))
		if e := os.Mkdir(dir, 0700); e != nil {
			t.Fatal(e)
		}
		p := startRealWorkerProcess(t, os.Getenv("TIDE_SHERPA_WORKER_BIN"), os.Getenv("TIDE_SHERPA_MODEL_DIR"), dir, "-model-lifecycle=shared", fmt.Sprintf("-max-sessions=%d", streams), "-threads=2", "-fuse-accept-ready=false", "-max-audio-bytes=3840000", "-segment-audio-bytes=640000", "-result-input-anchors", "-metrics-listen=127.0.0.1:0")
		workers = append(workers, p)
		workerMeta = append(workerMeta, map[string]any{"pid": p.cmd.Process.Pid, "address": p.address})
		addresses = append(addresses, p.address)
		targets[fmt.Sprintf("worker-%02d", i)] = sharedMetricsURL(t, dir)
	}
	writeGatewayJSON(t, filepath.Join(out, "workers-meta.json"), workerMeta)
	gatewayDir := filepath.Join(out, "gateway")
	split := os.Getenv("TIDE_PACING_SPLIT") == "1"
	gateURL := ""
	var local *pacingGateway
	var child *exec.Cmd
	var waited chan struct{}
	var childErr error
	var closeLocal sync.Once
	if split {
		exe, e := os.Executable()
		if e != nil {
			t.Fatal(e)
		}
		child = exec.CommandContext(ctx, exe, "-test.run=^TestPacingGatewayProcess$", "-test.v", "-test.timeout=18m")
		child.Env = append(os.Environ(), "TIDE_PACING_GATEWAY_OUTPUT="+gatewayDir, "TIDE_PACING_WORKERS="+strings.Join(addresses, ","))
		f, e := os.Create(filepath.Join(out, "gateway.log"))
		if e != nil {
			t.Fatal(e)
		}
		defer f.Close()
		child.Stdout = f
		child.Stderr = f
		if e := child.Start(); e != nil {
			t.Fatal(e)
		}
		waited = make(chan struct{})
		go func() { childErr = child.Wait(); close(waited) }()
		defer func() {
			select {
			case <-waited:
			default:
				child.Process.Kill()
				<-waited
			}
		}()
		deadline := time.Now().Add(10 * time.Second)
		for {
			data, e := os.ReadFile(filepath.Join(gatewayDir, "ready.json"))
			if e == nil {
				var ready struct {
					URL string `json:"url"`
				}
				if json.Unmarshal(data, &ready) == nil && ready.URL != "" {
					gateURL = ready.URL
					break
				}
			}
			if time.Now().After(deadline) {
				t.Fatal("Gateway did not start")
			}
			time.Sleep(10 * time.Millisecond)
		}
	} else {
		if e := os.Mkdir(gatewayDir, 0700); e != nil {
			t.Fatal(e)
		}
		local = newPacingGateway(t, ctx, addresses, gatewayDir, streams)
		defer closeLocal.Do(func() { local.close(t) })
		gateURL = local.server.URL
	}
	if split {
		targets["gateway"] = gateURL + "/metrics"
		m, e := telemetry.Listen("127.0.0.1:0", telemetry.NewRegistry())
		if e != nil {
			t.Fatal(e)
		}
		defer m.Close()
		targets["driver"] = "http://" + m.Addr + "/metrics"
	} else {
		targets["driver"] = gateURL + "/metrics"
	}
	for _, name := range []string{"metrics", "cases", "timeline"} {
		if e := os.Mkdir(filepath.Join(out, name), 0700); e != nil {
			t.Fatal(e)
		}
	}
	sampleCtx, stopSample := context.WithCancel(context.Background())
	sampleDone := make(chan error, 1)
	var guard atomic.Bool
	go func() {
		sampleDone <- samplePacing(sampleCtx, filepath.Join(out, "metrics"), targets, gateURL, cancel, &guard)
	}()
	var stopOnce sync.Once
	finish := func() {
		stopOnce.Do(func() {
			stopSample()
			if e := <-sampleDone; e != nil {
				t.Error(e)
			}
		})
	}
	defer finish()
	epoch := time.Now()
	var flight *pacingFlight
	if os.Getenv("TIDE_PACING_FLIGHT") == "1" {
		f := trace.NewFlightRecorder(trace.FlightRecorderConfig{MinAge: 5 * time.Second, MaxBytes: 16 << 20})
		if e := f.Start(); e != nil {
			t.Fatal(e)
		}
		flight = &pacingFlight{recorder: f, out: out, epoch: epoch}
		defer func() { flight.tasks.Wait(); f.Stop() }()
	}
	if os.Getenv("TIDE_PACING_HEARTBEATS") == "1" {
		stop := startPacingHeartbeats(t, ctx, out, epoch)
		defer stop()
	}
	writeGatewayJSON(t, filepath.Join(out, "client-meta.json"), map[string]any{"pid": os.Getpid(), "epoch": epoch, "split": split})
	var records []map[string]any
	for _, phase := range plan.Phases {
		t.Log("starting", phase.Name)
		recordRuntime := phase.Name == "probe" || phase.Name == "pilot"
		var rt *os.File
		if recordRuntime {
			rt, e = os.Create(filepath.Join(out, phase.Name+"-runtime.trace"))
			if e != nil {
				t.Fatal(e)
			}
			if e = trace.Start(rt); e != nil {
				t.Fatal(e)
			}
			trace.Logf(ctx, "pacing.epoch", "unix_ns=%d", epoch.UnixNano())
			if split {
				if _, e = pacingControl(gateURL, "trace-start"); e != nil {
					t.Fatal(e)
				}
			}
		}
		planned := time.Now().Add(time.Second)
		if e := runPacingPhase(ctx, out, "ws"+strings.TrimPrefix(gateURL, "http")+"/v2/asr", base, phase, planned, epoch, os.Getenv("TIDE_PACING_INJECT") == "1", flight); e != nil {
			t.Fatal(e)
		}
		finished := time.Now()
		deadline := time.Now().Add(12 * time.Second)
		for {
			status, e := pacingControl(gateURL, "status")
			if e != nil {
				t.Fatal(e)
			}
			if status.Snapshot.ActiveSessions == 0 {
				break
			}
			if time.Now().After(deadline) {
				t.Fatal("cleanup expired")
			}
			time.Sleep(5 * time.Millisecond)
		}
		idleStarted := time.Now()
		timer := time.NewTimer(time.Duration(plan.IdleSeconds) * time.Second)
		select {
		case <-timer.C:
		case <-ctx.Done():
		}
		timer.Stop()
		status, e := pacingControl(gateURL, "probe")
		if e != nil {
			t.Fatal(e)
		}
		records = append(records, map[string]any{"name": phase.Name, "realtime": phase.Realtime, "planned_at": planned, "finished_at": finished, "idle_started_at": idleStarted, "idle_finished_at": time.Now(), "cleanup_error": "", "returned_leases": status.Leases, "active_after_idle": status.Snapshot.ActiveSessions, "memory_guard": guard.Load()})
		writeGatewayJSON(t, filepath.Join(out, "phases.json"), records)
		if recordRuntime {
			if split {
				if _, e := pacingControl(gateURL, "trace-stop"); e != nil {
					t.Fatal(e)
				}
			}
			trace.Stop()
			rt.Close()
		}
	}
	finish()
	if split {
		if _, e := pacingControl(gateURL, "stop"); e != nil {
			t.Fatal(e)
		}
		select {
		case <-waited:
			if childErr != nil {
				t.Fatal(childErr)
			}
		case <-time.After(20 * time.Second):
			t.Fatal("Gateway exit timeout")
		}
	} else {
		closeLocal.Do(func() { local.close(t) })
	}
	for _, p := range workers {
		p.stop(t)
	}
	// All RPC evidence is owned by the Gateway process and has been flushed.
	data, e = os.ReadFile(filepath.Join(gatewayDir, "rpc.jsonl"))
	if e != nil {
		t.Fatal(e)
	}
	if e = os.WriteFile(filepath.Join(out, "rpc.jsonl"), data, 0600); e != nil {
		t.Fatal(e)
	}
	data, e = os.ReadFile(filepath.Join(gatewayDir, "completion.json"))
	if e != nil {
		t.Fatal(e)
	}
	var completion map[string]any
	if e = json.Unmarshal(data, &completion); e != nil {
		t.Fatal(e)
	}
	completion["worker_processes"] = 2
	completion["memory_guard"] = guard.Load()
	writeGatewayJSON(t, filepath.Join(out, "completion.json"), completion)
}

func TestPacingRecorderBoundAndClocks(t *testing.T) {
	epoch := time.Now()
	r := &pacingRecorder{epoch: epoch}
	for i := 0; i < 8193; i++ {
		r.observe(streamtrace.Event{Kind: "client.audio_write", At: epoch.Add(3 * time.Millisecond), StartedAt: epoch.Add(time.Millisecond), Offset: 3200, Bytes: 3200})
	}
	if len(r.records) != 8192 || r.dropped != 1 || r.records[0].StartNS != 1000000 || r.records[0].AtNS != 3000000 {
		t.Fatal("invalid bound or process clock")
	}
}

func TestPacingFlightWriterCap(t *testing.T) {
	var dst bytes.Buffer
	w := &pacingLimitWriter{writer: &dst, remaining: 4}
	if n, err := w.Write([]byte("abc")); err != nil || n != 3 {
		t.Fatal(n, err)
	}
	if n, err := w.Write([]byte("de")); err == nil || n != 0 || dst.String() != "abc" {
		t.Fatal("limit failed", n, err)
	}
	if n, err := w.Write([]byte("d")); err != nil || n != 1 || dst.String() != "abcd" {
		t.Fatal(n, err)
	}
}

func TestPacingGatewayControlLifecycle(t *testing.T) {
	for _, streams := range []int{3, 4} {
		t.Run(fmt.Sprint(streams), func(t *testing.T) {
			testPacingGatewayControlLifecycle(t, streams)
		})
	}
}

func testPacingGatewayControlLifecycle(t *testing.T, streams int) {
	out := t.TempDir()
	p := newPacingGateway(t, t.Context(), []string{"127.0.0.1:1", "127.0.0.1:2"}, out, streams)
	status, err := pacingControl(p.server.URL, "probe")
	if err != nil || status.Leases != 2*streams || status.Snapshot.ActiveSessions != 0 {
		t.Fatal(status, err)
	}
	data, err := os.ReadFile(filepath.Join(out, "ready.json"))
	if err != nil {
		t.Fatal(err)
	}
	var ready struct {
		Streams int `json:"streams_per_worker"`
		Total   int `json:"max_sessions"`
	}
	if err := json.Unmarshal(data, &ready); err != nil || ready.Streams != streams || ready.Total != 2*streams {
		t.Fatal(string(data), err)
	}
	p.close(t)
	data, err = os.ReadFile(filepath.Join(out, "completion.json"))
	if err != nil {
		t.Fatal(err)
	}
	var c struct {
		Archived int `json:"archived_rpcs"`
		Retained int `json:"retained_traces"`
		Active   int `json:"active"`
	}
	if json.Unmarshal(data, &c) != nil || c.Archived != 0 || c.Retained != 0 || c.Active != 0 {
		t.Fatal(string(data))
	}
}

func TestSoakStreamLimit(t *testing.T) {
	for configured, want := range map[int]int{0: 4, 3: 3, 4: 4} {
		got, err := (soakPlan{StreamsPerWorker: configured}).streamLimit()
		if err != nil || got != want {
			t.Fatal(configured, got, err)
		}
	}
	for _, configured := range []int{-1, 5} {
		if _, err := (soakPlan{StreamsPerWorker: configured}).streamLimit(); err == nil {
			t.Fatal("accepted invalid diagnostic limit", configured)
		}
	}
}

// Historical plans keep two Workers; explicit capacity plans remain bounded.
func TestSoakWorkerCountBounds(t *testing.T) {
	for _, n := range []int{0, 1, 2, 16} {
		got, err := (soakPlan{WorkerCount: n}).workerLimit()
		want := n
		if n == 0 {
			want = 2
		}
		if err != nil || got != want {
			t.Fatalf("count=%d got=%d err=%v", n, got, err)
		}
	}
	for _, n := range []int{-1, 17} {
		if _, err := (soakPlan{WorkerCount: n}).workerLimit(); err == nil {
			t.Fatal("unbounded Worker count")
		}
	}
}
