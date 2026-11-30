package main

// Opt-in, bounded loaded-failover fixture. Production decisions are unchanged.
import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/secacy/tide-artisan/internal/gateway"
	"github.com/secacy/tide-artisan/internal/streamtrace"
	"github.com/secacy/tide-artisan/internal/telemetry"
	"github.com/secacy/tide-artisan/internal/workerpool"
	"github.com/secacy/tide-artisan/internal/wsclient"
	"github.com/secacy/tide-artisan/internal/wsprotocol"
	asrv1 "github.com/secacy/tide-artisan/proto/tide/asr/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

type loadedPlan struct {
	Evaluation      *evaluationSettings `json:"evaluation,omitempty"`
	Overlap         string              `json:"overlap,omitempty"` // Empty preserves old plans; natural or controlled for resume coverage.
	Name            string              `json:"name"`
	Workers         int                 `json:"workers"`
	Enabled         bool                `json:"enabled"`
	Window          string              `json:"window"`
	Fault           string              `json:"fault"`
	ObserveCommands bool                `json:"observe_commands,omitempty"` // Explicit bounded command-linked Worker fixture.
	ObservePacing   bool                `json:"observe_pacing,omitempty"`   // Records all planned phases; does not select the one-wave diagnostic.
	Diagnostic      bool                `json:"diagnostic,omitempty"`
	ResourceMode    string              `json:"resource_mode,omitempty"`
}
type loadedGateConfig struct {
	Addresses []string   `json:"addresses"`
	Profile   string     `json:"profile"`
	Plan      loadedPlan `json:"plan"`
	FirstSHA  []string   `json:"first_sha"`
}
type loadedBinding struct {
	DiagnosticID string `json:"diagnostic_id,omitempty"`
	Worker       int    `json:"worker"`
	RPC          int    `json:"rpc"`
	Phase        string `json:"phase"`
	Variant      int    `json:"variant"`
	Ready        bool   `json:"ready"`
	Sent         uint64 `json:"sent"`
	Base         uint64 `json:"base"`
	Terminal     bool   `json:"terminal"`
}
type loadedGate struct {
	Offset         uint64 `json:"offset,omitempty"`
	Worker         int    `json:"worker"`
	RPC            int    `json:"rpc"`
	Kind           string `json:"kind"`
	BeginNS, EndNS int64
	Error          string `json:"error,omitempty"`
}
type loadedStatus struct {
	Evaluation *evaluationObservation `json:"evaluation,omitempty"`
	Overlap    *overlapGateSnapshot   `json:"overlap,omitempty"`
	failoverGateStatus
	Bindings []loadedBinding `json:"bindings"`
	Gate     *loadedGate     `json:"gate,omitempty"`
	Dropped  int             `json:"dropped"`
}
type loadedObserver struct {
	evaluation   *evaluationSettings
	overlap      *overlapGate
	mu           sync.Mutex
	phase        string
	bindings     map[string]*loadedBinding
	firstSHA     []string
	gate         *loadedGate
	gateRelease  chan struct{}
	gateReleased bool
	window       string
	log          *failoverRPCLog
}

func bindingKey(w, r int) string { return fmt.Sprintf("%d/%d", w, r) }
func (o *loadedObserver) snapshot() ([]loadedBinding, *loadedGate) {
	o.mu.Lock()
	defer o.mu.Unlock()
	var bs []loadedBinding
	for _, b := range o.bindings {
		bs = append(bs, *b)
	}
	sort.Slice(bs, func(i, j int) bool {
		if bs[i].Worker == bs[j].Worker {
			return bs[i].RPC < bs[j].RPC
		}
		return bs[i].Worker < bs[j].Worker
	})
	var g *loadedGate
	if o.gate != nil {
		v := *o.gate
		g = &v
	}
	return bs, g
}
func (o *loadedObserver) before(ctx context.Context, w, r int, kind string, offset uint64) {
	o.mu.Lock()
	b := o.bindings[bindingKey(w, r)]
	hit := b.Phase == "formal" && b.Variant == 0 && w == 0 && o.gate == nil && ((o.window == "boundary" && kind == "audio" && offset == func() uint64 {
		if o.evaluation != nil {
			return uint64(197+int(o.evaluation.Fraction*3)) * 3200
		}
		return 636800
	}()) || (o.window == "end" && kind == "close"))
	if !hit {
		o.mu.Unlock()
		return
	}
	o.gate = &loadedGate{Kind: o.window, BeginNS: time.Since(o.log.epoch).Nanoseconds(), Offset: offset, Worker: w, RPC: r}
	o.gateRelease = make(chan struct{})
	release := o.gateRelease
	o.mu.Unlock()
	timer := time.NewTimer(50 * time.Millisecond)
	defer timer.Stop()
	var err string
	select {
	case <-release:
	case <-timer.C:
		err = "injection gate exceeded 50ms"
	case <-ctx.Done():
		err = ctx.Err().Error()
	}
	o.mu.Lock()
	o.gate.EndNS = time.Since(o.log.epoch).Nanoseconds()
	o.gate.Error = err
	o.mu.Unlock()
}

type loadedObservedClient struct {
	asrv1.ASRServiceClient
	worker       int
	commandLinks bool
	calls        atomic.Int32
	obs          *loadedObserver
}

func (c *loadedObservedClient) StreamingRecognize(ctx context.Context, opts ...grpc.CallOption) (asrv1.ASRService_StreamingRecognizeClient, error) {
	id := int(c.calls.Add(1))
	streamtrace.Emit(ctx, streamtrace.Event{Kind: "replay.rpc_bound", WorkerID: fmt.Sprint(c.worker), RPC: uint64(id)})
	if c.commandLinks {
		ctx = metadata.AppendToOutgoingContext(ctx, "tide-chain-id", fmt.Sprintf("rpc-%03d", id))
	}
	o := c.obs
	o.mu.Lock()
	diagnosticID := ""
	if c.commandLinks {
		diagnosticID = fmt.Sprintf("rpc-%03d", id)
	}
	o.bindings[bindingKey(c.worker, id)] = &loadedBinding{Worker: c.worker, RPC: id, Phase: o.phase, Variant: -1, DiagnosticID: diagnosticID}
	controlled := o.overlap.register(c.worker, id, o.phase)
	o.mu.Unlock()
	o.log.add(failoverRPCEvent{Worker: c.worker, RPC: id, Kind: "open"})
	s, e := c.ASRServiceClient.StreamingRecognize(ctx, opts...)
	if e != nil {
		return nil, e
	}
	return &loadedObservedStream{failoverObservedStream: failoverObservedStream{ASRService_StreamingRecognizeClient: s, worker: c.worker, rpc: id, log: o.log}, obs: o, ctx: ctx, controlled: controlled}, nil
}

type loadedObservedStream struct {
	controlled bool
	failoverObservedStream
	obs *loadedObserver
	ctx context.Context
}

func (s *loadedObservedStream) Send(r *asrv1.StreamingRecognizeRequest) error {
	o := s.obs
	o.mu.Lock()
	b := o.bindings[bindingKey(s.worker, s.rpc)]
	if r.Start != nil {
		b.Base = r.Start.BaseOffset
	}
	if len(r.Data) > 0 && b.Variant < 0 {
		h := fmt.Sprintf("%x", sha256.Sum256(r.Data))
		for i, v := range o.firstSHA {
			if h == v {
				b.Variant = i
				break
			}
		}
	}
	o.mu.Unlock()
	if len(r.Data) > 0 {
		o.before(s.ctx, s.worker, s.rpc, "audio", s.offset)
	}
	e := s.failoverObservedStream.Send(r)
	if e == nil && len(r.Data) > 0 {
		o.mu.Lock()
		b.Sent = s.offset
		o.mu.Unlock()
	}
	return e
}
func (s *loadedObservedStream) Recv() (*asrv1.StreamingRecognizeResponse, error) {
	r, e := s.failoverObservedStream.Recv()
	o := s.obs
	o.mu.Lock()
	b := o.bindings[bindingKey(s.worker, s.rpc)]
	if e != nil {
		b.Terminal = true
	}
	if r != nil && (r.Ready != nil || r.SegmentId != "") {
		b.Ready = true
	}
	o.mu.Unlock()
	if e == nil && r.GetReady() != nil && s.controlled {
		if err := o.overlap.wait(s.ctx, s.worker, s.rpc, o.log.epoch); err != nil {
			return nil, err
		}
	}
	return r, e
}
func (s *loadedObservedStream) CloseSend() error {
	s.obs.before(s.ctx, s.worker, s.rpc, "close", s.offset)
	return s.failoverObservedStream.CloseSend()
}

func TestLoadedFailoverGatewayChild(t *testing.T) {
	out := os.Getenv("TIDE_LOADED_GATE_CHILD")
	if out == "" {
		t.Skip("explicit loaded Gateway child")
	}
	var cfg loadedGateConfig
	raw, e := os.ReadFile(filepath.Join(out, "config.json"))
	if e != nil {
		t.Fatal(e)
	}
	if e = json.Unmarshal(raw, &cfg); e != nil {
		t.Fatal(e)
	}
	l := &failoverRPCLog{epoch: time.Now(), Limit: 65536, MaxBytes: 64 << 20}
	o := &loadedObserver{bindings: map[string]*loadedBinding{}, firstSHA: cfg.FirstSHA, window: cfg.Plan.Window, log: l, evaluation: cfg.Plan.Evaluation}
	if cfg.Plan.Overlap == "controlled" {
		o.overlap = &overlapGate{}
	}
	var entries []workerpool.WorkerCapacity
	for i, a := range cfg.Addresses {
		entries = append(entries, workerpool.WorkerCapacity{Worker: workerpool.Worker{ID: fmt.Sprint(i), Client: &loadedObservedClient{ASRServiceClient: sharedClient(t, a), worker: i, obs: o, commandLinks: cfg.Plan.ObserveCommands}}, Limit: 2})
	}
	pool, e := workerpool.NewFailoverPool(entries)
	if e != nil {
		t.Fatal(e)
	}
	reg := telemetry.NewRegistry()
	gc := gateway.Config{MaxSessions: cfg.Plan.evaluationSessions(), Metrics: gateway.NewMetrics(reg), V2: &gateway.V2Config{}}
	var observed *evaluationTrace
	gatewayCtx := t.Context()
	if cfg.Plan.Evaluation != nil {
		observed = &evaluationTrace{epoch: l.epoch}
		gatewayCtx = streamtrace.WithObserver(gatewayCtx, observed.observe)
	}
	var g *gateway.Gateway
	if cfg.Plan.Enabled {
		g, e = gateway.NewWithFailover(gatewayCtx, pool, gc, gateway.FailoverConfig{Profile: cfg.Profile, SegmentBytes: 640000, MaxAudioBytes: 19200000})
	} else {
		g, e = gateway.NewWithAllocator(t.Context(), pool, gc)
	}
	if e != nil {
		t.Fatal(e)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/v2/asr", g.ServeV2HTTP)
	mux.Handle("/metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))
	stop := make(chan struct{})
	var once sync.Once
	mux.HandleFunc("/control", func(w http.ResponseWriter, r *http.Request) {
		row := loadedStatus{failoverGateStatus: failoverGateStatus{Gateway: g.Snapshot(), Failover: g.FailoverSnapshot()}}
		switch r.URL.Query().Get("op") {
		case "overlap-arm":
			o.overlap.arm(o.log.epoch)
		case "overlap-release":
			o.overlap.allow(o.log.epoch)
		case "phase":
			o.mu.Lock()
			o.phase = r.URL.Query().Get("value")
			o.mu.Unlock()
		case "release":
			o.mu.Lock()
			if o.gateRelease != nil && !o.gateReleased {
				o.gateReleased = true
				close(o.gateRelease)
			}
			o.mu.Unlock()
		case "quarantine":
			pool.Quarantine("0")
		case "probe":
			var ls []*workerpool.WorkerLease
			for range 2 * len(entries) {
				v, err := pool.TryAcquire()
				if err != nil {
					break
				}
				ls = append(ls, v)
			}
			row.Leases = len(ls)
			for _, v := range ls {
				v.Release()
			}
		case "stop":
			once.Do(func() { close(stop) })
		}
		row.Bindings, row.Gate = o.snapshot()
		row.Overlap = o.overlap.snapshot()
		row.Evaluation = observed.snapshot()
		l.mu.Lock()
		row.Dropped = l.Dropped
		l.mu.Unlock()
		_ = json.NewEncoder(w).Encode(row)
	})
	server := httptest.NewServer(mux)
	defer server.Close()
	writeGatewayJSON(t, filepath.Join(out, "ready.json"), map[string]any{"url": server.URL, "pid": os.Getpid(), "rpc_epoch": l.epoch, "observe_commands": cfg.Plan.ObserveCommands})
	select {
	case <-stop:
	case <-t.Context().Done():
		t.Error(t.Context().Err())
	}
	g.StopAccepting()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if e = g.Wait(ctx); e != nil {
		t.Error(e)
	}
	l.mu.Lock()
	writeGatewayJSON(t, filepath.Join(out, "rpc.json"), l)
	l.mu.Unlock()
	bs, gate := o.snapshot()
	writeGatewayJSON(t, filepath.Join(out, "bindings.json"), bs)
	writeGatewayJSON(t, filepath.Join(out, "gate.json"), gate)
	if observed != nil {
		writeGatewayJSON(t, filepath.Join(out, "evaluation-events.json"), observed.snapshot())
	}
	writeGatewayJSON(t, filepath.Join(out, "completion.json"), failoverGateStatus{Gateway: g.Snapshot(), Failover: g.FailoverSnapshot()})
}
func loadedControl(url, op string) (loadedStatus, error) {
	c := http.Client{Timeout: time.Second}
	r, e := c.Get(url + "/control?op=" + op)
	if e != nil {
		return loadedStatus{}, e
	}
	defer r.Body.Close()
	if r.StatusCode != 200 {
		return loadedStatus{}, fmt.Errorf("control HTTP %d", r.StatusCode)
	}
	var v loadedStatus
	e = json.NewDecoder(r.Body).Decode(&v)
	return v, e
}
func loadedPCM(base []byte, variant, seconds int) []byte {
	shift := variant * 32000
	return soakPCM(append(append([]byte{}, base[shift:]...), base[:shift]...), seconds)
}
func loadedSeconds(variant int) int {
	if variant == 0 || variant == 6 {
		return 50
	}
	return 70
}

func TestLoadedFailoverReferences(t *testing.T) {
	out := os.Getenv("TIDE_LOADED_REFERENCES")
	if out == "" {
		t.Skip("explicit loaded reference collection")
	}
	if e := os.Mkdir(out, 0700); e != nil {
		t.Fatal(e)
	}
	base, e := os.ReadFile(os.Getenv("TIDE_LOADED_PCM"))
	if e != nil {
		t.Fatal(e)
	}
	dir := filepath.Join(out, "worker")
	if e = os.Mkdir(dir, 0700); e != nil {
		t.Fatal(e)
	}
	p := startRealWorkerProcess(t, os.Getenv("TIDE_SHERPA_WORKER_BIN"), os.Getenv("TIDE_SHERPA_MODEL_DIR"), dir, "-model-lifecycle=shared", "-max-sessions=2", "-threads=2", "-max-audio-bytes=19200000", "-segment-audio-bytes=640000", "-result-input-anchors", "-fuse-accept-ready=false", "-metrics-listen=127.0.0.1:0")
	count := 10
	evaluationReferences := os.Getenv("TIDE_EVALUATION_REFERENCE_SESSIONS") == "12"
	if evaluationReferences {
		count = 12
	}
	for i := 0; i < count; i++ {
		durations := []int{20, loadedSeconds(i), 120}
		if evaluationReferences {
			durations = durations[:2]
		}
		for _, seconds := range durations {
			pcm := loadedPCM(base, i, seconds)
			chunks, _ := replayChunks(len(pcm), []int{3200}, 0)
			row, err := runReplayRPC(t.Context(), sharedClient(t, p.address), fmt.Sprint(i), 0, pcm, chunks, 0, 0, 0, false, false, 0, nil)
			writeGatewayJSON(t, filepath.Join(out, fmt.Sprintf("v%02d-s%d.json", i, seconds)), row)
			if err != nil {
				t.Fatal(err)
			}
		}
	}
	if e = waitReplayIdle(sharedMetricsURL(t, dir), filepath.Join(out, "idle.prom")); e != nil {
		t.Fatal(e)
	}
	p.stop(t)
}

type loadedState struct {
	BeginNS int64        `json:"begin_ns"`
	EndNS   int64        `json:"end_ns"`
	State   loadedStatus `json:"state"`
	Error   string       `json:"error,omitempty"`
}
type loadedClientRow struct {
	faultClientResult
	FailureCode wsprotocol.V2FailureCode `json:"failure_code,omitempty"`
	Phase       string                   `json:"phase"`
	Variant     int                      `json:"variant"`
	StartedNS   int64                    `json:"started_ns"`
	FinishedNS  int64                    `json:"finished_ns"`
}
type loadedPhase struct {
	Name      string            `json:"name"`
	Rows      []loadedClientRow `json:"rows"`
	Final     loadedStatus      `json:"final"`
	QuickGate bool              `json:"quick_gate"`
}

func loadedQuickGate(rows []loadedClientRow) bool {
	q := func(v []float64, p float64) float64 {
		if len(v) == 0 {
			return math.Inf(1)
		}
		sort.Float64s(v)
		return v[int(math.Ceil(p*float64(len(v))))-1]
	}
	for _, r := range rows {
		if r.Error != "" || !r.Result.Completed || !r.Result.CompletionAckWritten || r.Result.Timings.MaxAudioWriteLag > 50*time.Millisecond || r.ReadGapSeconds > .25 || r.SourceBytes != int64(r.Seconds*32000) || r.SourceCloses != 1 || r.EndToCompletedSeconds == nil || *r.EndToCompletedSeconds > .5 {
			return false
		}
		if r.Result.ResultLatencies == nil {
			return false
		}
		var ordinary []float64
		windows := map[uint64][]float64{}
		groups := map[string][]float64{}
		for _, s := range r.Result.ResultLatencies.Samples {
			if s.Status != "measured" || s.Seconds == nil {
				return false
			}
			if s.Kind == "audio_partial" {
				ordinary = append(ordinary, *s.Seconds)
				windows[(max(uint64(1), s.EndOffset)-1)/640000] = append(windows[(max(uint64(1), s.EndOffset)-1)/640000], *s.Seconds)
			} else {
				groups[s.Kind] = append(groups[s.Kind], *s.Seconds)
			}
		}
		if q(ordinary, .95) > .1 || q(ordinary, .99) > .2 {
			return false
		}
		for _, vs := range windows {
			if q(vs, .95) > .1 || q(vs, .99) > .2 {
				return false
			}
		}
		for _, vs := range groups {
			if q(vs, .95) > .5 {
				return false
			}
		}
	}
	return true
}

// Dynamic collector serializes only the source scrape with injection. The
// directory and worker-RSS guards abort evidence collection, not product policy.
type loadedResourceRow struct {
	loadSample
	OSWorkerRSS []int64 `json:"os_worker_rss_bytes"`
}

func sampleLoaded(ctx context.Context, out string, epoch time.Time, targets map[string]string, sourceMu *sync.Mutex, faulted *bool, pids []int, abort context.CancelFunc) error {
	dir := filepath.Join(out, "resources")
	if e := os.Mkdir(dir, 0700); e != nil {
		return e
	}
	f, e := os.Create(filepath.Join(dir, "samples.jsonl"))
	if e != nil {
		return e
	}
	defer f.Close()
	enc := json.NewEncoder(f)
	client := http.Client{Timeout: time.Second}
	var keys []string
	for k := range targets {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	tick := time.NewTicker(250 * time.Millisecond)
	defer tick.Stop()
	for seq := 0; ; seq++ {
		row := loadedResourceRow{loadSample: loadSample{ElapsedNS: time.Since(epoch).Nanoseconds(), WallNS: time.Now().UnixNano()}}
		var rss float64
		for _, name := range keys {
			s := loadScrape{Target: name, AtNS: time.Since(epoch).Nanoseconds(), File: fmt.Sprintf("%04d-%s.prom", seq, name)}
			if name == "worker-00" {
				sourceMu.Lock()
				s.AtNS = time.Since(epoch).Nanoseconds()
				if *faulted {
					sourceMu.Unlock()
					s.Error = "expected_unavailable_after_injection"
					s.File = ""
					row.Scrapes = append(row.Scrapes, s)
					continue
				}
			}
			opStart := streamtrace.Now(ctx)
			r, err := client.Get(targets[name])
			if err == nil {
				data, re := io.ReadAll(io.LimitReader(r.Body, (4<<20)+1))
				r.Body.Close()
				err = re
				if r.StatusCode != 200 || len(data) > 4<<20 {
					err = fmt.Errorf("metrics HTTP %d", r.StatusCode)
				}
				if err == nil {
					err = os.WriteFile(filepath.Join(dir, s.File), data, 0600)
					if strings.HasPrefix(name, "worker-") {
						v, ok := loadMetric(data, "process_resident_memory_bytes")
						if !ok {
							err = fmt.Errorf("missing RSS")
						}
						rss += v
					}
				}
			}
			if name == "worker-00" {
				sourceMu.Unlock()
			}
			if err != nil {
				s.Error = err.Error()
			}
			streamtrace.Emit(ctx, streamtrace.Event{Kind: "sampler.http." + name, StartedAt: opStart, Failed: err != nil})
			row.Scrapes = append(row.Scrapes, s)
		}
		psStart := streamtrace.Now(ctx)
		rssRows, rssErr := loadedOSRSS(pids)
		streamtrace.Emit(ctx, streamtrace.Event{Kind: "sampler.ps", StartedAt: psStart, Failed: rssErr != nil})
		row.OSWorkerRSS = rssRows
		rss = 0
		for i, v := range rssRows {
			if v < 0 {
				sourceMu.Lock()
				expected := i == 0 && *faulted
				sourceMu.Unlock()
				if !expected {
					rssErr = fmt.Errorf("live worker missing from OS RSS")
				}
			} else {
				rss += float64(v)
			}
		}
		row.SpanNS = time.Since(epoch).Nanoseconds() - row.ElapsedNS
		if e = enc.Encode(row); e != nil {
			return e
		}
		if rssErr != nil {
			abort()
			return rssErr
		}
		if rss > 8<<30 {
			abort()
			return fmt.Errorf("Worker RSS guard")
		}
		if seq%20 == 0 {
			var total int64
			walkStart := streamtrace.Now(ctx)
			_ = filepath.Walk(out, func(_ string, info os.FileInfo, err error) error {
				if err == nil && !info.IsDir() {
					total += info.Size()
				}
				return err
			})
			streamtrace.Emit(ctx, streamtrace.Event{Kind: "sampler.walk", StartedAt: walkStart})
			if total > 8<<30 {
				abort()
				return fmt.Errorf("output guard")
			}
		}
		select {
		case <-ctx.Done():
			return nil
		case <-tick.C:
		}
	}
}

func TestRealLoadedFailover(t *testing.T) {
	out := os.Getenv("TIDE_LOADED_OUTPUT")
	if out == "" {
		t.Skip("explicit loaded failure experiment")
	}
	var plan loadedPlan
	raw, e := os.ReadFile(os.Getenv("TIDE_LOADED_PLAN"))
	if e != nil {
		t.Fatal(e)
	}
	if e = json.Unmarshal(raw, &plan); e != nil {
		t.Fatal(e)
	}
	if err := plan.validateEvaluation(); err != nil {
		t.Fatal(err)
	}
	if plan.Workers < 5 || plan.Workers > 6 {
		t.Fatal("bounded topology only")
	}
	if e = os.Mkdir(out, 0700); e != nil {
		t.Fatal(e)
	}
	base, e := os.ReadFile(os.Getenv("TIDE_LOADED_PCM"))
	if e != nil || len(base) != 640000 {
		t.Fatal("pinned input required", e)
	}
	var workers []*realWorkerProcess
	if plan.Overlap != "" && (plan.Overlap != "natural" && plan.Overlap != "controlled" || plan.Window != "resume" || !plan.Enabled || plan.Workers != 6 || !plan.ObservePacing || plan.ObserveCommands || plan.Diagnostic) {
		t.Fatal("invalid overlap profile")
	}
	if plan.ObserveCommands && (!plan.ObservePacing || plan.Diagnostic) {
		t.Fatal("commands require the full pacing observation profile")
	}
	var urls, addresses, firstSHA []string
	profile := ""
	for i := 0; i < plan.evaluationSessions(); i++ {
		firstSHA = append(firstSHA, fmt.Sprintf("%x", sha256.Sum256(loadedPCM(base, i, 20)[:3200])))
	}
	for i := 0; i < plan.Workers; i++ {
		dir := filepath.Join(out, fmt.Sprintf("worker-%02d", i))
		if e = os.Mkdir(dir, 0700); e != nil {
			t.Fatal(e)
		}
		var p *realWorkerProcess
		if plan.ObserveCommands {
			p = startLoadedCommandWorker(t, os.Getenv("TIDE_SHERPA_MODEL_DIR"), dir)
		} else {
			p = startRealWorkerProcess(t, os.Getenv("TIDE_SHERPA_WORKER_BIN"), os.Getenv("TIDE_SHERPA_MODEL_DIR"), dir, "-model-lifecycle=shared", "-max-sessions=2", "-threads=2", "-max-audio-bytes=19200000", "-segment-audio-bytes=640000", "-enable-replay", "-result-input-anchors", "-fuse-accept-ready=false", "-metrics-listen=127.0.0.1:0")
		}
		workers = append(workers, p)
		addresses = append(addresses, p.address)
		urls = append(urls, sharedMetricsURL(t, dir))
		data, _ := os.ReadFile(filepath.Join(dir, "server.log"))
		starts := residentLogEvents(t, data)["listening"]
		v, _ := starts[0]["replay_profile"].(string)
		if len(v) != 64 || (profile != "" && profile != v) {
			t.Fatal("profile mismatch")
		}
		profile = v
	}
	defer func() { _ = workers[0].cmd.Process.Signal(syscall.SIGCONT) }()
	var warm []replayRecord
	for i := 0; i < plan.evaluationSessions(); i++ {
		pcm := loadedPCM(base, i, 20)
		chunks, _ := replayChunks(len(pcm), []int{3200}, 0)
		warmCtx := t.Context()
		if plan.ObserveCommands {
			warmCtx = metadata.AppendToOutgoingContext(warmCtx, "tide-chain-id", fmt.Sprintf("warm-%03d", i))
		}
		row, err := runReplayRPC(warmCtx, sharedClient(t, addresses[i%plan.Workers]), fmt.Sprint(i), i%plan.Workers, pcm, chunks, 0, 0, 0, false, false, 0, nil)
		warm = append(warm, row)
		if err != nil {
			writeGatewayJSON(t, filepath.Join(out, "warmup.json"), warm)
			t.Fatal(err)
		}
	}
	writeGatewayJSON(t, filepath.Join(out, "warmup.json"), warm)
	for i, u := range urls {
		if err := waitReplayIdle(u, filepath.Join(out, fmt.Sprintf("worker-%02d/warm-idle.prom", i))); err != nil {
			t.Fatal(err)
		}
	}
	gateDir := filepath.Join(out, "gateway")
	if e = os.Mkdir(gateDir, 0700); e != nil {
		t.Fatal(e)
	}
	writeGatewayJSON(t, filepath.Join(gateDir, "config.json"), loadedGateConfig{addresses, profile, plan, firstSHA})
	bin, e := os.Executable()
	if e != nil {
		t.Fatal(e)
	}
	cmd := exec.Command(bin, "-test.run=^TestLoadedFailoverGatewayChild$", "-test.v", "-test.timeout=9m")
	cmd.Env = append(os.Environ(), "TIDE_LOADED_GATE_CHILD="+gateDir)
	lf, e := os.Create(filepath.Join(gateDir, "process.log"))
	if e != nil {
		t.Fatal(e)
	}
	defer lf.Close()
	cmd.Stdout = lf
	cmd.Stderr = lf
	if e = cmd.Start(); e != nil {
		t.Fatal(e)
	}
	wait := make(chan error, 1)
	go func() { wait <- cmd.Wait() }()
	joined := false
	defer func() {
		if !joined {
			_ = cmd.Process.Kill()
			<-wait
		}
	}()
	var ready struct {
		URL string `json:"url"`
		PID int    `json:"pid"`
	}
	deadline := time.Now().Add(8 * time.Second)
	for {
		b, err := os.ReadFile(filepath.Join(gateDir, "ready.json"))
		if err == nil && json.Unmarshal(b, &ready) == nil && ready.URL != "" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("Gateway startup timeout")
		}
		time.Sleep(10 * time.Millisecond)
	}
	driver := httptest.NewServer(promhttp.HandlerFor(telemetry.NewRegistry(), promhttp.HandlerOpts{}))
	defer driver.Close()
	epoch := time.Now()
	ctx, cancel := context.WithTimeout(t.Context(), 7*time.Minute)
	defer cancel()
	var diagnostic *loadedPacing
	if plan.ObservePacing && plan.Diagnostic {
		t.Fatal("observation and diagnostic profiles must be selected explicitly")
	}
	if plan.Diagnostic || plan.ObservePacing {
		limit := 8192
		if plan.ObservePacing {
			limit = 16384
		}
		diagnostic = newLoadedPacingBudget(t, out, epoch, limit)
		defer diagnostic.close(t)
		if plan.ObserveCommands {
			diagnostic.enableResults(t)
		}
		ctx = diagnostic.resourceContext(ctx)
	}
	var sourceMu sync.Mutex
	faulted := false
	var signalsMu sync.Mutex
	signals := []faultSignal{}
	var injected atomic.Bool
	var injectionStatus loadedStatus
	var triggerNS int64
	var evaluationMarkerNS int64
	signal := func(name string, sig syscall.Signal) {
		sourceMu.Lock()
		defer sourceMu.Unlock()
		row := faultSignal{Name: name, BeginNS: time.Since(epoch).Nanoseconds()}
		if sig != syscall.SIGCONT {
			faulted = true
		}
		err := workers[0].cmd.Process.Signal(sig)
		row.EndNS = time.Since(epoch).Nanoseconds()
		if err != nil {
			row.Error = err.Error()
		}
		signalsMu.Lock()
		signals = append(signals, row)
		signalsMu.Unlock()
	}
	var stateMu sync.Mutex
	states := []loadedState{}
	stateCtx, stopStates := context.WithCancel(ctx)
	stateDone := make(chan struct{})
	go func() {
		defer close(stateDone)
		tick := time.NewTicker(20 * time.Millisecond)
		defer tick.Stop()
		resumed := false
		for {
			row := loadedState{BeginNS: time.Since(epoch).Nanoseconds()}
			var err error
			row.State, err = loadedControl(ready.URL, "status")
			if diagnostic != nil {
				streamtrace.Emit(ctx, streamtrace.Event{Kind: "sampler.status", StartedAt: epoch.Add(time.Duration(row.BeginNS)), Failed: err != nil})
			}
			row.EndNS = time.Since(epoch).Nanoseconds()
			if err != nil {
				row.Error = err.Error()
			}
			stateMu.Lock()
			states = append(states, row)
			stateMu.Unlock()
			signalsMu.Lock()
			var stopped int64
			for _, s := range signals {
				if s.Name == "STOP" {
					stopped = s.EndNS
				}
			}
			signalsMu.Unlock()
			if stopped > 0 && !resumed && time.Since(epoch).Nanoseconds()-stopped >= int64(15*time.Second) {
				signal("CONT", syscall.SIGCONT)
				resumed = true
			}
			if row.State.Dropped > 0 {
				cancel()
			}
			select {
			case <-stateCtx.Done():
				return
			case <-tick.C:
			}
		}
	}()
	targets := map[string]string{"driver": driver.URL, "gateway": ready.URL + "/metrics"}
	for i, u := range urls {
		targets[fmt.Sprintf("worker-%02d", i)] = u
	}

	var ids []int
	for _, p := range workers {
		ids = append(ids, p.cmd.Process.Pid)
	}
	var finishSampling func() error
	if plan.Diagnostic && plan.ResourceMode == "external" {
		finishSampling = startLoadedResourceProcess(t, ctx, out, targets, ids)
	} else {
		if plan.Diagnostic {
			targets["collector"] = driver.URL
			writeGatewayJSON(t, filepath.Join(out, "collector-ready.json"), map[string]any{"pid": os.Getpid(), "epoch": epoch, "url": driver.URL, "mode": "inline"})
		}
		sampleCtx, stopSamples := context.WithCancel(ctx)
		sampleDone := make(chan error, 1)
		sampler := sampleLoaded
		if plan.Evaluation != nil {
			sampler = sampleEvaluationLoaded
		}
		if plan.ResourceMode == "phase-diagnostic" {
			sampler = samplePhaseDiagnostic
		}
		go func() { sampleDone <- sampler(sampleCtx, out, epoch, targets, &sourceMu, &faulted, ids, cancel) }()
		finishSampling = func() error { stopSamples(); return <-sampleDone }
	}

	trigger := make(chan struct{}, 1)
	var proxy *loadedProxy
	inject := func() {
		if !injected.CompareAndSwap(false, true) {
			return
		}
		triggerNS = time.Since(epoch).Nanoseconds()
		st, err := loadedControl(ready.URL, "status")
		injectionStatus = st
		validDistribution := loadedDistribution(st)
		if plan.Evaluation != nil && plan.Evaluation.Sessions == 12 {
			validDistribution = loadedFullDistribution(st)
		}
		if err != nil || !validDistribution {
			cancel()
			return
		}
		if plan.Overlap == "controlled" {
			_, _ = loadedControl(ready.URL, "overlap-arm")
		}
		if delay := plan.evaluationDelay(); delay > 0 {
			time.Sleep(delay)
		}
		if plan.evaluationBaseline() {
			evaluationMarkerNS = time.Since(epoch).Nanoseconds()
			// Matched marker only: retain gate, phase and observation without a signal.
		} else if plan.Fault == "kill" {
			signal("KILL", syscall.SIGKILL)
		} else {
			signal("STOP", syscall.SIGSTOP)
		}
		_, _ = loadedControl(ready.URL, "release")
		if proxy != nil && proxy.evaluationResume {
			proxy.resumeOnce.Do(func() { close(proxy.resumeRelease) })
		}
	}
	monitorCtx, stopMonitor := context.WithCancel(ctx)
	monitorDone := make(chan struct{})
	go func() {
		defer close(monitorDone)
		tick := time.NewTicker(5 * time.Millisecond)
		defer tick.Stop()
		for {
			select {
			case <-trigger:
				inject()
			case <-tick.C:
				if plan.Fault != "" && (plan.Window == "boundary" || plan.Window == "end") {
					s, err := loadedControl(ready.URL, "status")
					if err == nil && s.Gate != nil && s.Gate.EndNS == 0 {
						inject()
					}
				}
			case <-monitorCtx.Done():
				return
			}
		}
	}()
	if plan.Window == "resume" {
		proxy = newLoadedProxy(ctx, strings.Replace(ready.URL, "http://", "ws://", 1)+"/v2/asr", epoch, trigger)
		if plan.Evaluation != nil {
			proxy.evaluationResume = true
			proxy.cutOffset = plan.evaluationOffset()
			proxy.resumeRelease = make(chan struct{})
		}
		if plan.Overlap == "controlled" {
			proxy.controlled = true
			proxy.permit = make(chan struct{})
		}
		if plan.Overlap != "" {
			overlapCtx, stopOverlap := context.WithCancel(ctx)
			overlapDone := make(chan struct{})
			defer func() { stopOverlap(); <-overlapDone }()
			go func() {
				defer close(overlapDone)
				tick := time.NewTicker(5 * time.Millisecond)
				defer tick.Stop()
				for {
					select {
					case <-overlapCtx.Done():
						return
					case <-tick.C:
						if proxy.snapshot().Dropped > 0 {
							cancel()
							return
						}
						if plan.Overlap != "controlled" {
							continue
						}
						st, err := loadedControl(ready.URL, "status")
						if err != nil {
							continue
						}
						g := st.Overlap
						if g != nil && (g.Error != "" || g.Dropped > 0) {
							cancel()
							return
						}
						if g != nil && len(g.Entries) == 2 {
							proxy.allow()
							if proxy.snapshot().WitnessNS > 0 {
								proxy.releaseMark(false, false)
								_, err := loadedControl(ready.URL, "overlap-release")
								proxy.releaseMark(true, err != nil)
								return
							}
						}
					}
				}
			}()
		}

		defer proxy.close()
	}
	runWave := func(phase string, seconds int, realtime bool) loadedPhase {
		_, _ = loadedControl(ready.URL, "phase&value="+phase)
		sessions := plan.evaluationSessions()
		if phase == "probe" && plan.Evaluation != nil && !plan.evaluationBaseline() {
			sessions = 10
		}
		rows := make([]loadedClientRow, sessions)
		var wg sync.WaitGroup
		planned := time.Now().Add(100 * time.Millisecond)
		for i := range rows {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				r := &rows[i]
				r.Phase = phase
				r.Variant = i
				r.ID = fmt.Sprintf("%s-%02d", phase, i)
				r.Seconds = seconds
				if seconds == 0 {
					r.Seconds = loadedSeconds(i)
				}
				at := planned
				if realtime {
					at = at.Add(time.Duration(i) * 50 * time.Millisecond)
				}
				r.PlannedAt = at
				timer := time.NewTimer(max(0, time.Until(at)))
				defer timer.Stop()
				select {
				case <-timer.C:
				case <-ctx.Done():
				}
				r.StartedNS = time.Since(epoch).Nanoseconds()
				r.StartLagSeconds = time.Since(at).Seconds()
				url := strings.Replace(ready.URL, "http://", "ws://", 1) + "/v2/asr"
				if phase == "formal" && i == 0 && proxy != nil {
					url = proxy.url()
				}
				var caseRec *pacingRecorder
				cfg := wsclient.V2Config{URL: url, Realtime: realtime, ChunkBytes: 3200, MaxReplayBytes: 1 << 20, MaxReplayChunks: 256, ObserveResultLatencies: true, OnResult: func(_ context.Context, m wsprotocol.SequencedResultMessage, receivedAt time.Time) error {
					if plan.ObserveCommands && loadedHealthyRealtime(phase, i, realtime) {
						diagnostic.resultReceived(r.ID, m, receivedAt, caseRec)
					}
					if len(r.Messages) >= 4096 {
						return fmt.Errorf("result observation budget")
					}
					r.Messages = append(r.Messages, m)
					r.ArrivalNS = append(r.ArrivalNS, time.Since(epoch).Nanoseconds())
					if phase == "formal" && i == 0 && m.InputAnchor != nil && !m.IsFinal && m.Text != "" {
						a := m.InputAnchor
						hit := plan.Window == "mid" && a.EndOffset >= plan.evaluationOffset() || plan.Window == "second" && m.SegmentID == "2" && a.EndOffset >= 768000
						if hit {
							select {
							case trigger <- struct{}{}:
							default:
							}
						}
					}
					return nil
				}}
				if phase == "formal" && i == 0 && proxy != nil {
					cfg.Resume = &wsclient.V2ResumeConfig{MaxAttempts: 16, Window: 8 * time.Second, InitialBackoff: 100 * time.Millisecond, MaxBackoff: time.Second}
				}
				c, err := wsclient.NewV2(cfg)
				if err != nil {
					r.Error = err.Error()
					return
				}
				source := &soakSource{loadReadSource: loadReadSource{reader: bytes.NewReader(loadedPCM(base, i, r.Seconds))}}
				runCtx := ctx
				var actualSource io.ReadCloser = source
				if diagnostic != nil {
					var rec *pacingRecorder
					capture := realtime && !(phase == "formal" && plan.Window == "resume" && i == 0)
					runCtx, rec = diagnostic.caseContextWithTrigger(ctx, r.ID, capture)
					caseRec = rec
					actualSource = &pacingSource{soakSource: soakSource{loadReadSource: source.loadReadSource}, recorder: rec, ctx: runCtx, caseID: r.ID}
				}
				r.Result, err = c.Run(runCtx, actualSource)
				var sessionFailure *wsclient.V2SessionError
				if errors.As(err, &sessionFailure) {
					r.FailureCode = sessionFailure.Code
				}
				if ps, ok := actualSource.(*pacingSource); ok {
					source = &ps.soakSource
				}
				if err != nil {
					r.Error = err.Error()
				}
				r.SourceBytes = source.read
				r.SourceCloses = source.closes.Load()
				r.ReadGapSeconds = source.MaxGap.Seconds()
				r.FinishedAt = time.Now()
				r.FinishedNS = time.Since(epoch).Nanoseconds()
				if !r.Result.Timings.CompletedAt.IsZero() && !r.Result.Timings.EndWriteStartedAt.IsZero() {
					v := r.Result.Timings.CompletedAt.Sub(r.Result.Timings.EndWriteStartedAt).Seconds()
					r.EndToCompletedSeconds = &v
				}
			}(i)
		}
		wg.Wait()
		var final loadedStatus
		deadline := time.Now().Add(12 * time.Second)
		for {
			final, e = loadedControl(ready.URL, "status")
			if e == nil && final.Gateway.ActiveSessions == 0 && final.Failover.ReplayBytes == 0 && final.Failover.ActiveMigrations == 0 {
				break
			}
			if time.Now().After(deadline) {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		final, _ = loadedControl(ready.URL, "probe")
		return loadedPhase{phase, rows, final, !realtime || loadedQuickGate(rows)}
	}
	phases := []loadedPhase{}
	stopReason := ""
	if plan.Fault == "" {
		ph := runWave("normal-long", 120, true)
		phases = append(phases, ph)
		if !ph.QuickGate {
			stopReason = "normal-long quick gate"
		} else if plan.Workers == 6 && !plan.Diagnostic {
			ph = runWave("normal-mixed", 0, true)
			phases = append(phases, ph)
			if !ph.QuickGate {
				stopReason = "normal-mixed quick gate"
			}
		}
	} else {
		phases = append(phases, runWave("formal", 0, true))
	}
	if plan.Fault != "" && !plan.Enabled {
		_, _ = loadedControl(ready.URL, "quarantine")
	}
	if stopReason == "" && ctx.Err() == nil && !plan.Diagnostic {
		phases = append(phases, runWave("probe", 20, false))
	}
	stopMonitor()
	<-monitorDone
	stopStates()
	<-stateDone
	samplingErr := finishSampling()
	if diagnostic != nil {
		if err := diagnostic.save(); err != nil {
			t.Error(err)
		}
	}
	writeGatewayJSON(t, filepath.Join(out, "phases.json"), phases)
	writeGatewayJSON(t, filepath.Join(out, "states.json"), states)
	writeGatewayJSON(t, filepath.Join(out, "signals.json"), signals)
	if proxy != nil {
		writeGatewayJSON(t, filepath.Join(out, "proxy.json"), proxy.snapshot())
	}
	var pids []int
	for _, p := range workers {
		pids = append(pids, p.cmd.Process.Pid)
	}
	writeGatewayJSON(t, filepath.Join(out, "run.json"), map[string]any{"plan": plan, "profile": profile, "epoch": epoch, "worker_pids": pids, "gateway_pid": ready.PID, "driver_pid": os.Getpid(), "sampling_error": fmt.Sprint(samplingErr), "stop_reason": stopReason, "injection_status": injectionStatus, "trigger_ns": triggerNS, "evaluation_marker_ns": evaluationMarkerNS, "fixture_quarantine": plan.Fault != "" && !plan.Enabled})
	overlapStatus, _ := loadedControl(ready.URL, "status")
	writeGatewayJSON(t, filepath.Join(out, "overlap.json"), overlapStatus.Overlap)
	_, _ = loadedControl(ready.URL, "stop")
	select {
	case err := <-wait:
		joined = true
		if err != nil {
			t.Error(err)
		}
	case <-time.After(18 * time.Second):
		t.Error("Gateway exit timeout")
	}
	if plan.Fault == "kill" && !plan.evaluationBaseline() {
		select {
		case <-workers[0].waited:
		case <-time.After(3 * time.Second):
			t.Fatal("KILL did not exit")
		}
		err := *workers[0].waitErr
		exit, ok := err.(*exec.ExitError)
		valid := ok && exit.Sys().(syscall.WaitStatus).Signaled() && exit.Sys().(syscall.WaitStatus).Signal() == syscall.SIGKILL
		writeGatewayJSON(t, filepath.Join(out, "source-exit.json"), map[string]any{"sigkill": valid})
		if !valid {
			t.Error("missing real SIGKILL")
		}
	}
	for i, p := range workers {
		if i == 0 && plan.Fault == "kill" && !plan.evaluationBaseline() {
			continue
		}
		if err := waitReplayIdle(urls[i], filepath.Join(out, fmt.Sprintf("worker-%02d/final-idle.prom", i))); err != nil {
			t.Error(err)
		}
		p.stop(t)
	}
	if samplingErr != nil {
		t.Error(samplingErr)
	}
}
func loadedDistribution(s loadedStatus) bool {
	if s.Gateway.ActiveSessions != 10 {
		return false
	}
	seen := map[int]bool{}
	counts := make([]int, 6)
	for _, b := range s.Bindings {
		if b.Phase != "formal" || b.Terminal || !b.Ready {
			continue
		}
		if b.Variant < 0 || b.Variant > 9 || seen[b.Variant] {
			return false
		}
		seen[b.Variant] = true
		counts[b.Worker]++
		if (b.Variant == 0 || b.Variant == 6) && b.Worker != 0 {
			return false
		}
	}
	return len(seen) == 10 && fmt.Sprint(counts) == "[2 2 2 2 1 1]"
}

func TestLoadedDistributionRejectsWrongVictimsAndMissingReady(t *testing.T) {
	s := loadedStatus{failoverGateStatus: failoverGateStatus{Gateway: gateway.GatewaySnapshot{ActiveSessions: 10}}}
	for i := 0; i < 10; i++ {
		s.Bindings = append(s.Bindings, loadedBinding{Worker: i % 6, RPC: 1, Phase: "formal", Variant: i, Ready: true})
	}
	if !loadedDistribution(s) {
		t.Fatal("valid shared-source layout rejected")
	}
	s.Bindings[6].Worker = 4
	if loadedDistribution(s) {
		t.Fatal("victim not on source accepted")
	}
	s.Bindings[6].Worker = 0
	s.Bindings[9].Ready = false
	if loadedDistribution(s) {
		t.Fatal("unready stream accepted")
	}
}
func TestLoadedCaptureEnforcesEventAndByteBudgets(t *testing.T) {
	l := &failoverRPCLog{epoch: time.Now(), Limit: 1, MaxBytes: 1024}
	l.add(failoverRPCEvent{Kind: "first"})
	l.add(failoverRPCEvent{Kind: "second"})
	if len(l.Events) != 1 || l.Dropped != 1 || l.Bytes == 0 {
		t.Fatal("event budget not enforced")
	}
	l = &failoverRPCLog{epoch: time.Now(), Limit: 65536, MaxBytes: 1}
	l.add(failoverRPCEvent{Kind: "too large"})
	if len(l.Events) != 0 || l.Dropped != 1 || l.Bytes != 0 {
		t.Fatal("byte budget not enforced")
	}
}

// ps reads the OS directly, including paused processes. A missing PID is -1,
// never silently treated as zero for a supposedly live Worker.
func loadedOSRSS(pids []int) ([]int64, error) {
	names := make([]string, len(pids))
	for i, pid := range pids {
		names[i] = strconv.Itoa(pid)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	raw, err := exec.CommandContext(ctx, "/bin/ps", "-o", "pid=,rss=", "-p", strings.Join(names, ",")).Output()
	if err != nil {
		return nil, err
	}
	values := make(map[int]int64)
	for _, line := range strings.Split(string(raw), "\n") {
		parts := strings.Fields(line)
		if len(parts) == 0 {
			continue
		}
		if len(parts) != 2 {
			return nil, fmt.Errorf("invalid OS RSS row")
		}
		pid, e1 := strconv.Atoi(parts[0])
		rss, e2 := strconv.ParseInt(parts[1], 10, 64)
		if e1 != nil || e2 != nil || rss < 0 {
			return nil, fmt.Errorf("invalid OS RSS values")
		}
		values[pid] = rss * 1024
	}
	out := make([]int64, len(pids))
	for i, pid := range pids {
		v, ok := values[pid]
		if !ok {
			v = -1
		}
		out[i] = v
	}
	return out, nil
}

func TestLoadedOSRSSIncludesPausedOwnedProcess(t *testing.T) {
	p := exec.Command("/bin/sleep", "20")
	if err := p.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = p.Process.Signal(syscall.SIGCONT); _ = p.Process.Kill(); _ = p.Wait() }()
	if err := p.Process.Signal(syscall.SIGSTOP); err != nil {
		t.Fatal(err)
	}
	rss, err := loadedOSRSS([]int{os.Getpid(), p.Process.Pid})
	if err != nil || len(rss) != 2 || rss[0] <= 0 || rss[1] <= 0 {
		t.Fatal("paused source disappeared from resource guard", rss, err)
	}
}
