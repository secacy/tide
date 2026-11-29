package main

// This opt-in fixture observes actual CLI processes and actual failover. It
// never synthesizes Ready, revisions, fences, output, or failure decisions.
import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/secacy/tide-artisan/internal/gateway"
	"github.com/secacy/tide-artisan/internal/telemetry"
	"github.com/secacy/tide-artisan/internal/workerpool"
	"github.com/secacy/tide-artisan/internal/wsclient"
	"github.com/secacy/tide-artisan/internal/wsprotocol"
	asrv1 "github.com/secacy/tide-artisan/proto/tide/asr/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/status"
)

type failoverRPCEvent struct {
	AtNS     int64                             `json:"at_ns"`
	Worker   int                               `json:"worker"`
	RPC      int                               `json:"rpc"`
	Kind     string                            `json:"kind"`
	Offset   uint64                            `json:"offset,omitempty"`
	Bytes    int                               `json:"bytes,omitempty"`
	SHA      string                            `json:"sha256,omitempty"`
	Request  *asrv1.StreamingRecognizeRequest  `json:"request,omitempty"`
	Response *asrv1.StreamingRecognizeResponse `json:"response,omitempty"`
	Error    string                            `json:"error,omitempty"`
}

// Bounded in-memory capture; disk is written only after Gateway cleanup.
// Audio payloads are hashed, never duplicated in the RPC diagnostic buffer.
type failoverRPCLog struct {
	mu       sync.Mutex
	epoch    time.Time
	Events   []failoverRPCEvent `json:"events"`
	Dropped  int                `json:"dropped"`
	Limit    int                `json:"limit,omitempty"`
	MaxBytes int                `json:"max_bytes,omitempty"`
	Bytes    int                `json:"bytes,omitempty"`
}

func (l *failoverRPCLog) add(e failoverRPCEvent) {
	l.mu.Lock()
	defer l.mu.Unlock()
	e.AtNS = time.Since(l.epoch).Nanoseconds()
	limit := l.Limit
	if limit == 0 {
		limit = 20000
	}
	n := 0
	if l.MaxBytes > 0 {
		raw, _ := json.Marshal(e)
		n = len(raw)
	}
	if len(l.Events) >= limit || l.MaxBytes > 0 && n > l.MaxBytes-l.Bytes {
		l.Dropped++
		return
	}
	l.Bytes += n
	l.Events = append(l.Events, e)
}

type failoverObservedClient struct {
	asrv1.ASRServiceClient
	worker int
	calls  atomic.Int32
	log    *failoverRPCLog
}

func (c *failoverObservedClient) StreamingRecognize(ctx context.Context, opts ...grpc.CallOption) (asrv1.ASRService_StreamingRecognizeClient, error) {
	id := int(c.calls.Add(1))
	c.log.add(failoverRPCEvent{Worker: c.worker, RPC: id, Kind: "open"})
	s, e := c.ASRServiceClient.StreamingRecognize(ctx, opts...)
	if e != nil {
		return nil, e
	}
	return &failoverObservedStream{ASRService_StreamingRecognizeClient: s, worker: c.worker, rpc: id, log: c.log}, nil
}

type failoverObservedStream struct {
	asrv1.ASRService_StreamingRecognizeClient
	worker, rpc int
	log         *failoverRPCLog
	offset      uint64
}

func (s *failoverObservedStream) Send(r *asrv1.StreamingRecognizeRequest) error {
	e := failoverRPCEvent{Worker: s.worker, RPC: s.rpc, Kind: "send_begin", Offset: s.offset, Bytes: len(r.Data)}
	if len(r.Data) > 0 {
		e.SHA = fmt.Sprintf("%x", sha256.Sum256(r.Data))
	} else {
		e.Request = r
		if r.Start != nil {
			s.offset = r.Start.BaseOffset
			e.Offset = s.offset
		}
	}
	s.log.add(e)
	err := s.ASRService_StreamingRecognizeClient.Send(r)
	e.Kind = "send_end"
	if err != nil {
		e.Error = err.Error()
	}
	s.log.add(e)
	if err == nil {
		s.offset += uint64(len(r.Data))
	}
	return err
}
func (s *failoverObservedStream) Recv() (*asrv1.StreamingRecognizeResponse, error) {
	r, e := s.ASRService_StreamingRecognizeClient.Recv()
	row := failoverRPCEvent{Worker: s.worker, RPC: s.rpc, Kind: "recv", Response: r}
	if e != nil {
		row.Kind = "terminal"
		row.Error = status.Code(e).String()
		if e == io.EOF {
			row.Error = "EOF"
		}
	}
	s.log.add(row)
	return r, e
}
func (s *failoverObservedStream) CloseSend() error {
	e := s.ASRService_StreamingRecognizeClient.CloseSend()
	row := failoverRPCEvent{Worker: s.worker, RPC: s.rpc, Kind: "close_send"}
	if e != nil {
		row.Error = e.Error()
	}
	s.log.add(row)
	return e
}

type failoverGateStatus struct {
	Gateway  gateway.GatewaySnapshot  `json:"gateway"`
	Failover gateway.FailoverSnapshot `json:"failover"`
	Leases   int                      `json:"leases"`
}
type failoverGateConfig struct {
	Addresses []string `json:"addresses"`
	Profile   string   `json:"profile"`
	Enabled   bool     `json:"enabled"`
}

func TestWorkerFailoverGatewayChild(t *testing.T) {
	out := os.Getenv("TIDE_FAULT_GATE_CHILD")
	if out == "" {
		t.Skip("explicit split Gateway only")
	}
	raw, e := os.ReadFile(filepath.Join(out, "config.json"))
	if e != nil {
		t.Fatal(e)
	}
	var cfg failoverGateConfig
	if e = json.Unmarshal(raw, &cfg); e != nil {
		t.Fatal(e)
	}
	log := &failoverRPCLog{epoch: time.Now()}
	var entries []workerpool.WorkerCapacity
	for i, a := range cfg.Addresses {
		entries = append(entries, workerpool.WorkerCapacity{Worker: workerpool.Worker{ID: fmt.Sprint(i), Client: &failoverObservedClient{ASRServiceClient: sharedClient(t, a), worker: i, log: log}}, Limit: 2})
	}
	reg := telemetry.NewRegistry()
	gc := gateway.Config{MaxSessions: 4, Metrics: gateway.NewMetrics(reg), V2: &gateway.V2Config{}}
	var g *gateway.Gateway
	var acquire func() (*workerpool.WorkerLease, error)
	if cfg.Enabled {
		p, err := workerpool.NewFailoverPool(entries)
		if err != nil {
			t.Fatal(err)
		}
		acquire = p.TryAcquire
		g, e = gateway.NewWithFailover(t.Context(), p, gc, gateway.FailoverConfig{Profile: cfg.Profile, SegmentBytes: 640000, MaxAudioBytes: 19200000})
	} else {
		p, err := workerpool.NewCapacityRoundRobin(entries)
		if err != nil {
			t.Fatal(err)
		}
		acquire = p.TryAcquire
		g, e = gateway.NewWithAllocator(t.Context(), p, gc)
	}
	if e != nil {
		t.Fatal(e)
	}
	stop := make(chan struct{})
	var once sync.Once
	mux := http.NewServeMux()
	mux.HandleFunc("/v2/asr", g.ServeV2HTTP)
	mux.Handle("/metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))
	mux.HandleFunc("/control", func(w http.ResponseWriter, r *http.Request) {
		row := failoverGateStatus{Gateway: g.Snapshot(), Failover: g.FailoverSnapshot()}
		switch r.URL.Query().Get("op") {
		case "probe":
			var leases []*workerpool.WorkerLease
			for range 4 {
				l, err := acquire()
				if err != nil {
					break
				}
				leases = append(leases, l)
			}
			row.Leases = len(leases)
			for _, l := range leases {
				l.Release()
			}
		case "stop":
			once.Do(func() { close(stop) })
		}
		_ = json.NewEncoder(w).Encode(row)
	})
	server := httptest.NewServer(mux)
	defer server.Close()
	writeGatewayJSON(t, filepath.Join(out, "ready.json"), map[string]any{"url": server.URL, "pid": os.Getpid()})
	select {
	case <-stop:
	case <-t.Context().Done():
		t.Error(t.Context().Err())
	}
	g.StopAccepting()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := g.Wait(ctx); err != nil {
		t.Error(err)
	}
	log.mu.Lock()
	writeGatewayJSON(t, filepath.Join(out, "rpc.json"), log)
	log.mu.Unlock()
	writeGatewayJSON(t, filepath.Join(out, "completion.json"), failoverGateStatus{Gateway: g.Snapshot(), Failover: g.FailoverSnapshot()})
}
func faultControl(url, op string) (failoverGateStatus, error) {
	c := http.Client{Timeout: time.Second}
	r, e := c.Get(url + "/control?op=" + op)
	if e != nil {
		return failoverGateStatus{}, e
	}
	defer r.Body.Close()
	if r.StatusCode != 200 {
		return failoverGateStatus{}, fmt.Errorf("control HTTP %d", r.StatusCode)
	}
	var row failoverGateStatus
	e = json.NewDecoder(r.Body).Decode(&row)
	return row, e
}

type faultStateObservation struct {
	BeginNS int64              `json:"begin_ns"`
	EndNS   int64              `json:"end_ns"`
	State   failoverGateStatus `json:"state"`
	Error   string             `json:"error,omitempty"`
}
type faultSignal struct {
	Name     string `json:"name"`
	BeginNS  int64  `json:"begin_ns"`
	EndNS    int64  `json:"end_ns"`
	Error    string `json:"error,omitempty"`
	Fallback bool   `json:"fallback"`
}
type faultClientResult struct {
	soakCase
	ArrivalNS []int64 `json:"arrival_ns"`
}

// The source scrape is serialized with signal injection. A stopped HTTP server
// cannot consume the sampler timeout and contaminate healthy target samples.
func sampleFaultResources(ctx context.Context, out string, epoch time.Time, targets map[string]string, sourceMu *sync.Mutex, faulted *bool) error {
	dir := filepath.Join(out, "resources")
	if e := os.Mkdir(dir, 0700); e != nil {
		return e
	}
	f, e := os.Create(filepath.Join(dir, "samples.jsonl"))
	if e != nil {
		return e
	}
	defer f.Close()
	client := http.Client{Timeout: time.Second}
	enc := json.NewEncoder(f)
	tick := time.NewTicker(250 * time.Millisecond)
	defer tick.Stop()
	for n := 0; ; n++ {
		row := loadSample{ElapsedNS: time.Since(epoch).Nanoseconds(), WallNS: time.Now().UnixNano()}
		for _, name := range []string{"driver", "gateway", "source", "target"} {
			item := loadScrape{Target: name, AtNS: time.Since(epoch).Nanoseconds(), File: fmt.Sprintf("%04d-%s.prom", n, name)}
			if name == "source" {
				sourceMu.Lock()
				item.AtNS = time.Since(epoch).Nanoseconds()
				if *faulted {
					sourceMu.Unlock()
					item.Error = "expected_unavailable_after_injection"
					item.File = ""
					row.Scrapes = append(row.Scrapes, item)
					continue
				}
			}
			r, err := client.Get(targets[name])
			if err == nil {
				data, re := io.ReadAll(io.LimitReader(r.Body, (4<<20)+1))
				r.Body.Close()
				err = re
				if len(data) > 4<<20 || r.StatusCode != 200 {
					err = fmt.Errorf("metrics HTTP %d bytes %d", r.StatusCode, len(data))
				}
				if err == nil {
					err = os.WriteFile(filepath.Join(dir, item.File), data, 0600)
				}
			}
			if name == "source" {
				sourceMu.Unlock()
			}
			if err != nil {
				item.Error = err.Error()
			}
			row.Scrapes = append(row.Scrapes, item)
		}
		row.SpanNS = time.Since(epoch).Nanoseconds() - row.ElapsedNS
		if e = enc.Encode(row); e != nil {
			return e
		}
		select {
		case <-ctx.Done():
			return nil
		case <-tick.C:
		}
	}
}

func TestRealWorkerFailover(t *testing.T) {
	out := os.Getenv("TIDE_FAULT_OUTPUT")
	if out == "" {
		t.Skip("explicit real Worker fault experiment only")
	}
	mode := os.Getenv("TIDE_FAULT_MODE")
	if mode != "legacy-normal" && mode != "replay-normal" && mode != "replay-kill" && mode != "replay-stop-cont" {
		t.Fatal("invalid fixed case")
	}
	if e := os.Mkdir(out, 0700); e != nil {
		t.Fatal(e)
	}
	base, e := os.ReadFile(os.Getenv("TIDE_FAULT_PCM"))
	if e != nil || len(base) != 640000 {
		t.Fatal("pinned 20s PCM required", e)
	}
	pcm := [2][]byte{soakPCM(base, 30), soakPCM(append(append([]byte{}, base[32000:]...), base[:32000]...), 30)}
	var workers [2]*realWorkerProcess
	var urls [2]string
	profile := ""
	for i := range workers {
		dir := filepath.Join(out, fmt.Sprintf("worker-%d", i))
		if e = os.Mkdir(dir, 0700); e != nil {
			t.Fatal(e)
		}
		workers[i] = startRealWorkerProcess(t, os.Getenv("TIDE_SHERPA_WORKER_BIN"), os.Getenv("TIDE_SHERPA_MODEL_DIR"), dir, "-model-lifecycle=shared", "-max-sessions=2", "-threads=2", "-max-audio-bytes=19200000", "-segment-audio-bytes=640000", "-enable-replay", "-result-input-anchors", "-fuse-accept-ready=false", "-metrics-listen=127.0.0.1:0")
		urls[i] = sharedMetricsURL(t, dir)
		raw, err := os.ReadFile(filepath.Join(dir, "server.log"))
		if err != nil {
			t.Fatal(err)
		}
		events := residentLogEvents(t, raw)["listening"]
		p, _ := events[0]["replay_profile"].(string)
		if len(p) != 64 || (profile != "" && profile != p) {
			t.Fatalf("incompatible profile %q %q", profile, p)
		}
		profile = p
		chunks, err := replayChunks(len(pcm[i]), []int{3200}, 0)
		if err != nil {
			t.Fatal(err)
		}
		ref, err := runReplayRPC(t.Context(), sharedClient(t, workers[i].address), fmt.Sprint(i), i, pcm[i], chunks, 0, 0, 0, false, false, 0, nil)
		writeGatewayJSON(t, filepath.Join(out, fmt.Sprintf("reference-%d.json", i)), ref)
		if err != nil {
			t.Fatal(err)
		}
		if err = waitReplayIdle(urls[i], filepath.Join(dir, "warm-idle.prom")); err != nil {
			t.Fatal(err)
		}
	}
	// Always resume the fixture's own PID before cleanup, including failed runs.
	defer func() { _ = workers[0].cmd.Process.Signal(syscall.SIGCONT) }()
	gateDir := filepath.Join(out, "gateway")
	if e = os.Mkdir(gateDir, 0700); e != nil {
		t.Fatal(e)
	}
	writeGatewayJSON(t, filepath.Join(gateDir, "config.json"), failoverGateConfig{[]string{workers[0].address, workers[1].address}, profile, mode != "legacy-normal"})
	bin, e := os.Executable()
	if e != nil {
		t.Fatal(e)
	}
	cmd := exec.Command(bin, "-test.run=^TestWorkerFailoverGatewayChild$", "-test.v", "-test.timeout=100s")
	cmd.Env = append(os.Environ(), "TIDE_FAULT_GATE_CHILD="+gateDir)
	log, e := os.Create(filepath.Join(gateDir, "process.log"))
	if e != nil {
		t.Fatal(e)
	}
	defer log.Close()
	cmd.Stdout = log
	cmd.Stderr = log
	if e = cmd.Start(); e != nil {
		t.Fatal(e)
	}
	waited := make(chan error, 1)
	go func() { waited <- cmd.Wait() }()
	joined := false
	defer func() {
		if !joined {
			_ = cmd.Process.Kill()
			<-waited
		}
	}()
	var ready struct {
		URL string `json:"url"`
		PID int    `json:"pid"`
	}
	deadline := time.Now().Add(8 * time.Second)
	for {
		raw, err := os.ReadFile(filepath.Join(gateDir, "ready.json"))
		if err == nil && json.Unmarshal(raw, &ready) == nil && ready.URL != "" {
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
	ctx, cancel := context.WithTimeout(t.Context(), 65*time.Second)
	defer cancel()
	var sourceMu sync.Mutex
	faulted := false
	var signalsMu sync.Mutex
	var signals []faultSignal
	signal := func(name string, sig syscall.Signal, fallback bool) {
		sourceMu.Lock()
		defer sourceMu.Unlock()
		r := faultSignal{Name: name, BeginNS: time.Since(epoch).Nanoseconds(), Fallback: fallback}
		if sig != syscall.SIGCONT {
			faulted = true
		}
		err := workers[0].cmd.Process.Signal(sig)
		r.EndNS = time.Since(epoch).Nanoseconds()
		if err != nil {
			r.Error = err.Error()
		}
		signalsMu.Lock()
		signals = append(signals, r)
		signalsMu.Unlock()
	}
	var injected atomic.Bool
	sampleCtx, stopSamples := context.WithCancel(ctx)
	sampleDone := make(chan error, 1)
	go func() {
		sampleDone <- sampleFaultResources(sampleCtx, out, epoch, map[string]string{"driver": driver.URL, "gateway": ready.URL + "/metrics", "source": urls[0], "target": urls[1]}, &sourceMu, &faulted)
	}()
	var states []faultStateObservation
	stateCtx, stopStates := context.WithCancel(ctx)
	stateDone := make(chan struct{})
	go func() {
		defer close(stateDone)
		tick := time.NewTicker(20 * time.Millisecond)
		defer tick.Stop()
		resumed := false
		for {
			r := faultStateObservation{BeginNS: time.Since(epoch).Nanoseconds()}
			var err error
			r.State, err = faultControl(ready.URL, "status")
			r.EndNS = time.Since(epoch).Nanoseconds()
			if err != nil {
				r.Error = err.Error()
			}
			states = append(states, r)
			signalsMu.Lock()
			var start int64
			for _, s := range signals {
				if s.Name == "STOP" {
					start = s.EndNS
				}
			}
			signalsMu.Unlock()
			if mode == "replay-stop-cont" && injected.Load() && !resumed && (r.State.Failover.CaughtUp > 0 || (start > 0 && time.Since(epoch).Nanoseconds()-start > int64(12*time.Second))) {
				resumed = true
				signal("CONT", syscall.SIGCONT, r.State.Failover.CaughtUp == 0)
			}
			select {
			case <-stateCtx.Done():
				return
			case <-tick.C:
			}
		}
	}()
	var rows [2]faultClientResult
	first := make(chan struct{})
	var firstOnce sync.Once
	done := [2]chan struct{}{make(chan struct{}), make(chan struct{})}
	run := func(i int) {
		defer close(done[i])
		row := &rows[i]
		row.ID = []string{"victim", "healthy"}[i]
		row.Seconds = 30
		row.PlannedAt = time.Now()
		c, err := wsclient.NewV2(wsclient.V2Config{URL: strings.Replace(ready.URL, "http://", "ws://", 1) + "/v2/asr", Realtime: true, ChunkBytes: 3200, MaxReplayBytes: 1 << 20, MaxReplayChunks: 256, ObserveTimings: true, ObserveResultLatencies: true, OnResult: func(_ context.Context, r wsprotocol.SequencedResultMessage, _ time.Time) error {
			row.Messages = append(row.Messages, r)
			row.ArrivalNS = append(row.ArrivalNS, time.Since(epoch).Nanoseconds())
			if i == 0 && r.Text != "" {
				firstOnce.Do(func() { close(first) })
				if mode != "legacy-normal" && mode != "replay-normal" && r.InputAnchor != nil && r.InputAnchor.Origin == wsprotocol.InputOriginAudioChunk && r.InputAnchor.EndOffset >= 256000 && injected.CompareAndSwap(false, true) {
					if mode == "replay-kill" {
						signal("KILL", syscall.SIGKILL, false)
					} else {
						signal("STOP", syscall.SIGSTOP, false)
					}
				}
			}
			return nil
		}})
		if err != nil {
			row.Error = err.Error()
			return
		}
		source := &soakSource{loadReadSource: loadReadSource{reader: bytes.NewReader(pcm[i])}}
		row.Result, err = c.Run(ctx, source)
		if err != nil {
			row.Error = err.Error()
		}
		row.SourceBytes = source.read
		row.SourceCloses = source.closes.Load()
		row.ReadGapSeconds = source.MaxGap.Seconds()
		row.FinishedAt = time.Now()
		if !row.Result.Timings.CompletedAt.IsZero() && !row.Result.Timings.EndWriteStartedAt.IsZero() {
			v := row.Result.Timings.CompletedAt.Sub(row.Result.Timings.EndWriteStartedAt).Seconds()
			row.EndToCompletedSeconds = &v
		}
	}
	go run(0)
	select {
	case <-first:
		go run(1)
	case <-done[0]:
		go run(1)
	case <-ctx.Done():
		go run(1)
	}
	<-done[0]
	<-done[1]
	var final failoverGateStatus
	var cleanupErr error
	deadline = time.Now().Add(12 * time.Second)
	for {
		final, cleanupErr = faultControl(ready.URL, "status")
		if cleanupErr == nil && final.Gateway.ActiveSessions == 0 && final.Failover.ActiveMigrations == 0 && final.Failover.ReplayBytes == 0 {
			final, cleanupErr = faultControl(ready.URL, "probe")
			break
		}
		if time.Now().After(deadline) {
			cleanupErr = fmt.Errorf("Gateway natural cleanup timeout")
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	stopStates()
	<-stateDone
	stopSamples()
	samplingErr := <-sampleDone
	writeGatewayJSON(t, filepath.Join(out, "clients.json"), rows)
	writeGatewayJSON(t, filepath.Join(out, "states.json"), states)
	writeGatewayJSON(t, filepath.Join(out, "signals.json"), signals)
	writeGatewayJSON(t, filepath.Join(out, "run.json"), map[string]any{"mode": mode, "epoch": epoch, "profile": profile, "source_pid": workers[0].cmd.Process.Pid, "target_pid": workers[1].cmd.Process.Pid, "gateway_pid": ready.PID, "driver_pid": os.Getpid(), "final": final, "cleanup_error": fmt.Sprint(cleanupErr), "sampling_error": fmt.Sprint(samplingErr)})
	if _, err := faultControl(ready.URL, "stop"); err != nil {
		t.Error(err)
	}
	select {
	case err := <-waited:
		joined = true
		if err != nil {
			t.Error(err)
		}
	case <-time.After(18 * time.Second):
		t.Error("Gateway exit timeout")
	}
	if mode == "replay-kill" {
		select {
		case <-workers[0].waited:
		case <-time.After(3 * time.Second):
			t.Fatal("KILL did not terminate source")
		}
		err := *workers[0].waitErr
		exit, ok := err.(*exec.ExitError)
		valid := ok && exit.Sys().(syscall.WaitStatus).Signaled() && exit.Sys().(syscall.WaitStatus).Signal() == syscall.SIGKILL
		writeGatewayJSON(t, filepath.Join(out, "source-exit.json"), map[string]any{"sigkill": valid, "error": fmt.Sprint(err)})
		if !valid {
			t.Error("source did not exit by SIGKILL")
		}
	}
	for i, p := range workers {
		if i == 0 && mode == "replay-kill" {
			continue
		}
		if err := waitReplayIdle(urls[i], filepath.Join(out, fmt.Sprintf("worker-%d/final-idle.prom", i))); err != nil {
			t.Error(err)
		}
		p.stop(t)
	}
	if cleanupErr != nil {
		t.Error(cleanupErr)
	}
	if samplingErr != nil {
		t.Error(samplingErr)
	}
}

// A stopped source is intentionally unavailable, rather than an HTTP timeout
// that stalls all other process samples. This needs no native model.
func TestWorkerFaultSamplerSkipsUnavailableSource(t *testing.T) {
	out := t.TempDir()
	var requests atomic.Int32
	source := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		http.Error(w, "must not scrape stopped source", 500)
	}))
	defer source.Close()
	live := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintln(w, "process_resident_memory_bytes 123\nprocess_cpu_seconds_total 1")
	}))
	defer live.Close()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	var mu sync.Mutex
	faulted := true
	if err := sampleFaultResources(ctx, out, time.Now(), map[string]string{"driver": live.URL, "gateway": live.URL, "source": source.URL, "target": live.URL}, &mu, &faulted); err != nil {
		t.Fatal(err)
	}
	if requests.Load() != 0 {
		t.Fatal("attempted unavailable source scrape")
	}
	data, err := os.ReadFile(filepath.Join(out, "resources/samples.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	var row loadSample
	if err = json.Unmarshal(bytes.TrimSpace(data), &row); err != nil {
		t.Fatal(err)
	}
	if len(row.Scrapes) != 4 || row.Scrapes[2].Error != "expected_unavailable_after_injection" || row.Scrapes[2].File != "" {
		t.Fatalf("lost explicit missing-target evidence: %+v", row)
	}
}
