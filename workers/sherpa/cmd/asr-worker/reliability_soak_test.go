package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"hash"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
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
	asrv1 "github.com/secacy/tide-artisan/proto/tide/asr/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/status"
)

const soakSegment = 640000

// Nine voiced segments followed by two alternating three-segment silence
// windows: each session has a continuous 60s silence in every five minutes.
func reliabilitySilence(segment, variant int) bool {
	phase := segment % 15
	return phase >= 9 && phase < 12 && variant%2 == 0 || phase >= 12 && variant%2 == 1
}

type reliabilityPCM struct {
	base                []byte
	variant, pos, total int
	digest              hash.Hash
}

func (r *reliabilityPCM) Read(p []byte) (int, error) {
	if r.pos == r.total {
		return 0, io.EOF
	}
	n := min(len(p), r.total-r.pos)
	written := 0
	for written < n {
		part := min(n-written, soakSegment-r.pos%soakSegment)
		if reliabilitySilence(r.pos/soakSegment, r.variant) {
			clear(p[written : written+part])
		} else {
			off := (r.pos + r.variant*32000) % len(r.base)
			first := min(part, len(r.base)-off)
			copy(p[written:written+first], r.base[off:off+first])
			copy(p[written+first:written+part], r.base[:part-first])
		}
		r.pos += part
		written += part
	}
	if r.digest != nil {
		_, _ = r.digest.Write(p[:n])
	}
	return n, nil
}

type soakRPC struct {
	Profile       string    `json:"profile"`
	MaxAudio      uint64    `json:"max_audio_bytes"`
	Segment       uint64    `json:"segment_bytes"`
	MaxChunk      uint64    `json:"max_chunk_bytes"`
	FenceSent     int       `json:"fence_sent"`
	PendingFences int       `json:"pending_fences"`
	OpenedAtNS    int64     `json:"opened_ns"`
	ReadyAtNS     int64     `json:"ready_ns"`
	TerminalAtNS  int64     `json:"terminal_ns"`
	FirstSHA      string    `json:"first_chunk_sha256"`
	Worker        int       `json:"worker"`
	RPC           int       `json:"rpc"`
	Base          uint64    `json:"base"`
	Bytes         uint64    `json:"bytes"`
	Chunks        int       `json:"chunks"`
	SHA           string    `json:"sha256"`
	Ready         bool      `json:"ready"`
	Terminal      string    `json:"terminal"`
	FenceCount    int       `json:"fence_count"`
	FenceWaits    []float64 `json:"fence_seconds,omitempty"`
	pending       map[uint64]time.Time
	digest        hash.Hash
}
type soakRPCs struct {
	epoch   time.Time
	mu      sync.Mutex
	records []*soakRPC
	dropped int
}

func (o *soakRPCs) snapshot(full bool) ([]soakRPC, int) {
	o.mu.Lock()
	defer o.mu.Unlock()
	rows := make([]soakRPC, 0, len(o.records))
	for _, r := range o.records {
		v := *r
		v.SHA = hex.EncodeToString(r.digest.Sum(nil))
		v.PendingFences = len(r.pending)
		v.pending = nil
		v.digest = nil
		if full {
			v.FenceWaits = append([]float64(nil), r.FenceWaits...)
		} else {
			v.FenceWaits = nil
		}
		rows = append(rows, v)
	}
	return rows, o.dropped
}

type soakObservedClient struct {
	asrv1.ASRServiceClient
	worker int
	calls  atomic.Int32
	log    *soakRPCs
}

func (c *soakObservedClient) StreamingRecognize(ctx context.Context, opts ...grpc.CallOption) (asrv1.ASRService_StreamingRecognizeClient, error) {
	id := int(c.calls.Add(1))
	streamtrace.Emit(ctx, streamtrace.Event{Kind: "replay.rpc_bound", WorkerID: fmt.Sprint(c.worker), RPC: uint64(id)})
	underlying, err := c.ASRServiceClient.StreamingRecognize(ctx, opts...)
	if err != nil {
		return nil, err
	}
	record := &soakRPC{OpenedAtNS: time.Since(c.log.epoch).Nanoseconds(), Worker: c.worker, RPC: id, pending: map[uint64]time.Time{}, digest: sha256.New()}
	c.log.mu.Lock()
	if len(c.log.records) >= 64 {
		c.log.dropped++
		record = nil
	} else {
		c.log.records = append(c.log.records, record)
	}
	c.log.mu.Unlock()
	return &soakObservedStream{ASRService_StreamingRecognizeClient: underlying, log: c.log, r: record}, nil
}

type soakObservedStream struct {
	asrv1.ASRService_StreamingRecognizeClient
	log *soakRPCs
	r   *soakRPC
}

func (s *soakObservedStream) Send(r *asrv1.StreamingRecognizeRequest) error {
	if s.r == nil {
		return s.ASRService_StreamingRecognizeClient.Send(r)
	}
	s.log.mu.Lock()
	if r.Start != nil {
		s.r.Base = r.Start.BaseOffset
	}
	if r.Fence != nil {
		s.r.FenceSent++
		if len(s.r.pending) >= 2 {
			s.log.dropped++
		} else {
			s.r.pending[r.Fence.Id] = time.Now()
		}
	}
	s.log.mu.Unlock()
	err := s.ASRService_StreamingRecognizeClient.Send(r)
	if err == nil && len(r.Data) > 0 {
		s.log.mu.Lock()
		if s.r.Chunks == 0 {
			digest := sha256.Sum256(r.Data)
			s.r.FirstSHA = hex.EncodeToString(digest[:])
		}
		s.r.Bytes += uint64(len(r.Data))
		s.r.Chunks++
		_, _ = s.r.digest.Write(r.Data)
		s.log.mu.Unlock()
	}
	return err
}
func (s *soakObservedStream) Recv() (*asrv1.StreamingRecognizeResponse, error) {
	r, err := s.ASRService_StreamingRecognizeClient.Recv()
	at := time.Now()
	if s.r == nil {
		return r, err
	}
	s.log.mu.Lock()
	defer s.log.mu.Unlock()
	if err != nil {
		s.r.TerminalAtNS = at.Sub(s.log.epoch).Nanoseconds()
		s.r.Terminal = status.Code(err).String()
		if err == io.EOF {
			s.r.Terminal = "EOF"
		}
	}
	if r != nil {
		if r.Ready != nil {
			s.r.Profile = r.Ready.Profile
			s.r.MaxAudio = r.Ready.MaxAudioBytes
			s.r.Segment = r.Ready.SegmentBytes
			s.r.MaxChunk = r.Ready.MaxChunkBytes
			s.r.Ready = true
			s.r.ReadyAtNS = at.Sub(s.log.epoch).Nanoseconds()
		}
		if f := r.FenceAck; f != nil {
			begin, ok := s.r.pending[f.Id]
			if !ok {
				s.log.dropped++
			} else {
				delete(s.r.pending, f.Id)
				s.r.FenceCount++
				if len(s.r.FenceWaits) < 8192 {
					s.r.FenceWaits = append(s.r.FenceWaits, at.Sub(begin).Seconds())
				} else {
					s.log.dropped++
				}
			}
		}
	}
	return r, err
}

type soakGatewayConfig struct {
	Addresses []string `json:"addresses"`
	Profile   string   `json:"profile"`
	Seconds   int      `json:"seconds"`
}
type soakStatus struct {
	Gateway  gateway.GatewaySnapshot  `json:"gateway"`
	Failover gateway.FailoverSnapshot `json:"failover"`
	Trace    *evaluationObservation   `json:"trace"`
	RPCs     []soakRPC                `json:"rpcs"`
	Dropped  int                      `json:"dropped"`
	Leases   int                      `json:"leases"`
}

func TestReliabilitySoakGatewayChild(t *testing.T) {
	out := os.Getenv("TIDE_RELIABILITY_SOAK_GATEWAY")
	if out == "" {
		t.Skip("explicit long evaluation Gateway")
	}
	var cfg soakGatewayConfig
	b, err := os.ReadFile(filepath.Join(out, "config.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err = json.Unmarshal(b, &cfg); err != nil {
		t.Fatal(err)
	}
	if len(cfg.Addresses) != 6 || cfg.Seconds < 60 || cfg.Seconds > 1820 || cfg.Seconds%20 != 0 {
		t.Fatal("invalid soak topology/duration")
	}
	capture := &evaluationTrace{epoch: time.Now()}
	ctx := streamtrace.WithObserver(t.Context(), capture.observe)
	rpcLog := &soakRPCs{epoch: capture.epoch}
	var entries []workerpool.WorkerCapacity
	for i, address := range cfg.Addresses {
		entries = append(entries, workerpool.WorkerCapacity{Worker: workerpool.Worker{ID: fmt.Sprint(i), Client: &soakObservedClient{ASRServiceClient: sharedClient(t, address), worker: i, log: rpcLog}}, Limit: 2})
	}
	pool, err := workerpool.NewFailoverPool(entries)
	if err != nil {
		t.Fatal(err)
	}
	registry := telemetry.NewRegistry()
	g, err := gateway.NewWithFailover(ctx, pool, gateway.Config{MaxSessions: 10, Metrics: gateway.NewMetrics(registry), V2: &gateway.V2Config{}}, gateway.FailoverConfig{Profile: cfg.Profile, SegmentBytes: soakSegment, MaxAudioBytes: uint64(cfg.Seconds) * 32000})
	if err != nil {
		t.Fatal(err)
	}
	stop := make(chan struct{})
	var once sync.Once
	snapshot := func(full bool) soakStatus {
		rows, dropped := rpcLog.snapshot(full)
		return soakStatus{Gateway: g.Snapshot(), Failover: g.FailoverSnapshot(), Trace: capture.snapshot(), RPCs: rows, Dropped: dropped}
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/v2/asr", g.ServeV2HTTP)
	mux.Handle("/metrics", promhttp.HandlerFor(registry, promhttp.HandlerOpts{}))
	mux.HandleFunc("/control", func(w http.ResponseWriter, r *http.Request) {
		v := snapshot(false)
		switch r.URL.Query().Get("op") {
		case "probe":
			var leases []*workerpool.WorkerLease
			for range 12 {
				lease, err := pool.TryAcquire()
				if err != nil {
					break
				}
				leases = append(leases, lease)
			}
			v.Leases = len(leases)
			for _, lease := range leases {
				lease.Release()
			}
		case "stop":
			once.Do(func() { close(stop) })
		}
		_ = json.NewEncoder(w).Encode(v)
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
	waitCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err = g.Wait(waitCtx); err != nil {
		t.Error(err)
	}
	writeGatewayJSON(t, filepath.Join(out, "final.json"), snapshot(true))
}

type soakScrape struct {
	Target         string `json:"target"`
	BeginNS, EndNS int64
	Data           string `json:"data"`
	Error          string `json:"error,omitempty"`
}
type soakSample struct {
	BeginNS, EndNS int64
	WallNS         int64        `json:"wall_ns"`
	State          soakStatus   `json:"state"`
	Scrapes        []soakScrape `json:"scrapes"`
	RSS            []int64      `json:"os_rss"`
	Error          string       `json:"error,omitempty"`
}

func soakControl(url, op string) (soakStatus, error) {
	c := http.Client{Timeout: time.Second}
	r, err := c.Get(url + "/control?op=" + op)
	if err != nil {
		return soakStatus{}, err
	}
	defer r.Body.Close()
	var result soakStatus
	err = json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&result)
	return result, err
}

// One JSONL, fixed request fanout, no directory walk or per-scrape file explosion.
// A resource span/gap failure is recorded and cancels the experiment, not hidden.
func soakEvidenceError(row soakSample, previous, epochWall int64) string {
	if row.Error != "" {
		return row.Error
	}
	if row.BeginNS < 0 || previous > 0 && row.BeginNS < previous || row.EndNS <= row.BeginNS || row.EndNS-row.BeginNS > int64(250*time.Millisecond) || previous > 0 && row.BeginNS-previous > int64(2*time.Second) {
		return "resource timing budget"
	}
	drift := row.WallNS - epochWall - row.BeginNS
	if drift > int64(100*time.Millisecond) || drift < -int64(100*time.Millisecond) {
		return "wall/monotonic clock drift"
	}
	if row.State.Trace == nil || row.State.Dropped != 0 || row.State.Trace.Dropped != 0 {
		return "diagnostic capture budget"
	}
	if len(row.RSS) != 6 || len(row.Scrapes) != 8 {
		return "resource target denominator"
	}
	seen := map[string]bool{}
	expected := map[string]bool{"driver": true, "gateway": true, "worker-00": true, "worker-01": true, "worker-02": true, "worker-03": true, "worker-04": true, "worker-05": true}
	for _, s := range row.Scrapes {
		if !expected[s.Target] || seen[s.Target] || s.Error != "" || s.EndNS < s.BeginNS || s.BeginNS < row.BeginNS || s.EndNS > row.EndNS {
			return "resource target or HTTP evidence"
		}
		seen[s.Target] = true
		for _, key := range []string{"process_resident_memory_bytes", "process_cpu_seconds_total"} {
			value, ok := loadMetric([]byte(s.Data), key)
			if !ok || math.IsNaN(value) || math.IsInf(value, 0) || value < 0 {
				return "missing process metrics"
			}
		}
	}
	var total int64
	for _, v := range row.RSS {
		if v < 0 {
			return "missing live process RSS"
		}
		total += v
	}
	if total > 8<<30 {
		return "RSS budget"
	}
	return ""
}

func collectSoak(ctx context.Context, out, url string, targets map[string]string, pids []int, epoch time.Time, abort context.CancelFunc) error {
	file, err := os.Create(filepath.Join(out, "resources.jsonl"))
	if err != nil {
		return err
	}
	defer file.Close()
	encoder := json.NewEncoder(file)
	client := http.Client{Timeout: time.Second}
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	var last time.Time
	for count := 0; ; count++ {
		begin := time.Now()
		row := soakSample{BeginNS: begin.Sub(epoch).Nanoseconds(), WallNS: begin.UnixNano()}
		if count >= 2048 {
			abort()
			return fmt.Errorf("soak sample budget")
		}
		keys := []string{"driver", "gateway", "worker-00", "worker-01", "worker-02", "worker-03", "worker-04", "worker-05"}
		row.Scrapes = make([]soakScrape, len(keys))
		var wg sync.WaitGroup
		var stateErr, rssErr error
		for i, key := range keys {
			wg.Add(1)
			go func(i int, key string) {
				defer wg.Done()
				s := soakScrape{Target: key, BeginNS: time.Since(epoch).Nanoseconds()}
				request, err := http.NewRequestWithContext(ctx, http.MethodGet, targets[key], nil)
				if err == nil {
					var response *http.Response
					response, err = client.Do(request)
					if err == nil {
						var data []byte
						data, err = io.ReadAll(io.LimitReader(response.Body, (1<<20)+1))
						response.Body.Close()
						if response.StatusCode != 200 || len(data) > 1<<20 {
							err = fmt.Errorf("metrics status/budget")
						}
						s.Data = string(data)
					}
				}
				s.EndNS = time.Since(epoch).Nanoseconds()
				if err != nil {
					s.Error = err.Error()
				}
				row.Scrapes[i] = s
			}(i, key)
		}
		wg.Add(2)
		go func() { defer wg.Done(); row.State, stateErr = soakControl(url, "status") }()
		go func() { defer wg.Done(); row.RSS, rssErr = loadedOSRSS(pids) }()
		wg.Wait()
		if ctx.Err() != nil {
			return nil
		}
		row.EndNS = time.Since(epoch).Nanoseconds()
		if stateErr != nil || rssErr != nil {
			row.Error = "status or OS RSS unavailable"
		}
		for _, s := range row.Scrapes {
			if s.Error != "" {
				row.Error = "metrics scrape unavailable"
			}
		}
		previous := int64(0)
		if !last.IsZero() {
			previous = last.Sub(epoch).Nanoseconds()
		}
		if reason := soakEvidenceError(row, previous, epoch.UnixNano()); reason != "" {
			row.Error = reason
		}

		if err = encoder.Encode(row); err != nil {
			abort()
			return err
		}
		if info, err := file.Stat(); err != nil || info.Size() > 512<<20 {
			abort()
			return fmt.Errorf("resource output budget")
		}
		if row.Error != "" {
			abort()
			return fmt.Errorf("%s", row.Error)
		}
		last = begin
		select {
		case <-ctx.Done():
			return nil
		case <-tick.C:
		}
	}
}

type soakClientRow struct {
	Variant          int                                 `json:"variant"`
	StartedNS        int64                               `json:"started_ns"`
	FinishedNS       int64                               `json:"finished_ns"`
	Result           wsclient.V2RunResult                `json:"client"`
	Error            string                              `json:"error,omitempty"`
	SourceBytes      int                                 `json:"source_bytes"`
	SourceSHA        string                              `json:"source_sha256"`
	SourceCloses     int32                               `json:"source_closes"`
	Messages         []wsprotocol.SequencedResultMessage `json:"messages"`
	Arrivals         []int64                             `json:"arrival_ns"`
	ObservationDrops int                                 `json:"observation_drops"`
}
type soakReadCloser struct {
	reader *reliabilityPCM
	closed atomic.Int32
}

func (s *soakReadCloser) Read(p []byte) (int, error) { return s.reader.Read(p) }
func (s *soakReadCloser) Close() error               { s.closed.Add(1); return nil }

func TestRealReliabilitySoak(t *testing.T) {
	out := os.Getenv("TIDE_RELIABILITY_SOAK_OUTPUT")
	if out == "" {
		t.Skip("explicit thirty-minute real ASR evaluation")
	}
	seconds := 1820
	if value := os.Getenv("TIDE_RELIABILITY_SOAK_SECONDS"); value != "" {
		if _, err := fmt.Sscan(value, &seconds); err != nil {
			t.Fatal(err)
		}
	}
	if seconds < 60 || seconds > 1820 || seconds%20 != 0 {
		t.Fatal("duration must be whole twenty-second segments, 60..1820")
	}
	if err := os.Mkdir(out, 0700); err != nil {
		t.Fatal(err)
	}
	base, err := os.ReadFile(os.Getenv("TIDE_LOADED_PCM"))
	if err != nil || len(base) != soakSegment {
		t.Fatal("pinned twenty-second PCM required", err)
	}
	cfg := soakGatewayConfig{Seconds: seconds}
	var workers []*realWorkerProcess
	var urls []string
	for i := 0; i < 6; i++ {
		dir := filepath.Join(out, fmt.Sprintf("worker-%02d", i))
		if err = os.Mkdir(dir, 0700); err != nil {
			t.Fatal(err)
		}
		process := startRealWorkerProcess(t, os.Getenv("TIDE_SHERPA_WORKER_BIN"), os.Getenv("TIDE_SHERPA_MODEL_DIR"), dir, "-model-lifecycle=shared", "-max-sessions=2", "-threads=2", fmt.Sprintf("-max-audio-bytes=%d", seconds*32000), "-segment-audio-bytes=640000", "-enable-replay", "-result-input-anchors", "-fuse-accept-ready=false", "-metrics-listen=127.0.0.1:0")
		workers = append(workers, process)
		cfg.Addresses = append(cfg.Addresses, process.address)
		urls = append(urls, sharedMetricsURL(t, dir))
		data, _ := os.ReadFile(filepath.Join(dir, "server.log"))
		listening := residentLogEvents(t, data)["listening"]
		profile, _ := listening[0]["replay_profile"].(string)
		if len(profile) != 64 || cfg.Profile != "" && cfg.Profile != profile {
			t.Fatal("long replay profile mismatch")
		}
		cfg.Profile = profile
	}
	refs := filepath.Join(out, "references")
	if err = os.Mkdir(refs, 0700); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 10; i++ {
		pcm := loadedPCM(base, i, 20)
		chunks, _ := replayChunks(len(pcm), []int{3200}, 0)
		row, err := runReplayRPC(t.Context(), sharedClient(t, cfg.Addresses[i%6]), fmt.Sprint(i), i%6, pcm, chunks, 0, 0, 0, false, false, 0, nil)
		writeGatewayJSON(t, filepath.Join(refs, fmt.Sprintf("voice-%02d.json", i)), row)
		if err != nil {
			t.Fatal(err)
		}
	}
	zero := make([]byte, soakSegment)
	chunks, _ := replayChunks(len(zero), []int{3200}, 0)
	var silence []replayResponse
	for i := 0; i < 6; i++ {
		row, err := runReplayRPC(t.Context(), sharedClient(t, cfg.Addresses[i]), "silence", i, zero, chunks, 0, 0, 0, false, false, 0, nil)
		writeGatewayJSON(t, filepath.Join(refs, fmt.Sprintf("silence-%02d.json", i)), row)
		if err != nil {
			t.Fatal(err)
		}
		if i == 0 {
			silence = row.Results
		} else {
			if len(silence) != len(row.Results) {
				t.Fatal("inconsistent silent reference")
			}
			for j, r := range row.Results {
				want := silence[j]
				if r.Segment != want.Segment || r.Text != want.Text || r.Final != want.Final || r.End != want.End || r.Origin != want.Origin {
					t.Fatal("inconsistent silent reference")
				}
			}
		}
	}
	for i, url := range urls {
		if err = waitReplayIdle(url, filepath.Join(out, fmt.Sprintf("worker-%02d/warm-idle.prom", i))); err != nil {
			t.Fatal(err)
		}
	}
	dir := filepath.Join(out, "gateway")
	if err = os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	writeGatewayJSON(t, filepath.Join(dir, "config.json"), cfg)
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	command := exec.Command(executable, "-test.run=^TestReliabilitySoakGatewayChild$", "-test.v", "-test.timeout=35m")
	command.Env = append(os.Environ(), "TIDE_RELIABILITY_SOAK_GATEWAY="+dir)
	log, err := os.Create(filepath.Join(dir, "process.log"))
	if err != nil {
		t.Fatal(err)
	}
	defer log.Close()
	command.Stdout = log
	command.Stderr = log
	if err = command.Start(); err != nil {
		t.Fatal(err)
	}
	wait := make(chan error, 1)
	go func() { wait <- command.Wait() }()
	joined := false
	defer func() {
		if !joined {
			_ = command.Process.Kill()
			<-wait
		}
	}()
	var ready struct {
		URL string `json:"url"`
		PID int    `json:"pid"`
	}
	deadline := time.Now().Add(8 * time.Second)
	for {
		data, e := os.ReadFile(filepath.Join(dir, "ready.json"))
		if e == nil && json.Unmarshal(data, &ready) == nil && ready.URL != "" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("soak Gateway startup")
		}
		time.Sleep(10 * time.Millisecond)
	}
	driver := httptest.NewServer(promhttp.HandlerFor(telemetry.NewRegistry(), promhttp.HandlerOpts{}))
	defer driver.Close()
	epoch := time.Now()
	ctx, cancel := context.WithTimeout(t.Context(), time.Duration(seconds+100)*time.Second)
	defer cancel()
	targets := map[string]string{"driver": driver.URL, "gateway": ready.URL + "/metrics"}
	var pids []int
	for i, url := range urls {
		targets[fmt.Sprintf("worker-%02d", i)] = url
		pids = append(pids, workers[i].cmd.Process.Pid)
	}
	collectCtx, stopCollector := context.WithCancel(ctx)
	collector := make(chan error, 1)
	go func() { collector <- collectSoak(collectCtx, out, ready.URL, targets, pids, epoch, cancel) }()
	rows := make([]soakClientRow, 10)
	var wg sync.WaitGroup
	planned := time.Now().Add(100 * time.Millisecond)
	for i := range rows {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			row := &rows[i]
			row.Variant = i
			timer := time.NewTimer(time.Until(planned.Add(time.Duration(i) * 50 * time.Millisecond)))
			defer timer.Stop()
			select {
			case <-timer.C:
			case <-ctx.Done():
				row.Error = ctx.Err().Error()
				return
			}
			source := &soakReadCloser{reader: &reliabilityPCM{base: base, variant: i, total: seconds * 32000, digest: sha256.New()}}
			client, err := wsclient.NewV2(wsclient.V2Config{URL: strings.Replace(ready.URL, "http://", "ws://", 1) + "/v2/asr", Realtime: true, ChunkBytes: 3200, ObserveTimings: true, ObserveResultLatencies: true, MaxTimingChunks: 32768, MaxTimingResults: 16384, OnResult: func(_ context.Context, m wsprotocol.SequencedResultMessage, at time.Time) error {
				if len(row.Messages) < 16384 {
					row.Messages = append(row.Messages, m)
					row.Arrivals = append(row.Arrivals, at.Sub(epoch).Nanoseconds())
				} else {
					row.ObservationDrops++
				}
				return nil
			}})
			if err != nil {
				row.Error = err.Error()
				_ = source.Close()
				return
			}
			row.StartedNS = time.Since(epoch).Nanoseconds()
			row.Result, err = client.Run(ctx, source)
			row.FinishedNS = time.Since(epoch).Nanoseconds()
			if err != nil {
				row.Error = err.Error()
			}
			row.SourceBytes = source.reader.pos
			row.SourceSHA = hex.EncodeToString(source.reader.digest.Sum(nil))
			row.SourceCloses = source.closed.Load()
		}(i)
	}
	wg.Wait()
	// Preserve the planned wall observation window even if a business failure
	// terminates a stream early. No replacement session hides a failed participant.
	if remaining := time.Until(planned.Add(time.Duration(seconds) * time.Second)); remaining > 0 {
		timer := time.NewTimer(remaining)
		select {
		case <-timer.C:
		case <-ctx.Done():
		}
		timer.Stop()
	}
	var final soakStatus
	var finalErr error
	cleanupDeadline := time.Now().Add(12 * time.Second)
	for {
		final, finalErr = soakControl(ready.URL, "probe")
		if finalErr == nil && final.Gateway.ActiveSessions == 0 && final.Failover.ReplayBytes == 0 && final.Failover.ActiveMigrations == 0 {
			break
		}
		if time.Now().After(cleanupDeadline) {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	writeGatewayJSON(t, filepath.Join(out, "clients.json"), rows)
	writeGatewayJSON(t, filepath.Join(out, "run.json"), map[string]any{"seconds": seconds, "epoch": epoch, "profile": cfg.Profile, "worker_pids": pids, "gateway_pid": ready.PID, "driver_pid": os.Getpid(), "pattern": "voice9-alternating-silence6-of15-v1", "final": final, "final_error": fmt.Sprint(finalErr), "context_error": fmt.Sprint(ctx.Err())})
	stopCollector()
	samplingErr := <-collector
	writeGatewayJSON(t, filepath.Join(out, "collector.json"), map[string]any{"error": fmt.Sprint(samplingErr)})
	_, _ = soakControl(ready.URL, "stop")
	select {
	case err := <-wait:
		joined = true
		if err != nil {
			t.Error(err)
		}
	case <-time.After(20 * time.Second):
		t.Error("soak Gateway did not exit")
	}
	for i, process := range workers {
		if err = waitReplayIdle(urls[i], filepath.Join(out, fmt.Sprintf("worker-%02d/final-idle.prom", i))); err != nil {
			t.Error(err)
		}
		process.stop(t)
	}
	if samplingErr != nil {
		t.Error(samplingErr)
	}
}
