package main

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
	"path/filepath"
	"reflect"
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
)

// loadReadSource observes actual paced source reads, not planned send times.
// Source access is serial; Close never mutates the read bookkeeping.
type loadReadSource struct {
	reader *bytes.Reader
	last   time.Time
	MaxGap time.Duration
}

func (s *loadReadSource) Read(p []byte) (int, error) {
	n, err := s.reader.Read(p)
	if n > 0 {
		now := time.Now()
		if !s.last.IsZero() {
			s.MaxGap = max(s.MaxGap, now.Sub(s.last))
		}
		s.last = now
	}
	return n, err
}
func (*loadReadSource) Close() error { return nil }

type loadCase struct {
	Index           int                                 `json:"index"`
	StartLagSeconds float64                             `json:"start_lag_seconds"`
	ReadGapSeconds  float64                             `json:"read_gap_seconds"`
	Result          wsclient.V2RunResult                `json:"client"`
	Messages        []wsprotocol.SequencedResultMessage `json:"messages"`
	Error           string                              `json:"error,omitempty"`
}

// runLoadWave schedules arrivals independently at a fixed common start. It
// records every attempt and joins all Runs before reading their observations.
func runLoadWave(ctx context.Context, url string, pcm []byte, n int, realtime bool, planned time.Time) []loadCase {
	out := make([]loadCase, n)
	var wg sync.WaitGroup
	for i := range out {
		wg.Add(1)
		go func() {
			defer wg.Done()
			row := &out[i]
			row.Index = i
			client, err := wsclient.NewV2(wsclient.V2Config{URL: url, Realtime: realtime, ChunkBytes: 3200, MaxReplayBytes: 1 << 20, MaxReplayChunks: 256, ObserveResultLatencies: true, OnResult: func(_ context.Context, r wsprotocol.SequencedResultMessage, _ time.Time) error {
				row.Messages = append(row.Messages, r)
				return nil
			}})
			if err != nil {
				row.Error = err.Error()
				return
			}
			timer := time.NewTimer(max(0, time.Until(planned)))
			defer timer.Stop()
			select {
			case <-timer.C:
			case <-ctx.Done():
				row.Error = ctx.Err().Error()
				return
			}
			row.StartLagSeconds = time.Since(planned).Seconds()
			source := &loadReadSource{reader: bytes.NewReader(pcm)}
			row.Result, err = client.Run(ctx, source)
			row.ReadGapSeconds = source.MaxGap.Seconds()
			if err != nil {
				row.Error = err.Error()
			}
		}()
	}
	wg.Wait()
	return out
}

type loadScrape struct {
	Target string `json:"target"`
	AtNS   int64  `json:"at_ns"`
	Error  string `json:"error,omitempty"`
	File   string `json:"file"`
}
type loadSample struct {
	ElapsedNS int64                   `json:"elapsed_ns"`
	WallNS    int64                   `json:"wall_ns"`
	SpanNS    int64                   `json:"span_ns"`
	Gateway   gateway.GatewaySnapshot `json:"gateway"`
	Scrapes   []loadScrape            `json:"scrapes"`
}

func loadMetric(data []byte, name string) (float64, bool) {
	for line := range strings.SplitSeq(string(data), "\n") {
		if strings.HasPrefix(line, name+" ") {
			v, err := strconv.ParseFloat(strings.TrimPrefix(line, name+" "), 64)
			return v, err == nil
		}
	}
	return 0, false
}

// sampleLoad keeps raw metrics with request timing and a monotonic/wall clock
// pair. The RSS guard aborts this measurement, not the production Worker.
func sampleLoad(ctx context.Context, dir string, urls []string, g *gateway.Gateway, abort context.CancelFunc, budget uint64, guard *atomic.Bool) error {
	file, err := os.Create(filepath.Join(dir, "samples.jsonl"))
	if err != nil {
		return err
	}
	defer file.Close()
	enc := json.NewEncoder(file)
	origin := time.Now()
	client := &http.Client{Timeout: time.Second}
	tick := time.NewTicker(500 * time.Millisecond)
	defer tick.Stop()
	for number := 0; ; number++ {
		row := loadSample{ElapsedNS: time.Since(origin).Nanoseconds(), WallNS: time.Now().UnixNano(), Gateway: g.Snapshot()}
		var rss float64
		for i, url := range urls {
			item := loadScrape{Target: fmt.Sprintf("worker-%02d", i), AtNS: time.Since(origin).Nanoseconds(), File: fmt.Sprintf("sample-%04d-%02d.prom", number, i)}
			if i == len(urls)-1 {
				item.Target = "driver"
			}
			req, _ := http.NewRequest(http.MethodGet, url, nil)
			response, e := client.Do(req)
			if e == nil {
				var data []byte
				data, e = io.ReadAll(io.LimitReader(response.Body, 4<<20))
				response.Body.Close()
				if response.StatusCode != 200 {
					e = fmt.Errorf("metrics HTTP %d", response.StatusCode)
				}
				if e == nil {
					e = os.WriteFile(filepath.Join(dir, item.File), data, 0600)
					if i < len(urls)-1 {
						if v, ok := loadMetric(data, "process_resident_memory_bytes"); ok {
							rss += v
						}
					}
				}
			}
			if e != nil {
				item.Error = e.Error()
			}
			row.Scrapes = append(row.Scrapes, item)
		}
		row.SpanNS = time.Since(origin).Nanoseconds() - row.ElapsedNS
		if err := enc.Encode(row); err != nil {
			return err
		}
		if rss > float64(budget) {
			guard.Store(true)
			abort()
		}
		select {
		case <-ctx.Done():
			return nil
		case <-tick.C:
		}
	}
}

// TestRealMultistreamLoad is run only by the frozen screening controller.
// Product errors are recorded, not replaced by extra sessions or hidden by
// t.Fatal; infrastructure/setup failures still fail the experiment command.
func TestRealMultistreamLoad(t *testing.T) {
	out := os.Getenv("TIDE_MULTISTREAM_OUTPUT")
	if out == "" {
		t.Skip("explicit realtime multistream screening")
	}
	mode := os.Getenv("TIDE_MULTISTREAM_MODE")
	n, err := strconv.Atoi(os.Getenv("TIDE_MULTISTREAM_STREAMS"))
	if err != nil || n < 1 || n > 32 {
		t.Fatal("invalid streams")
	}
	if mode != "per-session" && mode != "resident" && mode != "shared" {
		t.Fatal("invalid mode")
	}
	if err := os.Mkdir(out, 0700); err != nil {
		t.Fatal(err)
	}
	pcm, err := os.ReadFile(os.Getenv("TIDE_MULTISTREAM_PCM"))
	if err != nil || len(pcm) != 640000 || fmt.Sprintf("%x", sha256.Sum256(pcm)) != "f51ebd66caf66c5b51d58386ab9611e9653d6b9f34b0c41c810265a150e045d9" {
		t.Fatal("invalid input", err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Second)
	defer cancel()
	count := n
	if mode == "shared" {
		count = 1
		if raw := os.Getenv("TIDE_MULTISTREAM_WORKERS"); raw != "" {
			count, err = strconv.Atoi(raw)
			if err != nil || count < 1 || count > n || n%count != 0 {
				t.Fatal("shared workers must evenly divide stream count")
			}
		}
	}
	var processes []*realWorkerProcess
	var observers []*gatewayObservedClient
	var caps []workerpool.WorkerCapacity
	var urls []string
	for i := 0; i < count; i++ {
		dir := filepath.Join(out, fmt.Sprintf("worker-%02d", i))
		if err := os.Mkdir(dir, 0700); err != nil {
			t.Fatal(err)
		}
		limit := 1
		if mode == "shared" {
			limit = n / count
		}
		p := startRealWorkerProcess(t, os.Getenv("TIDE_SHERPA_WORKER_BIN"), os.Getenv("TIDE_SHERPA_MODEL_DIR"), dir, "-model-lifecycle="+mode, fmt.Sprintf("-max-sessions=%d", limit), "-result-input-anchors", "-metrics-listen=127.0.0.1:0")
		processes = append(processes, p)
		urls = append(urls, sharedMetricsURL(t, dir))
		observer := &gatewayObservedClient{client: sharedClient(t, p.address)}
		observers = append(observers, observer)
		caps = append(caps, workerpool.WorkerCapacity{Worker: workerpool.Worker{ID: fmt.Sprint(i), Client: observer}, Limit: limit})
	}
	pool, err := workerpool.NewCapacityRoundRobin(caps)
	if err != nil {
		t.Fatal(err)
	}
	registry := telemetry.NewRegistry()
	g, err := gateway.NewWithAllocator(ctx, pool, gateway.Config{MaxSessions: n, Metrics: gateway.NewMetrics(registry), V2: &gateway.V2Config{}})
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
	warm := runLoadWave(ctx, url, pcm, n, false, time.Now().Add(100*time.Millisecond))
	writeGatewayJSON(t, filepath.Join(out, "warmup.json"), warm)
	// Release after completed_ack is asynchronous. Probe pool reservations without
	// opening RPCs, then return them together before measuring.
	waitIdle := func() error {
		deadline := time.NewTimer(12 * time.Second)
		defer deadline.Stop()
		tick := time.NewTicker(5 * time.Millisecond)
		defer tick.Stop()
		for {
			if g.Snapshot().ActiveSessions == 0 {
				return nil
			}
			select {
			case <-deadline.C:
				return fmt.Errorf("Gateway did not return idle")
			case <-ctx.Done():
				return ctx.Err()
			case <-tick.C:
			}
		}
	}
	if err := waitIdle(); err != nil {
		t.Fatal(err)
	}
	var reference []wsprotocol.SequencedResultMessage
	for _, row := range warm {
		if row.Error != "" || !row.Result.Completed || !row.Result.CompletionAckWritten {
			t.Fatal("warmup failed", row.Error)
		}
		if reference == nil {
			reference = row.Messages
		}
		if !reflect.DeepEqual(row.Messages, reference) {
			t.Fatal("warmup snapshots differ across streams")
		}
	}
	sampleDir := filepath.Join(out, "metrics")
	if err := os.Mkdir(sampleDir, 0700); err != nil {
		t.Fatal(err)
	}
	sampleCtx, stopSample := context.WithCancel(context.Background())
	sampleDone := make(chan error, 1)
	var guard atomic.Bool
	go func() { sampleDone <- sampleLoad(sampleCtx, sampleDir, urls, g, cancel, 8<<30, &guard) }()
	planned := time.Now().Add(time.Second)
	rows := runLoadWave(ctx, url, pcm, n, true, planned)
	finished := time.Now()
	writeGatewayJSON(t, filepath.Join(out, "cases.json"), rows)
	cleanupErr := waitIdle()
	g.StopAccepting()
	if cleanupErr == nil {
		cleanupErr = g.Wait(ctx)
	}
	// Retain a post-wave bracket. Stopping at completed_ack can otherwise
	// leave the last resource observation before the final result.
	post := time.NewTimer(time.Second)
	select {
	case <-post.C:
	case <-ctx.Done():
	}
	post.Stop()
	stopSample()
	if err := <-sampleDone; err != nil {
		t.Fatal(err)
	}
	leases := make([]*workerpool.WorkerLease, 0, n)
	for range n {
		l, e := pool.TryAcquire()
		if e != nil {
			break
		}
		leases = append(leases, l)
	}
	for _, l := range leases {
		l.Release()
	}
	writeGatewayJSON(t, filepath.Join(out, "run.json"), map[string]any{"mode": mode, "streams": n, "worker_count": count, "planned_at": planned, "finished_at": finished, "cleanup_error": fmt.Sprint(cleanupErr), "returned_leases": len(leases), "memory_guard": guard.Load(), "reference": reference, "worker_urls": urls[:len(urls)-1]})
	var rpc []gatewayRPCSnapshot
	var rpcCounts []int
	for _, observer := range observers {
		rpcCounts = append(rpcCounts, len(observer.traces()))
		for _, trace := range observer.traces() {
			rpc = append(rpc, trace.snapshot())
		}
	}
	writeGatewayJSON(t, filepath.Join(out, "rpc.json"), rpc)
	// Includes one warmup and one measured wave; each Worker must receive its
	// configured share in both waves. No retry/migration is enabled here.
	writeGatewayJSON(t, filepath.Join(out, "rpc-distribution.json"), rpcCounts)
	// Actual input hashes include all sends; recovery is disabled in this screen.
	// Result equivalence is independently checked against the frozen single-stream
	// reference by the analysis tool, not just the concurrent warmup above.
	for _, p := range processes {
		p.stop(t)
	}
	t.Logf("recorded %s/%d realtime attempts and all sampling; %s", mode, n, out)
}
