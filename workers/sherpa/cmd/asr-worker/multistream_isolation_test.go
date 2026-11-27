package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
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

	"github.com/coder/websocket"
	"github.com/secacy/tide-artisan/internal/streamtrace"
	"github.com/secacy/tide-artisan/internal/telemetry"
	"github.com/secacy/tide-artisan/internal/wsclient"
	"github.com/secacy/tide-artisan/internal/wsprotocol"
	"github.com/secacy/tide-artisan/workers/sherpa/internal/native"
	"golang.org/x/sync/errgroup"
)

// isoPCM rotates the pinned waveform by whole seconds; no identifiers are
// inserted into audio. Each variant has its own independent model reference.
func isoPCM(base []byte, variant, seconds int) []byte {
	at := variant * 32000 % len(base)
	rotated := append(append(make([]byte, 0, len(base)), base[at:]...), base[:at]...)
	return soakPCM(rotated, seconds)
}

type isoArrival struct {
	Seq uint64 `json:"seq"`
	At  int64  `json:"at_ns"`
}
type isoCase struct {
	soakCase
	Variant  int          `json:"variant"`
	Role     string       `json:"role"`
	Canceled bool         `json:"canceled"`
	Arrivals []isoArrival `json:"arrivals"`
}
type isoPhase struct {
	Name           string       `json:"name"`
	Planned        time.Time    `json:"planned_at"`
	Finished       time.Time    `json:"finished_at"`
	IdleStarted    time.Time    `json:"idle_started_at"`
	IdleFinished   time.Time    `json:"idle_finished_at"`
	RPCBefore      int          `json:"rpc_before"`
	RPCAfter       int          `json:"rpc_after"`
	Leases         int          `json:"returned_leases"`
	Active         int          `json:"active_after_idle"`
	FaultAt        int64        `json:"fault_at_ns"`
	ClientExited   int64        `json:"client_exited_ns"`
	Reusable       int64        `json:"reusable_ns"`
	Held           pacingStatus `json:"held"`
	HeldNative     int          `json:"held_native"`
	Released       pacingStatus `json:"released"`
	ReleasedNative int          `json:"released_native"`
	Proxy          isoProxyData `json:"proxy"`
}

type isoProxyData struct {
	CutAt, ReadyAt, FreshResultAt int64
	Connections, Refused          int
}
type isoProxy struct {
	mu     sync.Mutex
	data   isoProxyData
	until  time.Time
	epoch  time.Time
	target string
	signal chan<- time.Time
	wg     sync.WaitGroup
	server *httptest.Server
}

// Only the victim connects through this proxy. Wire buffers are ephemeral;
// credentials and original handshake messages never enter diagnostic records.
func newISOProxy(ctx context.Context, target string, epoch time.Time, signal chan<- time.Time) *isoProxy {
	p := &isoProxy{epoch: epoch, target: target, signal: signal}
	p.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p.wg.Add(1)
		defer p.wg.Done()
		p.mu.Lock()
		if time.Now().Before(p.until) {
			p.data.Refused++
			p.mu.Unlock()
			http.Error(w, "injected outage", http.StatusServiceUnavailable)
			return
		}
		p.data.Connections++
		p.mu.Unlock()
		front, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer front.CloseNow()
		back, _, err := websocket.Dial(ctx, target, nil)
		if err != nil {
			return
		}
		defer back.CloseNow()
		group, c := errgroup.WithContext(ctx)
		group.Go(func() error {
			for {
				typ, data, err := front.Read(c)
				if err != nil {
					return err
				}
				if typ == websocket.MessageBinary {
					audio, err := wsprotocol.DecodeV2Audio(data)
					if err != nil {
						return err
					}
					p.mu.Lock()
					cut := audio.Offset == 160000 && p.data.CutAt == 0
					if cut {
						now := time.Now()
						p.data.CutAt = now.Sub(epoch).Nanoseconds()
						p.until = now.Add(2 * time.Second)
						p.signal <- now
					}
					p.mu.Unlock()
					if cut {
						return io.ErrUnexpectedEOF
					}
				}
				if err := back.Write(c, typ, data); err != nil {
					return err
				}
			}
		})
		group.Go(func() error {
			for {
				typ, data, err := back.Read(c)
				if err != nil {
					return err
				}
				if typ == websocket.MessageText {
					var envelope struct {
						Type   string                        `json:"type"`
						Anchor *wsprotocol.ResultInputAnchor `json:"inputAnchor"`
					}
					if json.Unmarshal(data, &envelope) == nil {
						p.mu.Lock()
						if p.data.CutAt != 0 {
							if envelope.Type == "ready" && p.data.ReadyAt == 0 {
								p.data.ReadyAt = time.Since(epoch).Nanoseconds()
							}
							if envelope.Type == "result" && envelope.Anchor != nil && envelope.Anchor.EndOffset > 160000 && p.data.ReadyAt != 0 && p.data.FreshResultAt == 0 {
								p.data.FreshResultAt = time.Since(epoch).Nanoseconds()
							}
						}
						p.mu.Unlock()
					}
				}
				if err := front.Write(c, typ, data); err != nil {
					return err
				}
			}
		})
		_ = group.Wait()
	}))
	return p
}

func (p *isoProxy) finish() isoProxyData {
	p.server.Close()
	p.wg.Wait()
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.data
}

func isoNativeSessions(urls []string) (int, error) {
	client := &http.Client{Timeout: time.Second}
	total := 0
	for _, url := range urls {
		resp, err := client.Get(url)
		if err != nil {
			return 0, err
		}
		data, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
		resp.Body.Close()
		if err != nil {
			return 0, err
		}
		n, ok := loadMetric(data, "tide_asr_executor_sessions")
		if !ok || resp.StatusCode != 200 {
			return 0, fmt.Errorf("missing executor sessions")
		}
		total += int(n)
	}
	return total, nil
}

func runISOCase(ctx context.Context, url, out string, base []byte, variant, seconds int, id, role string, realtime bool, planned, epoch time.Time, signal chan<- time.Time) isoCase {
	row := isoCase{Variant: variant, Role: role}
	row.ID, row.Seconds, row.PlannedAt, row.Index = id, seconds, planned, variant
	row.Phase = strings.SplitN(id, "-", 2)[0]
	timer := time.NewTimer(max(0, time.Until(planned)))
	select {
	case <-timer.C:
	case <-ctx.Done():
	}
	timer.Stop()
	row.StartLagSeconds = time.Since(planned).Seconds()
	recorder := &pacingRecorder{epoch: epoch}
	var once sync.Once
	ctx = streamtrace.WithObserver(ctx, func(e streamtrace.Event) {
		recorder.observe(e)
		if signal != nil && e.Kind == "client.audio_write" && !e.Failed && e.Offset == 160000 {
			once.Do(func() { signal <- e.At })
		}
	})
	source := &pacingSource{soakSource: soakSource{loadReadSource: loadReadSource{reader: bytes.NewReader(isoPCM(base, variant, seconds))}}, recorder: recorder, ctx: ctx, caseID: id}
	cfg := wsclient.V2Config{URL: url, Realtime: realtime, ChunkBytes: 3200, MaxReplayBytes: 1 << 20, MaxReplayChunks: 256, ObserveResultLatencies: true,
		OnResult: func(_ context.Context, r wsprotocol.SequencedResultMessage, at time.Time) error {
			if len(row.Messages) >= 4096 {
				return fmt.Errorf("result observation budget")
			}
			row.Messages = append(row.Messages, r)
			row.Arrivals = append(row.Arrivals, isoArrival{r.Seq, at.Sub(epoch).Nanoseconds()})
			return nil
		}}
	if role == "recovery_target" {
		cfg.Resume = &wsclient.V2ResumeConfig{MaxAttempts: 8, Window: 5 * time.Second, InitialBackoff: 100 * time.Millisecond, MaxBackoff: time.Second}
	}
	client, err := wsclient.NewV2(cfg)
	if err == nil {
		row.Result, err = client.Run(ctx, source)
	}
	row.FinishedAt = time.Now()
	row.SourceBytes = source.read
	row.SourceCloses = source.closes.Load()
	row.ReadGapSeconds = source.MaxGap.Seconds()
	row.Canceled = errors.Is(err, context.Canceled)
	if err != nil {
		row.Error = err.Error()
	}
	if !row.Result.Timings.EndWriteStartedAt.IsZero() && !row.Result.Timings.CompletedAt.IsZero() {
		v := row.Result.Timings.CompletedAt.Sub(row.Result.Timings.EndWriteStartedAt).Seconds()
		row.EndToCompletedSeconds = &v
	}
	data, err := json.Marshal(row)
	if err == nil {
		err = os.WriteFile(filepath.Join(out, "cases", id+".json"), data, 0600)
	}
	if err == nil {
		err = recorder.save(filepath.Join(out, "timeline", id+".json"))
	}
	if err != nil {
		row.Error = err.Error()
	}
	return row
}

func startISOGateway(t *testing.T, ctx context.Context, out string, addresses []string) (string, func()) {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(ctx, exe, "-test.run=^TestPacingGatewayProcess$", "-test.v", "-test.timeout=6m")
	cmd.Env = append(os.Environ(), "TIDE_PACING_GATEWAY_OUTPUT="+out, "TIDE_PACING_WORKERS="+strings.Join(addresses, ","))
	f, err := os.Create(out + ".log")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { f.Close() })
	cmd.Stdout = f
	cmd.Stderr = f
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	var stopped bool
	t.Cleanup(func() {
		if !stopped {
			cmd.Process.Kill()
			<-done
		}
	})
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		data, err := os.ReadFile(filepath.Join(out, "ready.json"))
		var ready struct{ URL string }
		if err == nil && json.Unmarshal(data, &ready) == nil && ready.URL != "" {
			return ready.URL, func() {
				if _, err := pacingControl(ready.URL, "stop"); err != nil {
					t.Error(err)
				}
				if err := <-done; err != nil {
					t.Error(err)
				}
				stopped = true
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("isolation Gateway startup expired")
	return "", nil
}

func TestRealIsolationReferences(t *testing.T) {
	out := os.Getenv("TIDE_ISOLATION_REFERENCES")
	if out == "" {
		t.Skip("explicit independent isolation references")
	}
	if err := os.Mkdir(out, 0700); err != nil {
		t.Fatal(err)
	}
	base, err := os.ReadFile(os.Getenv("TIDE_SOAK_PCM"))
	if err != nil || len(base) != 640000 {
		t.Fatal("invalid PCM", err)
	}
	cfg := config{model: native.Config{ModelDir: os.Getenv("TIDE_SHERPA_MODEL_DIR"), Threads: 2}, maxAudioBytes: 3840000, segmentAudioBytes: 640000, resultInputAnchors: true}
	w, _, err := configuredWorker(cfg, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	for variant := 0; variant < 9; variant++ {
		for _, seconds := range []int{20, 40} {
			s := &sharedReferenceStream{ctx: t.Context(), pcm: isoPCM(base, variant, seconds)}
			if err := w.StreamingRecognize(s); err != nil {
				t.Fatal(err)
			}
			writeGatewayJSON(t, filepath.Join(out, fmt.Sprintf("%d-%d.json", variant, seconds)), s.results)
		}
	}
}

func TestRealMultistreamIsolation(t *testing.T) {
	out := os.Getenv("TIDE_ISOLATION_OUT")
	if out == "" {
		t.Skip("explicit 8-stream isolation validation")
	}
	if err := os.Mkdir(out, 0700); err != nil {
		t.Fatal(err)
	}
	base, err := os.ReadFile(os.Getenv("TIDE_SOAK_PCM"))
	if err != nil || len(base) != 640000 {
		t.Fatal("invalid PCM", err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 250*time.Second)
	defer cancel()
	var stopWorkers []func()
	var addresses, workerURLs []string
	var meta []map[string]any
	targets := map[string]string{}
	for i := 0; i < 2; i++ {
		dir := filepath.Join(out, fmt.Sprintf("worker-%02d", i))
		if err := os.Mkdir(dir, 0700); err != nil {
			t.Fatal(err)
		}
		var address, url string
		var pid int
		if os.Getenv("TIDE_ISOLATION_LINK_COMMANDS") == "1" {
			// The diagnostic child creates its directory and uses the same native
			// assembly; its stdout log lives beside the per-RPC evidence.
			if err := os.Remove(dir); err != nil {
				t.Fatal(err)
			}
			p := startChainChildTest(t, ctx, dir, "TestGatewayCommandWorkerProcess", "6m")
			address, url, pid = p.address, p.metrics, p.cmd.Process.Pid
			stopWorkers = append(stopWorkers, func() {
				p.pipe.Close()
				if err := p.cmd.Wait(); err != nil {
					t.Error(err)
				}
			})
		} else {
			p := startRealWorkerProcess(t, os.Getenv("TIDE_SHERPA_WORKER_BIN"), os.Getenv("TIDE_SHERPA_MODEL_DIR"), dir, "-model-lifecycle=shared", "-max-sessions=4", "-max-audio-bytes=3840000", "-segment-audio-bytes=640000", "-result-input-anchors", "-fuse-accept-ready=false", "-metrics-listen=127.0.0.1:0")
			address, url, pid = p.address, sharedMetricsURL(t, dir), p.cmd.Process.Pid
			stopWorkers = append(stopWorkers, func() { p.stop(t) })
		}
		addresses = append(addresses, address)
		workerURLs = append(workerURLs, url)
		targets[fmt.Sprintf("worker-%02d", i)] = url
		meta = append(meta, map[string]any{"pid": pid, "address": address})
	}
	writeGatewayJSON(t, filepath.Join(out, "workers-meta.json"), meta)
	gateURL, stopGateway := startISOGateway(t, ctx, filepath.Join(out, "gateway"), addresses)
	clientMetrics, err := telemetry.Listen("127.0.0.1:0", telemetry.NewRegistry())
	if err != nil {
		t.Fatal(err)
	}
	defer clientMetrics.Close()
	targets["driver"] = "http://" + clientMetrics.Addr + "/metrics"
	targets["gateway"] = gateURL + "/metrics"
	for _, name := range []string{"metrics", "cases", "timeline"} {
		if err := os.Mkdir(filepath.Join(out, name), 0700); err != nil {
			t.Fatal(err)
		}
	}
	sampleCtx, stopSample := context.WithCancel(ctx)
	sampleDone := make(chan error, 1)
	var guard atomic.Bool
	go func() {
		sampleDone <- samplePacing(sampleCtx, filepath.Join(out, "metrics"), targets, gateURL, cancel, &guard)
	}()
	var finishOnce sync.Once
	finish := func() {
		finishOnce.Do(func() {
			stopSample()
			if err := <-sampleDone; err != nil {
				t.Error(err)
			}
		})
	}
	defer finish()
	epoch := time.Now()
	writeGatewayJSON(t, filepath.Join(out, "client-meta.json"), map[string]any{"pid": os.Getpid(), "epoch": epoch, "split": true})
	var phases []isoPhase
	for _, name := range []string{"warmup", "baseline", "stop", "resume", "probe"} {
		t.Log("starting", name)
		before, err := pacingControl(gateURL, "status")
		if err != nil {
			t.Fatal(err)
		}
		ph := isoPhase{Name: name, Planned: time.Now().Add(time.Second), RPCBefore: before.Archived}
		phaseCtx, stopPhase := context.WithCancel(ctx)
		signal := make(chan time.Time, 1)
		done := make(chan isoCase, 9)
		var victimCancel context.CancelFunc
		var proxy *isoProxy
		if name == "resume" {
			proxy = newISOProxy(phaseCtx, "ws"+strings.TrimPrefix(gateURL, "http")+"/v2/asr", epoch, signal)
		}
		for i := 0; i < 8; i++ {
			c := phaseCtx
			role := "healthy"
			var mark chan<- time.Time
			if i == 0 && name != "warmup" && name != "probe" {
				mark = signal
				role = "target"
			}
			url := "ws" + strings.TrimPrefix(gateURL, "http") + "/v2/asr"
			if i == 0 && name == "stop" {
				c, victimCancel = context.WithCancel(phaseCtx)
				defer victimCancel()
				role = "stop_target"
			}
			if i == 0 && name == "resume" {
				url = "ws" + strings.TrimPrefix(proxy.server.URL, "http")
				role = "recovery_target"
				mark = nil
			}
			seconds := 40
			if name == "warmup" || name == "probe" {
				seconds = 20
			}
			go func(i, seconds int, c context.Context, url, role string, mark chan<- time.Time) {
				done <- runISOCase(c, url, out, base, i, seconds, fmt.Sprintf("%s-%03d", name, i), role, name != "warmup", ph.Planned, epoch, mark)
			}(i, seconds, c, url, role, mark)
		}
		expected := 8
		var rows []isoCase
		if name == "baseline" || name == "stop" || name == "resume" {
			select {
			case at := <-signal:
				ph.FaultAt = at.Sub(epoch).Nanoseconds()
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
		}
		if name == "stop" {
			ph.FaultAt = time.Since(epoch).Nanoseconds()
			victimCancel()
			select {
			case row := <-done:
				rows = append(rows, row)
				ph.ClientExited = row.FinishedAt.Sub(epoch).Nanoseconds()
				if row.Variant != 0 {
					t.Fatal("unexpected early completion")
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			time.Sleep(500 * time.Millisecond)
			ph.Held, err = pacingControl(gateURL, "probe")
			if err != nil {
				t.Fatal(err)
			}
			ph.HeldNative, err = isoNativeSessions(workerURLs)
			if err != nil {
				t.Fatal(err)
			}
			deadline := time.Now().Add(11500 * time.Millisecond)
			for {
				ph.Released, err = pacingControl(gateURL, "probe")
				if err != nil {
					t.Fatal(err)
				}
				ph.ReleasedNative, err = isoNativeSessions(workerURLs)
				if err != nil {
					t.Fatal(err)
				}
				if ph.Released.Snapshot.ActiveSessions == 7 && ph.Released.Leases == 1 && ph.ReleasedNative == 7 {
					ph.Reusable = time.Since(epoch).Nanoseconds()
					break
				}
				if time.Now().After(deadline) {
					t.Fatal("native/local slot not reusable within observation budget")
				}
				time.Sleep(200 * time.Millisecond)
			}
			expected = 9
			go func() {
				done <- runISOCase(phaseCtx, "ws"+strings.TrimPrefix(gateURL, "http")+"/v2/asr", out, base, 8, 20, "stop-008", "replacement", true, time.Now(), epoch, nil)
			}()
		}
		for len(rows) < expected {
			select {
			case row := <-done:
				rows = append(rows, row)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
		}
		ph.Finished = time.Now()
		stopPhase()
		if proxy != nil {
			ph.Proxy = proxy.finish()
		}
		deadline := time.Now().Add(12 * time.Second)
		for {
			s, err := pacingControl(gateURL, "status")
			if err != nil {
				t.Fatal(err)
			}
			if s.Snapshot.ActiveSessions == 0 {
				break
			}
			if time.Now().After(deadline) {
				t.Fatal("natural cleanup expired")
			}
			time.Sleep(20 * time.Millisecond)
		}
		ph.IdleStarted = time.Now()
		time.Sleep(5 * time.Second)
		ph.IdleFinished = time.Now()
		after, err := pacingControl(gateURL, "probe")
		if err != nil {
			t.Fatal(err)
		}
		ph.RPCAfter = after.Archived
		ph.Leases = after.Leases
		ph.Active = after.Snapshot.ActiveSessions
		phases = append(phases, ph)
		writeGatewayJSON(t, filepath.Join(out, "phases.json"), phases)
	}
	finish()
	stopGateway()
	for _, stop := range stopWorkers {
		stop()
	}
	for _, name := range []string{"rpc.jsonl", "completion.json"} {
		data, err := os.ReadFile(filepath.Join(out, "gateway", name))
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(out, name), data, 0600); err != nil {
			t.Fatal(err)
		}
	}
	writeGatewayJSON(t, filepath.Join(out, "guard.json"), map[string]any{"memory_guard": guard.Load()})
}

func TestIsolationPCMRotation(t *testing.T) {
	base := []byte{1, 2, 3, 4, 5, 6}
	got := isoPCM(base, 1, 1)
	if len(got) != 32000 || !bytes.Equal(got[:6], []byte{3, 4, 5, 6, 1, 2}) || !bytes.Equal(base, []byte{1, 2, 3, 4, 5, 6}) {
		t.Fatal("rotation or source ownership changed")
	}
}
