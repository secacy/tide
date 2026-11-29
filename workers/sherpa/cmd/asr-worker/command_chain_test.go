package main

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"hash"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/secacy/tide-artisan/internal/realasr"
	"github.com/secacy/tide-artisan/internal/telemetry"
	asrv1 "github.com/secacy/tide-artisan/proto/tide/asr/v1"
	"github.com/secacy/tide-artisan/workers/sherpa/internal/native"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// Fixed-size events contain no audio, transcript or credentials. Commands are
// recorded by the owner; RPC Recv/Send records are made by the handler.
type chainEvent struct {
	Kind                          string `json:"kind"`
	Name                          string `json:"name,omitempty"`
	Begin, Run, At                int64
	Session, Command, Offset, Seq uint64
	Bytes                         int
	Origin                        string
	Final, Failed, Skipped        bool
	Segment                       string `json:"segment,omitempty"`
	Revision                      uint64 `json:"revision,omitempty"`
}
type chainRecord struct {
	mu      sync.Mutex
	epoch   time.Time
	events  []chainEvent
	dropped int
	limit   int // Zero preserves the historical 8192 events.
}
type chainRecordKey struct{}

func (r *chainRecord) ns(t time.Time) int64 {
	if t.IsZero() {
		return 0
	}
	return t.Sub(r.epoch).Nanoseconds()
}
func (r *chainRecord) add(e chainEvent) {
	r.mu.Lock()
	defer r.mu.Unlock()
	limit := r.limit
	if limit == 0 {
		limit = 8192
	}
	if len(r.events) >= limit {
		r.dropped++
		return
	}
	r.events = append(r.events, e)
}
func (r *chainRecord) observe(o realasr.ExecutorObservation) {
	r.add(chainEvent{Kind: "command", Name: o.Kind, Begin: r.ns(o.EnqueuedAt), Run: r.ns(o.StartedAt), At: r.ns(o.FinishedAt), Session: o.SessionID, Command: o.CommandID, Failed: o.Failed, Skipped: o.Skipped})
}

type chainStream struct {
	asrv1.ASRService_StreamingRecognizeServer
	ctx         context.Context
	r           *chainRecord
	offset, seq uint64
	digest      hash.Hash
	eof         bool
}

func (s *chainStream) Context() context.Context { return s.ctx }
func (s *chainStream) Recv() (*asrv1.StreamingRecognizeRequest, error) {
	req, err := s.ASRService_StreamingRecognizeServer.Recv()
	at := time.Now()
	if err == io.EOF {
		s.eof = true
		s.r.add(chainEvent{Kind: "eof", At: s.r.ns(at), Offset: s.offset})
	} else if err == nil {
		data := req.GetData()
		s.offset += uint64(len(data))
		_, _ = s.digest.Write(data)
		s.r.add(chainEvent{Kind: "audio", At: s.r.ns(at), Offset: s.offset, Bytes: len(data)})
	}
	return req, err
}
func (s *chainStream) Send(resp *asrv1.StreamingRecognizeResponse) error {
	s.seq++
	a := resp.GetInputAnchor()
	e := chainEvent{Kind: "send", Begin: s.r.ns(time.Now()), Seq: s.seq, Offset: a.GetEndOffset(), Origin: a.GetOrigin().String(), Final: resp.GetIsFinal()}
	err := s.ASRService_StreamingRecognizeServer.Send(resp)
	e.At = s.r.ns(time.Now())
	e.Failed = err != nil
	s.r.add(e)
	return err
}

type chainService struct {
	asrv1.UnimplementedASRServiceServer
	w       *realasr.Worker
	epoch   time.Time
	out     string
	mu      sync.Mutex
	ids     map[string]bool
	maxRPCs int // Zero retains the original eight-RPC diagnostic budget.
}

var chainID = regexp.MustCompile(`^[a-z0-9-]{1,64}$`)

// parseChainStreams bounds this diagnostic fixture independently of product
// configuration. Empty retains the historical four streams per Worker.
func parseChainStreams(raw string) (int, error) {
	if raw == "" {
		return 4, nil
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n < 1 || n > 4 {
		return 0, fmt.Errorf("diagnostic streams per Worker must be in [1,4]")
	}
	return n, nil
}

func (s *chainService) StreamingRecognize(stream asrv1.ASRService_StreamingRecognizeServer) error {
	ids := metadata.ValueFromIncomingContext(stream.Context(), "tide-chain-id")
	if len(ids) != 1 || !chainID.MatchString(ids[0]) {
		return fmt.Errorf("invalid diagnostic ID")
	}
	id := ids[0]
	if !s.claimID(id) {
		return fmt.Errorf("diagnostic RPC budget exceeded")
	}
	r := &chainRecord{epoch: s.epoch, events: make([]chainEvent, 0, 8192)}
	ctx := realasr.WithCommandObserver(context.WithValue(stream.Context(), chainRecordKey{}, r), r.observe)
	wrapped := &chainStream{ASRService_StreamingRecognizeServer: stream, ctx: ctx, r: r, digest: sha256.New()}
	err := s.w.StreamingRecognize(wrapped) // Includes actual Engine.Close before returning.
	r.mu.Lock()
	data, writeErr := json.Marshal(map[string]any{"id": id, "pid": os.Getpid(), "epoch": s.epoch, "events": r.events, "dropped": r.dropped, "received_bytes": wrapped.offset, "sha256": fmt.Sprintf("%x", wrapped.digest.Sum(nil)), "eof": wrapped.eof, "terminal": status.Code(err).String()})
	r.mu.Unlock()
	if writeErr == nil {
		writeErr = os.WriteFile(filepath.Join(s.out, id+".json"), data, 0600)
	}
	if writeErr != nil {
		return writeErr
	}
	return err
}

// claimID retains only a bounded identity set, not completed RPC histories.
func (s *chainService) claimID(id string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	limit := s.maxRPCs
	if limit == 0 {
		limit = 8
	}
	if s.ids[id] || len(s.ids) >= limit {
		return false
	}
	s.ids[id] = true
	return true
}

func TestCommandChainWorkerProcess(t *testing.T) {
	out := os.Getenv("TIDE_CHAIN_WORKER_OUT")
	if out == "" {
		t.Skip("explicit diagnostic Worker")
	}
	if err := os.Mkdir(out, 0700); err != nil {
		t.Fatal(err)
	}
	fusion := os.Getenv("TIDE_CHAIN_FUSE_ACCEPT_READY")
	if fusion == "" {
		fusion = "false"
	}
	threads := os.Getenv("TIDE_CHAIN_THREADS")
	if threads == "" {
		threads = "2"
	}
	streams, err := parseChainStreams(os.Getenv("TIDE_CHAIN_STREAMS_PER_WORKER"))
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := parseConfig([]string{"-model-dir=" + os.Getenv("TIDE_SHERPA_MODEL_DIR"), "-model-lifecycle=shared", fmt.Sprintf("-max-sessions=%d", streams), "-max-audio-bytes=3840000", "-segment-audio-bytes=640000", "-threads=" + threads, "-result-input-anchors", "-fuse-accept-ready=" + fusion}, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	limits, ecfg, err := sharedLimits(cfg)
	if err != nil {
		t.Fatal(err)
	}
	factory, err := native.NewSharedFactory(cfg.model)
	if err != nil {
		t.Fatal(err)
	}
	registry := telemetry.NewRegistry()
	m := newSharedMetrics(registry)
	ecfg.Observe = m.observe
	e, err := realasr.StartExecutor(t.Context(), ecfg, factory)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		e.Abort(nil)
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := e.Wait(ctx); err != nil {
			t.Error(err)
		}
	}()
	m.executor = e
	metrics, err := telemetry.Listen("127.0.0.1:0", registry)
	if err != nil {
		t.Fatal(err)
	}
	defer metrics.Close()
	w, err := realasr.NewSegmented(limits, 640000, func(ctx context.Context) (realasr.SegmentedEngine, error) {
		start := time.Now()
		h, err := e.Open(ctx)
		if r, _ := ctx.Value(chainRecordKey{}).(*chainRecord); r != nil {
			r.add(chainEvent{Kind: "open", Begin: r.ns(start), At: r.ns(time.Now()), Failed: err != nil})
		}
		return h, err
	})
	if err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer(grpc.WaitForHandlers(true))
	defer server.Stop()
	asrv1.RegisterASRServiceServer(server, &chainService{w: w, epoch: time.Now(), out: out, ids: make(map[string]bool)})
	done := make(chan error, 1)
	go func() { done <- server.Serve(listener) }()
	writeGatewayJSON(t, filepath.Join(out, "ready.json"), map[string]any{"address": listener.Addr().String(), "metrics_url": "http://" + metrics.Addr + "/metrics", "pid": os.Getpid(), "fuse_accept_ready": ecfg.FuseAcceptReady, "max_sessions": ecfg.MaxSessions, "threads": cfg.model.Threads})
	_, _ = io.Copy(io.Discard, os.Stdin)
	server.GracefulStop()
	if err := <-done; err != nil && err != grpc.ErrServerStopped {
		t.Error(err)
	}
	snapshot := e.Snapshot()
	e.StopAccepting()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := e.Wait(ctx); err != nil {
		t.Fatal(err)
	}
	writeGatewayJSON(t, filepath.Join(out, "closed.json"), map[string]any{"snapshot": snapshot, "actual_model_close_completed": true})
}

type chainWrite struct {
	Offset           uint64
	Start, End, Plan int64
}
type chainResult struct {
	Seq, Offset           uint64
	Origin, Segment, Text string
	Final                 bool
	At                    int64
}
type chainCase struct {
	ID               string
	Worker           int
	Writes           []chainWrite
	Results          []chainResult
	EOF              bool
	Error, SendError string
	EndStart         int64
}
type chainChild struct {
	cmd     *exec.Cmd
	pipe    io.WriteCloser
	address string
	metrics string
}

func startChainChild(t *testing.T, ctx context.Context, out string) *chainChild {
	return startChainChildTest(t, ctx, out, "TestCommandChainWorkerProcess", "100s")
}

// startChainChildTest selects an explicit test-only Worker entry point.
func startChainChildTest(t *testing.T, ctx context.Context, out, test, timeout string) *chainChild {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(ctx, exe, "-test.run=^"+test+"$", "-test.v", "-test.timeout="+timeout)
	cmd.Env = append(os.Environ(), "TIDE_CHAIN_WORKER_OUT="+out)
	log, err := os.Create(out + ".log")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { log.Close() })
	cmd.Stdout, cmd.Stderr = log, log
	pipe, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err = cmd.Start(); err != nil {
		t.Fatal(err)
	}
	c := &chainChild{cmd: cmd, pipe: pipe}
	t.Cleanup(func() {
		if cmd.ProcessState == nil {
			cmd.Process.Kill()
			cmd.Wait()
		}
	})
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		data, err := os.ReadFile(filepath.Join(out, "ready.json"))
		if err == nil {
			var r struct {
				Address    string
				MetricsURL string `json:"metrics_url"`
			}
			if json.Unmarshal(data, &r) == nil && r.Address != "" {
				c.address = r.Address
				c.metrics = r.MetricsURL
				return c
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("diagnostic Worker did not start")
	return nil
}

func runChainWave(t *testing.T, ctx context.Context, clients []asrv1.ASRServiceClient, pcm []byte, realtime bool, phase string, epoch time.Time, streamsPerWorker int) []chainCase {
	t.Helper()
	rows := make([]chainCase, len(clients)*streamsPerWorker)
	planned := time.Now().Add(time.Second)
	var wg sync.WaitGroup
	for i := range rows {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ctx, cancel := context.WithCancel(ctx)
			defer cancel()
			row := &rows[i]
			row.ID = fmt.Sprintf("%s-%03d", phase, i)
			row.Worker = i / streamsPerWorker
			stream, err := clients[row.Worker].StreamingRecognize(metadata.AppendToOutgoingContext(ctx, "tide-chain-id", row.ID))
			if err != nil {
				row.Error = err.Error()
				return
			}
			sent := make(chan struct{})
			go func() {
				defer close(sent)
				for offset := 0; offset < len(pcm); offset += 3200 {
					at := planned
					if realtime {
						at = at.Add(time.Duration(offset) * time.Second / 32000)
					}
					timer := time.NewTimer(max(0, time.Until(at)))
					select {
					case <-timer.C:
					case <-ctx.Done():
						timer.Stop()
						row.SendError = ctx.Err().Error()
						return
					}
					start := time.Now()
					err := stream.Send(&asrv1.StreamingRecognizeRequest{Data: pcm[offset : offset+3200]})
					row.Writes = append(row.Writes, chainWrite{uint64(offset), start.Sub(epoch).Nanoseconds(), time.Since(epoch).Nanoseconds(), at.Sub(epoch).Nanoseconds()})
					if err != nil {
						row.SendError = err.Error()
						return
					}
				}
				row.EndStart = time.Since(epoch).Nanoseconds()
				if err := stream.CloseSend(); err != nil {
					row.SendError = err.Error()
				}
			}()
			for {
				resp, err := stream.Recv()
				at := time.Now()
				if err != nil {
					row.EOF = err == io.EOF
					if !row.EOF {
						row.Error = err.Error()
					}
					break
				}
				a := resp.GetInputAnchor()
				if len(row.Results) >= 4096 {
					row.Error = "client result budget exhausted"
					cancel()
					break
				}
				row.Results = append(row.Results, chainResult{uint64(len(row.Results) + 1), a.GetEndOffset(), a.GetOrigin().String(), resp.GetSegmentId(), resp.GetText(), resp.GetIsFinal(), at.Sub(epoch).Nanoseconds()})
			}
			<-sent
		}()
	}
	wg.Wait()
	return rows
}

func TestRealCommandChain(t *testing.T) {
	out := os.Getenv("TIDE_CHAIN_OUT")
	if out == "" {
		t.Skip("explicit finite command-chain probe")
	}
	streams, err := parseChainStreams(os.Getenv("TIDE_CHAIN_STREAMS_PER_WORKER"))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(out, 0700); err != nil {
		t.Fatal(err)
	}
	pcm, err := os.ReadFile(os.Getenv("TIDE_SOAK_PCM"))
	if err != nil || len(pcm) != 640000 {
		t.Fatal("invalid PCM", err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	var children []*chainChild
	var clients []asrv1.ASRServiceClient
	for i := 0; i < 2; i++ {
		p := startChainChild(t, ctx, filepath.Join(out, fmt.Sprintf("worker-%02d", i)))
		children = append(children, p)
		clients = append(clients, sharedClient(t, p.address))
	}
	epoch := time.Now()
	warm := runChainWave(t, ctx, clients, pcm, false, "warmup", epoch, streams)
	writeGatewayJSON(t, filepath.Join(out, "warmup.json"), warm)
	// Opt-in resource sampling keeps historical command-chain probes comparable.
	var stopSample context.CancelFunc
	var sampled chan error
	if enabled, _ := strconv.ParseBool(os.Getenv("TIDE_CHAIN_RESOURCES")); enabled {
		sampleCtx, stop := context.WithCancel(ctx)
		stopSample, sampled = stop, make(chan error, 1)
		defer stop()
		go func() {
			sampled <- sampleChainResources(sampleCtx, out, []string{children[0].metrics, children[1].metrics})
		}()
	}
	rows := runChainWave(t, ctx, clients, pcm, true, "formal", epoch, streams)
	writeGatewayJSON(t, filepath.Join(out, "cases.json"), rows)
	if stopSample != nil {
		stopSample()
		if err := <-sampled; err != nil {
			t.Error(err)
		}
	}
	for _, child := range children {
		child.pipe.Close()
		if err := child.cmd.Wait(); err != nil {
			t.Error(err)
		}
	}
}

func TestChainCollectorBound(t *testing.T) {
	r := &chainRecord{}
	for i := 0; i < 8193; i++ {
		r.add(chainEvent{Kind: "command"})
	}
	if len(r.events) != 8192 || r.dropped != 1 {
		t.Fatal(len(r.events), r.dropped)
	}
}

func TestChainStreamLimit(t *testing.T) {
	for raw, want := range map[string]int{"": 4, "1": 1, "3": 3, "4": 4} {
		got, err := parseChainStreams(raw)
		if err != nil || got != want {
			t.Fatalf("%q: got %d, %v", raw, got, err)
		}
	}
	for _, raw := range []string{"0", "-1", "5", "three", "3.0"} {
		if _, err := parseChainStreams(raw); err == nil {
			t.Fatalf("accepted unbounded diagnostic configuration %q", raw)
		}
	}
}
