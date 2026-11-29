package main

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"hash"
	"io"
	"log/slog"
	"net"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/secacy/tide-artisan/internal/realasr"
	"github.com/secacy/tide-artisan/internal/telemetry"
	asrv1 "github.com/secacy/tide-artisan/proto/tide/asr/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// loadedCommandService retains a fixed number of histories, flushing only after
// every handler exits. A killed process may lose its histories; never synthesize them.
type loadedCommandService struct {
	asrv1.UnimplementedASRServiceServer
	w       asrv1.ASRServiceServer
	epoch   time.Time
	mu      sync.Mutex
	records map[string]*loadedCommandHistory
}

// loadedCommandHistory belongs to one physical RPC. Base is absolute, Received
// counts PCM bytes only; SHA excludes Start/Fence. Read after handler join.
type loadedCommandHistory struct {
	*chainRecord
	Base     uint64 `json:"base"`
	Received uint64 `json:"received_bytes"`
	SHA      string `json:"sha256"`
	Terminal string `json:"terminal"`
	EOF      bool   `json:"eof"`
}

// claim atomically reserves an identity for the entire fixture lifetime.
func (s *loadedCommandService) claim(id string) (*loadedCommandHistory, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !chainID.MatchString(id) || s.records[id] != nil || len(s.records) >= 16 {
		return nil, fmt.Errorf("invalid, duplicate or exhausted command identity")
	}
	r := &loadedCommandHistory{chainRecord: &chainRecord{epoch: s.epoch, limit: 16384}}
	s.records[id] = r
	return r, nil
}
func (s *loadedCommandService) StreamingRecognize(stream asrv1.ASRService_StreamingRecognizeServer) error {
	ids := metadata.ValueFromIncomingContext(stream.Context(), "tide-chain-id")
	if len(ids) != 1 {
		return fmt.Errorf("exactly one command identity required")
	}
	r, err := s.claim(ids[0])
	if err != nil {
		return err
	}
	ctx := realasr.WithCommandObserver(stream.Context(), r.observe)
	wrapped := &loadedCommandStream{ASRService_StreamingRecognizeServer: stream, ctx: ctx, r: r, digest: sha256.New()}
	err = s.w.StreamingRecognize(wrapped)
	r.SHA = fmt.Sprintf("%x", wrapped.digest.Sum(nil))
	r.Terminal = status.Code(err).String()
	return err
}

// flush is called after gRPC handler join, never concurrently with observe.
func (s *loadedCommandService) flush(out string) error {
	for id, r := range s.records {
		data, err := json.Marshal(map[string]any{"id": id, "pid": os.Getpid(), "epoch": s.epoch, "base": r.Base, "events": r.events, "dropped": r.dropped, "limit": 16384, "received_bytes": r.Received, "sha256": r.SHA, "eof": r.EOF, "terminal": r.Terminal})
		if err == nil {
			err = os.WriteFile(filepath.Join(out, id+".json"), data, 0600)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// loadedCommandStream observes protocol boundaries without changing frames.
// offset begins at ReplayStart.BaseOffset; seq excludes control responses.
type loadedCommandStream struct {
	asrv1.ASRService_StreamingRecognizeServer
	ctx    context.Context
	r      *loadedCommandHistory
	digest hash.Hash
	offset uint64
	seq    uint64 // Counts text responses, excluding Ready/FenceAck.
}

func (s *loadedCommandStream) Context() context.Context { return s.ctx }
func (s *loadedCommandStream) Recv() (*asrv1.StreamingRecognizeRequest, error) {
	req, err := s.ASRService_StreamingRecognizeServer.Recv()
	at := s.r.ns(time.Now())
	if err == io.EOF {
		s.r.EOF = true
		s.r.add(chainEvent{Kind: "eof", At: at, Offset: s.offset})
	}
	if err != nil {
		return req, err
	}
	switch {
	case req.GetStart() != nil:
		s.offset = req.GetStart().GetBaseOffset()
		s.r.Base = s.offset
		s.r.add(chainEvent{Kind: "start", At: at, Offset: s.offset})
	case req.GetFence() != nil:
		f := req.GetFence()
		s.r.add(chainEvent{Kind: "fence", At: at, Offset: f.GetEndOffset(), Seq: f.GetId()})
	default:
		data := req.GetData()
		s.offset += uint64(len(data))
		s.r.Received += uint64(len(data))
		_, _ = s.digest.Write(data)
		s.r.add(chainEvent{Kind: "audio", At: at, Offset: s.offset, Bytes: len(data)})
	}
	return req, nil
}
func (s *loadedCommandStream) Send(resp *asrv1.StreamingRecognizeResponse) error {
	e := chainEvent{Kind: "send", Begin: s.r.ns(time.Now())}
	switch {
	case resp.GetReady() != nil:
		e.Name = "ready"
		e.Offset = resp.GetReady().GetBaseOffset()
	case resp.GetFenceAck() != nil:
		e.Name = "fence_ack"
		e.Seq = resp.GetFenceAck().GetId()
		e.Offset = resp.GetFenceAck().GetEndOffset()
	default:
		s.seq++
		a := resp.GetInputAnchor()
		e.Name = "text"
		e.Seq = s.seq
		e.Offset = a.GetEndOffset()
		e.Origin = a.GetOrigin().String()
		e.Final = resp.GetIsFinal()
		e.Segment = resp.GetSegmentId()
		e.Revision = resp.GetRevision()
	}
	err := s.ASRService_StreamingRecognizeServer.Send(resp)
	e.At = s.r.ns(time.Now())
	e.Failed = err != nil
	s.r.add(e)
	return err
}

// startLoadedCommandWorker launches the test-only assembly; the fixture owns
// its signals, Wait and logs exactly as for the non-diagnostic Worker process.
func startLoadedCommandWorker(t *testing.T, model, out string) *realWorkerProcess {
	t.Helper()
	bin, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(bin, "-test.run=^TestLoadedCommandWorkerChild$", "-test.v", "-test.timeout=9m")
	cmd.Env = append(os.Environ(), "TIDE_LOADED_COMMAND_WORKER="+out, "TIDE_SHERPA_MODEL_DIR="+model)
	return startWorkerCommand(t, cmd, out)
}

// TestLoadedCommandWorkerChild uses the same production assembly and limits as
// the loaded fixture; only the explicit diagnostic plan selects this process.
func TestLoadedCommandWorkerChild(t *testing.T) {
	out := os.Getenv("TIDE_LOADED_COMMAND_WORKER")
	if out == "" {
		t.Skip("explicit loaded command Worker")
	}
	ctx, cancel := signal.NotifyContext(t.Context(), syscall.SIGTERM, os.Interrupt)
	defer cancel()
	logger := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	cfg, err := parseConfig([]string{"-model-dir=" + os.Getenv("TIDE_SHERPA_MODEL_DIR"), "-model-lifecycle=shared", "-max-sessions=2", "-threads=2", "-max-audio-bytes=19200000", "-segment-audio-bytes=640000", "-enable-replay", "-result-input-anchors", "-fuse-accept-ready=false"}, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	reg := telemetry.NewRegistry()
	w, limits, executor, err := configuredSharedWorker(ctx, cfg, logger, newSharedMetrics(reg))
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		executor.StopAccepting()
		if err := executor.Wait(context.Background()); err != nil {
			t.Error(err)
		}
		logger.Info("model_closed", "model_id", 1)
	}()
	metrics, err := telemetry.Listen("127.0.0.1:0", reg)
	if err != nil {
		executor.Abort(err)
		t.Fatal(err)
	}
	defer metrics.Close()
	logger.Info("metrics_listening", "address", metrics.Addr)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		executor.Abort(err)
		t.Fatal(err)
	}
	defer listener.Close()
	service := &loadedCommandService{w: w, epoch: time.Now(), records: map[string]*loadedCommandHistory{}}
	server := grpc.NewServer(grpc.MaxRecvMsgSize(4096), grpc.WaitForHandlers(true))
	asrv1.RegisterASRServiceServer(server, service)
	logger.Info("listening", "address", listener.Addr().String(), "replay_profile", limits.ReplayProfile, "max_sessions", limits.MaxSessions, "threads", cfg.model.Threads)
	if err := serveShared(ctx, server, listener, 5*time.Second, executor); err != nil {
		t.Error(err)
	}
	if err := service.flush(out); err != nil {
		t.Error(err)
	}
}

// loadedProtocolStream runs the real protocol and Executor against a controlled engine.
type loadedProtocolStream struct {
	asrv1.ASRService_StreamingRecognizeServer
	ctx      context.Context
	requests []*asrv1.StreamingRecognizeRequest
	sent     []*asrv1.StreamingRecognizeResponse
}

func (s *loadedProtocolStream) Context() context.Context { return s.ctx }
func (s *loadedProtocolStream) Recv() (*asrv1.StreamingRecognizeRequest, error) {
	if len(s.requests) == 0 {
		return nil, io.EOF
	}
	r := s.requests[0]
	s.requests = s.requests[1:]
	return r, nil
}
func (s *loadedProtocolStream) Send(r *asrv1.StreamingRecognizeResponse) error {
	s.sent = append(s.sent, r)
	return nil
}
func TestLoadedCommandsFollowActualReplayAndExecutor(t *testing.T) {
	m := &sharedServeModel{opened: make(chan int, 4), canceled: make(chan struct{}), release: make(chan struct{})}
	close(m.release)
	e, err := realasr.StartExecutor(t.Context(), realasr.ExecutorConfig{MaxSessions: 2, MaxChunkSamples: 1600, MaxRetainedSampleBytes: 12800, MaxTextBytes: 4096}, func(context.Context) (realasr.SharedModel, error) { return m, nil })
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		e.StopAccepting()
		if err := e.Wait(context.Background()); err != nil {
			t.Error(err)
		}
	}()
	profile := fmt.Sprintf("%064d", 1)
	w, err := realasr.NewSegmented(realasr.Config{MaxSessions: 2, MaxAudioBytes: 1920000, MaxChunkBytes: 3200, MaxTextBytes: 4096, ReplayProfile: profile, EmitInputAnchors: true}, 640000, e.Open)
	if err != nil {
		t.Fatal(err)
	}
	s := &loadedCommandService{w: w, epoch: time.Now(), records: map[string]*loadedCommandHistory{}}
	pcm := make([]byte, 3200)
	pcm[0] = 42
	stream := &loadedProtocolStream{ctx: metadata.NewIncomingContext(t.Context(), metadata.Pairs("tide-chain-id", "rpc-001")), requests: []*asrv1.StreamingRecognizeRequest{{Start: &asrv1.ReplayStart{Profile: profile, BaseOffset: 640000, SegmentBytes: 640000}}, {Data: pcm}, {Fence: &asrv1.ReplayFence{Id: 7, EndOffset: 643200}}}}
	if err := s.StreamingRecognize(stream); err != nil {
		t.Fatal(err)
	}
	r := s.records["rpc-001"]
	if r.Base != 640000 || r.Received != 3200 || r.SHA != fmt.Sprintf("%x", sha256.Sum256(pcm)) || !r.EOF || r.Terminal != "OK" {
		t.Fatalf("bad history %+v", r)
	}
	audio, commands, text, control := 0, 0, 0, 0
	session := uint64(0)
	for _, v := range r.events {
		switch v.Kind {
		case "audio":
			audio++
			if v.Offset != 643200 || v.Bytes != 3200 {
				t.Fatal(v)
			}
		case "command":
			commands++
			if v.Session == 0 || v.Command == 0 {
				t.Fatal(v)
			}
			if session != 0 && session != v.Session {
				t.Fatal("cross-session command")
			}
			session = v.Session
		case "send":
			if v.Name == "text" {
				text++
				if v.Seq != uint64(text) || v.Segment != "2" || v.Revision == 0 {
					t.Fatal(v)
				}
			} else {
				control++
			}
		}
	}
	if audio != 1 || commands == 0 || text != 1 || control != 2 {
		t.Fatal(audio, commands, text, control)
	}
	if _, err := s.claim("rpc-001"); err == nil {
		t.Fatal("reused identity")
	}
	out := t.TempDir()
	if err := s.flush(out); err != nil {
		t.Fatal(err)
	}
	if _, err := os.ReadFile(filepath.Join(out, "rpc-001.json")); err != nil {
		t.Fatal(err)
	}
}
func TestLoadedCommandsMetadataAndFixedBudgets(t *testing.T) {
	s := &loadedCommandService{epoch: time.Now(), records: map[string]*loadedCommandHistory{}}
	if err := s.StreamingRecognize(&loadedProtocolStream{ctx: t.Context()}); err == nil || len(s.records) != 0 {
		t.Fatal("missing metadata consumed budget")
	}
	for i := 0; i < 16; i++ {
		if _, err := s.claim(fmt.Sprintf("rpc-%03d", i)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.claim("warm-999"); err == nil {
		t.Fatal("unbounded histories")
	}
	r := s.records["rpc-000"]
	for i := 0; i < 16385; i++ {
		r.add(chainEvent{Kind: "command"})
	}
	if len(r.events) != 16384 || r.dropped != 1 {
		t.Fatal("event budget")
	}
	for _, enabled := range []bool{false, true} {
		probe := &commandMetadataProbe{}
		o := &loadedObserver{bindings: map[string]*loadedBinding{}, log: &failoverRPCLog{epoch: time.Now()}}
		c := &loadedObservedClient{ASRServiceClient: probe, worker: 4, obs: o, commandLinks: enabled}
		for i := 1; i <= 2; i++ {
			_, _ = c.StreamingRecognize(t.Context())
			b := o.bindings[bindingKey(4, i)]
			if enabled {
				want := fmt.Sprintf("rpc-%03d", i)
				if len(probe.values) != 1 || probe.values[0] != want || b.DiagnosticID != want {
					t.Fatal(probe.values, b)
				}
			} else if len(probe.values) != 0 || b.DiagnosticID != "" {
				t.Fatal("disabled metadata changed")
			}
		}
	}
}

func TestLoadedCommandIdentityClaimsAreAtomic(t *testing.T) {
	for _, same := range []bool{false, true} {
		s := &loadedCommandService{epoch: time.Now(), records: map[string]*loadedCommandHistory{}}
		barrier := make(chan struct{})
		var wg sync.WaitGroup
		var accepted atomic.Int32
		for i := 0; i < 32; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				<-barrier
				id := fmt.Sprintf("rpc-%03d", i)
				if same {
					id = "rpc-same"
				}
				if _, err := s.claim(id); err == nil {
					accepted.Add(1)
				}
			}(i)
		}
		close(barrier)
		wg.Wait()
		want := int32(16)
		if same {
			want = 1
		}
		if accepted.Load() != want || len(s.records) != int(want) {
			t.Fatal(same, accepted.Load(), len(s.records))
		}
	}
}
