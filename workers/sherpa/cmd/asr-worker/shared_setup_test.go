package main

import (
	"context"
	"errors"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/secacy/tide-artisan/internal/realasr"
	asrv1 "github.com/secacy/tide-artisan/proto/tide/asr/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func TestSharedConfigValidation(t *testing.T) {
	for _, args := range [][]string{
		{"-model-lifecycle=resident", "-max-sessions=2"}, {"-max-sessions=0"}, {"-max-sessions=-1"},
		{"-shared-sample-bytes=6400"}, {"-model-lifecycle=shared", "-shared-sample-bytes=6399"},
		{"-model-lifecycle=shared", "-segment-audio-bytes=32000", "-observe-segments"},
		{"-fuse-accept-ready"}, {"-model-lifecycle=resident", "-fuse-accept-ready"},
	} {
		if _, err := parseConfig(append([]string{"-model-dir=x"}, args...), io.Discard); err == nil {
			t.Fatal(args)
		}
	}
	cfg, err := parseConfig([]string{"-model-dir=x", "-model-lifecycle=shared", "-max-sessions=3", "-result-input-anchors"}, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	limits, executor, err := sharedLimits(cfg)
	if err != nil || limits.MaxSessions != 3 || executor.MaxSessions != 3 || executor.MaxRetainedSampleBytes != 19200 || !limits.EmitInputAnchors {
		t.Fatal(limits, executor, err)
	}
	if cfg.fuseAcceptReady || executor.FuseAcceptReady {
		t.Fatal("fusion enabled by default")
	}
	cfg, err = parseConfig([]string{"-model-dir=x", "-model-lifecycle=shared", "-max-sessions=4", "-fuse-accept-ready"}, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	_, executor, err = sharedLimits(cfg)
	if err != nil || !executor.FuseAcceptReady || executor.MaxSessions != 4 || executor.MaxRetainedSampleBytes != 25600 {
		t.Fatal(executor, err)
	}
}

// sharedServeModel deliberately blocks actual cleanup; this verifies that
// failure/shutdown cancels network I/O before waiting for native cleanup.
type sharedServeModel struct {
	opened        chan int
	canceled      chan struct{}
	release       chan struct{}
	count, closes atomic.Int32
	fault         bool
}

func (m *sharedServeModel) OpenStream(ctx context.Context) (realasr.Engine, error) {
	id := int(m.count.Add(1))
	if id == 1 {
		context.AfterFunc(ctx, func() { close(m.canceled) })
	}
	m.opened <- id
	return &sharedServeEngine{model: m, id: id}, nil
}
func (m *sharedServeModel) Close() { m.closes.Add(1) }

type sharedServeEngine struct {
	model *sharedServeModel
	id    int
}

func (s *sharedServeEngine) Accept([]float32) error {
	if s.id == 2 && s.model.fault {
		return realasr.ErrExecutorFault
	}
	return nil
}
func (*sharedServeEngine) Ready() (bool, error)    { return false, nil }
func (*sharedServeEngine) Decode() error           { return nil }
func (*sharedServeEngine) Result() (string, error) { return "", nil }
func (*sharedServeEngine) Finish() error           { return nil }
func (s *sharedServeEngine) Close() {
	if s.id == 1 {
		<-s.model.release
	}
}

func TestSharedServeCancelsNetworkBeforeActualCleanup(t *testing.T) {
	for _, fault := range []bool{false, true} {
		t.Run(map[bool]string{false: "shutdown", true: "model_fault"}[fault], func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			m := &sharedServeModel{opened: make(chan int, 4), canceled: make(chan struct{}), release: make(chan struct{}), fault: fault}
			var release sync.Once
			defer release.Do(func() { close(m.release) })
			e, err := realasr.StartExecutor(ctx, realasr.ExecutorConfig{MaxSessions: 2, MaxChunkSamples: 1600, MaxRetainedSampleBytes: 12800, MaxTextBytes: 4096}, func(context.Context) (realasr.SharedModel, error) { return m, nil })
			if err != nil {
				t.Fatal(err)
			}
			defer func() { release.Do(func() { close(m.release) }); e.Abort(nil); _ = e.Wait(context.Background()) }()
			w, err := realasr.New(realasr.Config{MaxSessions: 2}, func(ctx context.Context) (realasr.Engine, error) { return e.Open(ctx) })
			if err != nil {
				t.Fatal(err)
			}
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			defer listener.Close()
			server := grpc.NewServer(grpc.WaitForHandlers(true))
			asrv1.RegisterASRServiceServer(server, w)
			serviceCtx, stop := context.WithCancel(ctx)
			defer stop()
			done := make(chan error, 1)
			go func() { done <- serveShared(serviceCtx, server, listener, 20*time.Millisecond, e) }()
			conn, err := grpc.NewClient("passthrough:///"+listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			client := asrv1.NewASRServiceClient(conn)
			_, err = client.StreamingRecognize(ctx)
			if err != nil {
				t.Fatal(err)
			}
			select {
			case <-m.opened:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			if fault {
				b, err := client.StreamingRecognize(ctx)
				if err != nil {
					t.Fatal(err)
				}
				if err := b.Send(&asrv1.StreamingRecognizeRequest{Data: []byte{1, 0}}); err != nil {
					t.Fatal(err)
				}
			} else {
				stop()
			}
			select {
			case <-m.canceled:
			case <-ctx.Done():
				t.Fatal("network cancellation waited behind cleanup")
			}
			select {
			case err := <-done:
				t.Fatal("returned before actual cleanup", err)
			default:
			}
			release.Do(func() { close(m.release) })
			select {
			case err := <-done:
				if err == nil || (fault && !errors.Is(err, realasr.ErrExecutorFault)) {
					t.Fatal(err)
				}
			case <-ctx.Done():
				t.Fatal("service did not join owner/handlers")
			}
			if m.closes.Load() != 1 || e.Snapshot().Sessions != 0 {
				t.Fatal("model not finally released")
			}
		})
	}
}

func TestSharedExecutorMetricsBoundedLabels(t *testing.T) {
	registry := prometheus.NewRegistry()
	metrics := newSharedMetrics(registry)
	at := time.Now()
	metrics.observe(realasr.ExecutorObservation{Kind: "decode_snapshot", EnqueuedAt: at, StartedAt: at.Add(time.Millisecond), FinishedAt: at.Add(3 * time.Millisecond)})
	metrics.observe(realasr.ExecutorObservation{Kind: "accept", EnqueuedAt: at, FinishedAt: at.Add(time.Second), Skipped: true, Failed: true})
	families, err := registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	seen := 0
	for _, f := range families {
		if f.GetName() == "tide_asr_executor_queue_seconds" || f.GetName() == "tide_asr_executor_execution_seconds" {
			seen++
			if len(f.Metric) != 1 || f.Metric[0].Histogram.GetSampleCount() != 1 {
				t.Fatal(f)
			}
			for _, label := range f.Metric[0].Label {
				if label.GetName() != "command" {
					t.Fatal("unbounded label", label)
				}
			}
		}
	}
	if seen != 2 {
		t.Fatal(seen)
	}
}

func TestReplayCLIRequiresSharedSegmentedUnfusedMode(t *testing.T) {
	for _, args := range [][]string{{"-model-dir=x", "-enable-replay"}, {"-model-dir=x", "-enable-replay", "-model-lifecycle=shared"}, {"-model-dir=x", "-enable-replay", "-model-lifecycle=shared", "-segment-audio-bytes=640000", "-fuse-accept-ready"}} {
		if _, err := parseConfig(args, io.Discard); err == nil {
			t.Fatal("accepted invalid replay CLI", args)
		}
	}
	cfg, err := parseConfig([]string{"-model-dir=x", "-enable-replay", "-model-lifecycle=shared", "-segment-audio-bytes=640000"}, io.Discard)
	if err != nil || !cfg.enableReplay {
		t.Fatal(cfg, err)
	}
}
