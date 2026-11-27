package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/secacy/tide-artisan/internal/telemetry"
	asrv1 "github.com/secacy/tide-artisan/proto/tide/asr/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

// TestGatewayCommandWorkerProcess uses production shared assembly with a
// test-only stream wrapper. Owner callbacks never write files or the network.
func TestGatewayCommandWorkerProcess(t *testing.T) {
	out := os.Getenv("TIDE_CHAIN_WORKER_OUT")
	if out == "" {
		t.Skip("explicit command-linked Worker")
	}
	if err := os.Mkdir(out, 0700); err != nil {
		t.Fatal(err)
	}
	file, err := os.Create(filepath.Join(out, "server.log"))
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	logger := slog.New(slog.NewJSONHandler(file, nil))
	cfg, err := parseConfig([]string{"-model-dir=" + os.Getenv("TIDE_SHERPA_MODEL_DIR"), "-model-lifecycle=shared", "-max-sessions=4", "-threads=2", "-fuse-accept-ready=false", "-max-audio-bytes=3840000", "-segment-audio-bytes=640000", "-result-input-anchors"}, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	registry := telemetry.NewRegistry()
	m := newSharedMetrics(registry)
	w, limits, e, err := configuredSharedWorker(t.Context(), cfg, logger, m)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		e.Abort(nil)
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := e.Wait(ctx); err != nil {
			t.Error(err)
		} else {
			logger.Info("model_closed", "model_id", 1)
		}
	}()
	metrics, err := telemetry.Listen("127.0.0.1:0", registry)
	if err != nil {
		t.Fatal(err)
	}
	defer metrics.Close()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer(grpc.WaitForHandlers(true))
	defer server.Stop()
	asrv1.RegisterASRServiceServer(server, &chainService{w: w, epoch: time.Now(), out: out, ids: make(map[string]bool), maxRPCs: 24})
	done := make(chan error, 1)
	go func() { done <- server.Serve(listener) }()
	logger.Info("listening", "address", listener.Addr().String(), "max_sessions", limits.MaxSessions, "threads", cfg.model.Threads, "model_lifecycle", "shared", "fuse_accept_ready", false)
	writeGatewayJSON(t, filepath.Join(out, "ready.json"), map[string]any{"address": listener.Addr().String(), "metrics_url": "http://" + metrics.Addr + "/metrics", "pid": os.Getpid(), "max_sessions": limits.MaxSessions, "threads": cfg.model.Threads, "fuse_accept_ready": false, "max_diagnostic_rpcs": 24})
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

func TestGatewayDiagnosticIDsConcurrent(t *testing.T) {
	c := &gatewayObservedClient{}
	if c.diagnosticID() != "" || c.nextDiagnostic != 0 {
		t.Fatal("disabled path allocated identity")
	}
	c.commandLinks = true
	ids := make(chan string, 64)
	var wg sync.WaitGroup
	for range 64 {
		wg.Add(1)
		go func() { defer wg.Done(); ids <- c.diagnosticID() }()
	}
	wg.Wait()
	close(ids)
	seen := map[string]bool{}
	for id := range ids {
		if seen[id] || !chainID.MatchString(id) {
			t.Fatal("duplicate/invalid identity", id)
		}
		seen[id] = true
	}
	if len(seen) != 64 {
		t.Fatal(len(seen))
	}
}

type commandMetadataProbe struct {
	asrv1.ASRServiceClient
	values []string
}

func (p *commandMetadataProbe) StreamingRecognize(ctx context.Context, _ ...grpc.CallOption) (asrv1.ASRService_StreamingRecognizeClient, error) {
	md, _ := metadata.FromOutgoingContext(ctx)
	p.values = md.Get("tide-chain-id")
	return nil, errors.New("diagnostic metadata probe")
}

func TestGatewayDiagnosticMetadataOptIn(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		probe := &commandMetadataProbe{}
		c := &gatewayObservedClient{client: probe, commandLinks: enabled}
		if _, err := c.StreamingRecognize(t.Context()); err == nil {
			t.Fatal("expected probe error")
		}
		if enabled && (len(probe.values) != 1 || !chainID.MatchString(probe.values[0])) {
			t.Fatal(probe.values)
		}
		if !enabled && len(probe.values) != 0 {
			t.Fatal("disabled observer changed metadata")
		}
	}
}

func TestGatewayChainIdentityBudget(t *testing.T) {
	for _, limit := range []int{0, 24} {
		s := &chainService{ids: map[string]bool{}, maxRPCs: limit}
		var successes atomic.Int32
		var wg sync.WaitGroup
		for i := range 64 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				if s.claimID(fmt.Sprintf("rpc-%03d", i)) {
					successes.Add(1)
				}
			}()
		}
		wg.Wait()
		want := limit
		if want == 0 {
			want = 8
		}
		if int(successes.Load()) != want || len(s.ids) != want {
			t.Fatal(successes.Load(), len(s.ids), want)
		}
		for id := range s.ids {
			if s.claimID(id) {
				t.Fatal("identity reused")
			}
			break
		}
	}
}
