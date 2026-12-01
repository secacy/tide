package gateway

import (
	"context"
	"io"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/secacy/tide-artisan/internal/workerpool"
	asrv1 "github.com/secacy/tide-artisan/proto/tide/asr/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type timedReplayServer struct {
	decodeUs uint64
	fenceUs  uint64
	failOn   uint64 // if >0, return Unavailable when receiving audio reaching this offset
	gate     chan struct{}
	entered  chan struct{}
}

type timedReplayRPC struct {
	grpc.ClientStream
	ctx                context.Context
	srv                *timedReplayServer
	out                chan memoryResult
	start, n, revision uint64
	segment            uint64
	gatedOnce          bool
}

func (m *timedReplayServer) StreamingRecognize(ctx context.Context, _ ...grpc.CallOption) (grpc.BidiStreamingClient[asrv1.StreamingRecognizeRequest, asrv1.StreamingRecognizeResponse], error) {
	return &timedReplayRPC{ctx: ctx, srv: m, out: make(chan memoryResult, 64)}, nil
}

func (s *timedReplayRPC) emit(r *asrv1.StreamingRecognizeResponse) {
	select {
	case s.out <- memoryResult{r: r}:
	case <-s.ctx.Done():
	}
}

func (s *timedReplayRPC) Send(r *asrv1.StreamingRecognizeRequest) error {
	if r.Start != nil {
		s.start = r.Start.BaseOffset
		s.n = r.Start.BaseOffset
		s.segment = s.start/16 + 1
		s.emit(&asrv1.StreamingRecognizeResponse{
			Ready: &asrv1.ReplayReady{
				Profile:       r.Start.Profile,
				BaseOffset:    r.Start.BaseOffset,
				SegmentBytes:  16,
				MaxAudioBytes: 128,
				MaxChunkBytes: 3200,
			},
		})
		return nil
	}
	if r.Fence != nil {
		if s.srv.gate != nil && !s.gatedOnce {
			s.gatedOnce = true
			if s.srv.entered != nil {
				close(s.srv.entered)
			}
			select {
			case <-s.srv.gate:
			case <-s.ctx.Done():
				return s.ctx.Err()
			}
		}
		s.emit(&asrv1.StreamingRecognizeResponse{
			FenceAck: &asrv1.ReplayFence{Id: r.Fence.Id, EndOffset: r.Fence.EndOffset},
			Timing:   &asrv1.WorkerTiming{FenceQueueWaitUs: s.srv.fenceUs},
		})
		return nil
	}
	s.n += uint64(len(r.Data))
	if s.srv.failOn > 0 && s.n >= s.srv.failOn {
		return status.Error(codes.Unavailable, "boom")
	}
	s.revision++
	s.emit(&asrv1.StreamingRecognizeResponse{
		SegmentId:   "1",
		Text:        "ok",
		Revision:    s.revision,
		InputAnchor: &asrv1.ResultInputAnchor{EndOffset: s.n, Origin: asrv1.ResultInputAnchor_AUDIO_CHUNK},
		Timing: &asrv1.WorkerTiming{
			DecodeCount:      1,
			DecodeSumTotalUs: s.srv.decodeUs,
			DecodeMaxTotalUs: s.srv.decodeUs,
		},
	})
	return nil
}

func (s *timedReplayRPC) CloseSend() error {
	s.revision++
	s.emit(&asrv1.StreamingRecognizeResponse{
		SegmentId:   "1",
		Text:        "ok",
		IsFinal:     true,
		Revision:    s.revision,
		InputAnchor: &asrv1.ResultInputAnchor{EndOffset: s.n, Origin: asrv1.ResultInputAnchor_INPUT_END},
		Timing: &asrv1.WorkerTiming{
			DecodeCount:      1,
			DecodeSumTotalUs: s.srv.decodeUs,
			DecodeMaxTotalUs: s.srv.decodeUs,
		},
	})
	s.out <- memoryResult{err: io.EOF}
	return nil
}

func (s *timedReplayRPC) Recv() (*asrv1.StreamingRecognizeResponse, error) {
	select {
	case item := <-s.out:
		return item.r, item.err
	case <-s.ctx.Done():
		return nil, s.ctx.Err()
	}
}

func TestWorkerMetricsCollectorAndCatchUpIsolation(t *testing.T) {
	w1 := &timedReplayServer{decodeUs: 45_000, fenceUs: 500, failOn: 8}
	w2 := &timedReplayServer{decodeUs: 10_000, fenceUs: 500, gate: make(chan struct{}), entered: make(chan struct{})}
	pool, err := workerpool.NewFailoverPool([]workerpool.WorkerCapacity{
		{Worker: workerpool.Worker{ID: "worker-1", Client: w1}, Limit: 2},
		{Worker: workerpool.Worker{ID: "worker-2", Client: w2}, Limit: 2},
	})
	if err != nil {
		t.Fatal(err)
	}
	reg := prometheus.NewRegistry()
	gw, err := NewWithFailover(context.Background(), pool, Config{
		V2:      &V2Config{},
		Metrics: NewMetrics(reg),
	}, FailoverConfig{
		Profile:       "p",
		SegmentBytes:  16,
		MaxAudioBytes: 128,
		FenceInterval: 20 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	col := gw.WorkerMetricsCollector()
	if col == nil {
		t.Fatal("expected non-nil WorkerMetricsCollector")
	}
	reg.MustRegister(col)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stream, err := newFailoverStream(ctx, gw.failover, time.Second)
	if err != nil {
		t.Fatal(err)
	}

	// Send chunk 1 (4B) on worker-1 (Active): should record 45ms EWMA on worker-1.
	chunk1 := []byte{1, 2, 3, 4}
	if err := stream.reserve(0, chunk1); err != nil {
		t.Fatal(err)
	}
	if err := stream.admit(); err != nil {
		t.Fatal(err)
	}
	if err := stream.Send(&asrv1.StreamingRecognizeRequest{Data: chunk1}); err != nil {
		t.Fatal(err)
	}
	r1, err := stream.Recv()
	if err != nil {
		t.Fatal(err)
	}
	if err := stream.commit(r1.SegmentId, r1.Revision); err != nil {
		t.Fatal(err)
	}

	snaps := pool.WorkerSnapshots()
	if snaps[0].DecodeSamples != 1 || math.Abs(snaps[0].EWMAMs-45.0) > 1e-6 || snaps[0].ActiveLeases != 1 {
		t.Fatalf("unexpected worker-1 snap after chunk1: %+v", snaps[0])
	}

	// Send chunk 2 (4B): triggers failure on worker-1 -> migrates to worker-2.
	chunk2 := []byte{5, 6, 7, 8}
	if err := stream.reserve(4, chunk2); err != nil {
		t.Fatal(err)
	}
	if err := stream.admit(); err != nil {
		t.Fatal(err)
	}
	if err := stream.Send(&asrv1.StreamingRecognizeRequest{Data: chunk2}); err != nil {
		t.Fatal(err)
	}

	// Wait until worker-2 receives its catchup fence while still migrating.
	<-w2.entered
	snaps = pool.WorkerSnapshots()
	if snaps[0].Health != workerpool.HealthUnhealthy {
		t.Fatalf("worker-1 should be unhealthy after failure: %+v", snaps[0])
	}
	if snaps[1].CatchingUp != 1 {
		t.Fatalf("worker-2 catching_up = %d, want 1 during replay", snaps[1].CatchingUp)
	}
	// Replay samples on worker-2 must NOT have fed into worker-2's EWMA!
	if snaps[1].DecodeSamples != 0 {
		t.Fatalf("replay catchup polluted target worker-2 DecodeSamples=%d", snaps[1].DecodeSamples)
	}

	// Check Prometheus scrape exports all 5 worker metrics cleanly.
	families, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	wantNames := map[string]int{
		"tide_gateway_worker_ewma_ms":              0,
		"tide_gateway_worker_active_leases":        0,
		"tide_gateway_worker_catching_up":          0,
		"tide_gateway_worker_health_state":         0,
		"tide_gateway_worker_decode_samples_total": 0,
	}
	for _, f := range families {
		if _, ok := wantNames[f.GetName()]; ok {
			wantNames[f.GetName()] = len(f.GetMetric())
		}
	}
	for name, n := range wantNames {
		if n != 2 {
			t.Fatalf("metric %s series count = %d, want 2", name, n)
		}
	}

	// Release catchup fence, finish stream, verify catching_up and active_leases return to 0.
	close(w2.gate)
	r2, err := stream.Recv()
	if err != nil {
		t.Fatal(err)
	}
	if err := stream.commit(r2.SegmentId, r2.Revision); err != nil {
		t.Fatal(err)
	}
	if err := stream.CloseSend(); err != nil {
		t.Fatal(err)
	}
	rf, err := stream.Recv()
	if err != nil || !rf.IsFinal {
		t.Fatalf("expected final, got %+v err=%v", rf, err)
	}
	if err := stream.commit(rf.SegmentId, rf.Revision); err != nil {
		t.Fatal(err)
	}
	if _, err := stream.Recv(); err != io.EOF {
		t.Fatalf("expected EOF, got %v", err)
	}
	<-stream.done

	snaps = pool.WorkerSnapshots()
	for _, s := range snaps {
		if s.ActiveLeases != 0 || s.CatchingUp != 0 {
			t.Fatalf("resource leak after stream exit: %+v", s)
		}
	}
	// After catchup completed, the Active final decode on worker-2 should now be observed (1 sample = 10ms).
	if snaps[1].DecodeSamples == 0 || math.Abs(snaps[1].EWMAMs-10.0) > 1e-6 {
		t.Fatalf("expected post-catchup Active decode on worker-2 to update EWMA=10ms, got %+v", snaps[1])
	}
	if !strings.Contains(snaps[0].Health.String(), "unhealthy") {
		t.Fatalf("unexpected health string: %s", snaps[0].Health.String())
	}
}
