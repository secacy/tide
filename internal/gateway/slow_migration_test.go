package gateway

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/secacy/tide-artisan/internal/workerpool"
	"github.com/secacy/tide-artisan/internal/wsprotocol"
	asrv1 "github.com/secacy/tide-artisan/proto/tide/asr/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// controllableSlowServer 模拟可实时控制解码耗时、暂停响应、延迟 FenceAck 与崩溃的测试 Worker。
type controllableSlowServer struct {
	mu          sync.Mutex
	decodeUs    uint64
	fenceLag    uint64 // 若 >0，FenceAck 延迟直到再多收到若干字节或手动放行；这里用 sleep 模拟慢处理
	fenceDelay  time.Duration
	paused      atomic.Bool
	failAfterOn atomic.Int32 // >0 时在第 N 次 Send 返回 Unavailable（模拟迁移途中目标崩溃）
	opens       atomic.Int32
}

type controllableSlowRPC struct {
	grpc.ClientStream
	ctx                context.Context
	srv                *controllableSlowServer
	out                chan memoryResult
	start, n, revision uint64
	segment            uint64
	sends              int32
}

func (m *controllableSlowServer) StreamingRecognize(ctx context.Context, _ ...grpc.CallOption) (grpc.BidiStreamingClient[asrv1.StreamingRecognizeRequest, asrv1.StreamingRecognizeResponse], error) {
	m.opens.Add(1)
	return &controllableSlowRPC{ctx: ctx, srv: m, out: make(chan memoryResult, 128)}, nil
}

func (m *controllableSlowServer) setDecodeUs(us uint64) {
	m.mu.Lock()
	m.decodeUs = us
	m.mu.Unlock()
}

func (m *controllableSlowServer) setFenceDelay(d time.Duration) {
	m.mu.Lock()
	m.fenceDelay = d
	m.mu.Unlock()
}

func (s *controllableSlowRPC) emit(r *asrv1.StreamingRecognizeResponse) {
	select {
	case s.out <- memoryResult{r: r}:
	case <-s.ctx.Done():
	}
}

func (s *controllableSlowRPC) Send(r *asrv1.StreamingRecognizeRequest) error {
	s.sends++
	if failAt := s.srv.failAfterOn.Load(); failAt > 0 && s.sends >= failAt {
		return status.Error(codes.Unavailable, "target crashed mid-migration")
	}
	if r.Start != nil {
		s.start = r.Start.BaseOffset
		s.n = r.Start.BaseOffset
		s.segment = s.start/16 + 1
		s.emit(&asrv1.StreamingRecognizeResponse{
			Ready: &asrv1.ReplayReady{
				Profile:       r.Start.Profile,
				BaseOffset:    r.Start.BaseOffset,
				SegmentBytes:  16,
				MaxAudioBytes: 256,
				MaxChunkBytes: 3200,
			},
		})
		return nil
	}
	if s.srv.paused.Load() {
		return nil
	}
	s.srv.mu.Lock()
	decodeUs := s.srv.decodeUs
	fenceDelay := s.srv.fenceDelay
	s.srv.mu.Unlock()

	if f := r.Fence; f != nil {
		if fenceDelay > 0 {
			timer := time.NewTimer(fenceDelay)
			select {
			case <-timer.C:
			case <-s.ctx.Done():
				timer.Stop()
				return s.ctx.Err()
			}
		}
		if s.srv.paused.Load() {
			return nil
		}
		s.emit(&asrv1.StreamingRecognizeResponse{
			FenceAck: &asrv1.ReplayFence{Id: f.Id, EndOffset: f.EndOffset},
			Timing:   &asrv1.WorkerTiming{DecodeCount: 1, DecodeSumTotalUs: decodeUs, DecodeMaxTotalUs: decodeUs},
		})
		return nil
	}
	if s.n%16 == 0 && s.n > s.start {
		s.segment++
		s.revision = 0
	}
	s.n += uint64(len(r.Data))
	s.revision++
	s.emit(&asrv1.StreamingRecognizeResponse{
		SegmentId:   fmt.Sprint(s.segment),
		Text:        fmt.Sprintf("seg%d-off%d", s.segment, s.n),
		IsFinal:     s.n%16 == 0,
		Revision:    s.revision,
		InputAnchor: &asrv1.ResultInputAnchor{EndOffset: s.n, Origin: func() asrv1.ResultInputAnchor_Origin { if s.n%16 == 0 { return asrv1.ResultInputAnchor_SEGMENT_END }; return asrv1.ResultInputAnchor_AUDIO_CHUNK }()},
		Timing: &asrv1.WorkerTiming{
			DecodeCount:      1,
			DecodeSumTotalUs: decodeUs,
			DecodeMaxTotalUs: decodeUs,
		},
	})
	return nil
}

func (s *controllableSlowRPC) CloseSend() error {
	if s.srv.paused.Load() {
		return nil
	}
	if s.n%16 != 0 {
		s.revision++
		s.emit(&asrv1.StreamingRecognizeResponse{
			SegmentId:   fmt.Sprint(s.segment),
			Text:        fmt.Sprintf("seg%d-off%d", s.segment, s.n),
			IsFinal:     true,
			Revision:    s.revision,
			InputAnchor: &asrv1.ResultInputAnchor{EndOffset: s.n, Origin: asrv1.ResultInputAnchor_INPUT_END},
		})
	}
	s.out <- memoryResult{err: io.EOF}
	return nil
}

func (s *controllableSlowRPC) Recv() (*asrv1.StreamingRecognizeResponse, error) {
	select {
	case item := <-s.out:
		return item.r, item.err
	case <-s.ctx.Done():
		return nil, s.ctx.Err()
	}
}

func feedChunk(t *testing.T, stream *failoverStream, offset uint64, chunk []byte) {
	t.Helper()
	if err := stream.reserve(offset, chunk); err != nil {
		t.Fatalf("reserve(%d): %v", offset, err)
	}
	if err := stream.admit(); err != nil {
		t.Fatalf("admit(%d): %v", offset, err)
	}
	if err := stream.Send(&asrv1.StreamingRecognizeRequest{Data: chunk}); err != nil {
		t.Fatalf("send(%d): %v", offset, err)
	}
}

func TestSlowMigrationProactiveDrainDoesNotQuarantineAndMatchesTranscript(t *testing.T) {
	w0 := &controllableSlowServer{decodeUs: 25_000}
	w1 := &controllableSlowServer{decodeUs: 25_000}
	w2 := &controllableSlowServer{decodeUs: 25_000}

	pool, err := workerpool.NewAdaptivePool([]workerpool.WorkerCapacity{
		{Worker: workerpool.Worker{ID: "w0", Client: w0}, Limit: 2},
		{Worker: workerpool.Worker{ID: "w1", Client: w1}, Limit: 2},
		{Worker: workerpool.Worker{ID: "w2", Client: w2}, Limit: 2},
	}, workerpool.AdaptiveConfig{
		Strategy:        workerpool.StrategyFullScanEWMA,
		AbsThresholdMs:  100,
		RelativeRatio:   2.0,
		MinSamples:      2,
		SustainedWindow: 60 * time.Millisecond,
		InitialCooldown: 10 * time.Second,
		EWMA:            workerpool.EWMAConfig{RiseTau: 40 * time.Millisecond, DecayTau: 200 * time.Millisecond},
	})
	if err != nil {
		t.Fatal(err)
	}

	gwCtx, cancelGW := context.WithCancel(context.Background())
	defer cancelGW()
	gw, err := NewWithFailover(gwCtx, pool, Config{V2: &V2Config{}}, FailoverConfig{
		Profile:       "p",
		SegmentBytes:  16,
		MaxAudioBytes: 256,
		FenceInterval: 30 * time.Millisecond,
		SlowMigration: SlowMigrationConfig{
			Enabled:           true,
			BacklogSoftBytes:  128,
			BacklogHardBytes:  200,
			MaxConcurrentSlow: 1,
			DrainDebounce:     50 * time.Millisecond,
			DrainScanInterval: 25 * time.Millisecond,
			SessionCooldown:   5 * time.Second,
			MaxSlowAttempts:   2,
			MinGainRatio:      0.6,
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	// 建立基础健康观测：w1/w2 = 25ms，首流落到 w0。
	now := time.Now()
	pool.ObserveDecodeTiming("w1", now, 5, 125_000, 25_000)
	pool.ObserveDecodeTiming("w2", now, 5, 125_000, 25_000)
	pool.ObserveDecodeTiming("w0", now, 1, 20_000, 20_000)

	stream, err := newFailoverStream(gwCtx, gw.failover, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	var gotTexts []string
	var offset uint64
	chunk := []byte{1, 2, 3, 4}

	// 发送前 2 块，再把 w0 调慢到 220ms，随后持续发块等待主动排空迁移到 w1/w2。
	for i := range 10 {
		if i == 2 {
			w0.setDecodeUs(220_000)
		}
		feedChunk(t, stream, offset, chunk)
		offset += uint64(len(chunk))
		r, err := stream.Recv()
		if err != nil {
			t.Fatalf("recv at chunk %d: %v", i, err)
		}
		if err := stream.commit(r.SegmentId, r.Revision); err != nil {
			t.Fatalf("commit at chunk %d: %v", i, err)
		}
		gotTexts = append(gotTexts, r.Text)
		time.Sleep(35 * time.Millisecond)
	}
	if err := stream.CloseSend(); err != nil {
		t.Fatal(err)
	}
	for {
		r, err := stream.Recv()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatalf("tail recv: %v", err)
		}
		if err := stream.commit(r.SegmentId, r.Revision); err != nil {
			t.Fatal(err)
		}
		gotTexts = append(gotTexts, r.Text)
	}
	<-stream.done

	// 验证确实发生了 slow_drain 迁移，且 w0 没有被 Quarantine（仍为 slow_degraded，而非 unhealthy）。
	events := gw.SlowMigrationEvents()
	sawDrainStart, sawDrainCaughtUp := false, false
	for _, ev := range events {
		if ev.Kind == "migration_started" && ev.Reason == "slow_drain" && ev.FromWorker == "w0" {
			sawDrainStart = true
		}
		if ev.Kind == "migration_caught_up" && ev.Reason == "slow_drain" {
			sawDrainCaughtUp = true
		}
	}
	if !sawDrainStart || !sawDrainCaughtUp {
		t.Fatalf("expected slow_drain start+caught_up, got events=%+v", events)
	}
	for _, snap := range gw.WorkerSnapshots() {
		if snap.WorkerID == "w0" && snap.Health == workerpool.HealthUnhealthy {
			t.Fatalf("slow migration must NOT quarantine w0: %+v", snap)
		}
		if snap.ActiveLeases != 0 || snap.CatchingUp != 0 {
			t.Fatalf("resource leak on %s: %+v", snap.WorkerID, snap)
		}
	}
	if fs := gw.FailoverSnapshot(); fs.SlowMigrationsActive != 0 || fs.ActiveMigrations != 0 || fs.ReplayBytes != 0 {
		t.Fatalf("failover snapshot not zeroed: %+v", fs)
	}
	if len(gotTexts) < 10 {
		t.Fatalf("missing transcript updates: %v", gotTexts)
	}
}

func TestSlowMigrationPreFuseAndFallbackHardFuse(t *testing.T) {
	t.Run("prefuse_saves_with_healthy_margin", func(t *testing.T) {
		w0 := &controllableSlowServer{decodeUs: 240_000, fenceDelay: 250 * time.Millisecond}
		w1 := &controllableSlowServer{decodeUs: 20_000}

		pool, err := workerpool.NewAdaptivePool([]workerpool.WorkerCapacity{
			{Worker: workerpool.Worker{ID: "w0", Client: w0}, Limit: 2},
			{Worker: workerpool.Worker{ID: "w1", Client: w1}, Limit: 2},
		}, workerpool.AdaptiveConfig{
			Strategy: workerpool.StrategyFullScanEWMA,
		})
		if err != nil {
			t.Fatal(err)
		}
		now := time.Now()
		// 占满 w1 的 2 个名额，迫使存量首流落到 w0，建流后再释放 w1 作为健康目标。
		pool.ObserveDecodeTiming("w0", now, 5, 1_200_000, 240_000)
		pool.ObserveDecodeTiming("w1", now, 5, 100_000, 20_000)
		l1, err := pool.TryAcquire()
		if err != nil {
			t.Fatal(err)
		}
		l2, err := pool.TryAcquire()
		if err != nil {
			t.Fatal(err)
		}
		gwCtx, cancelGW := context.WithCancel(context.Background())
		defer cancelGW()
		gw, err := NewWithFailover(gwCtx, pool, Config{V2: &V2Config{}}, FailoverConfig{
			Profile:       "p",
			SegmentBytes:  16,
			MaxAudioBytes: 256,
			FenceInterval: 40 * time.Millisecond,
			SlowMigration: SlowMigrationConfig{
				Enabled:           true,
				BacklogSoftBytes:  8,
				BacklogHardBytes:  20,
				MaxConcurrentSlow: 1,
				DrainDebounce:     time.Hour, // 屏蔽节点级排空，专门验证触发源 B（软水位前置迁移）
				SessionCooldown:   5 * time.Second,
				MaxSlowAttempts:   2,
				MinGainRatio:      0.6,
			},
		})
		if err != nil {
			t.Fatal(err)
		}

		stream, err := newFailoverStream(gwCtx, gw.failover, time.Second)
		if err != nil {
			t.Fatal(err)
		}
		l1.Release()
		l2.Release()

		// 连续喂 3 块（12B >= soft=8B），同时 w0 的 FenceAck 滞后 250ms -> 触发 slow_prefuse 救回会话。
		var offset uint64
		for range 4 {
			feedChunk(t, stream, offset, []byte{1, 2, 3, 4})
			offset += 4
			r, err := stream.Recv()
			if err != nil {
				t.Fatalf("unexpected error under prefuse: %v", err)
			}
			if err := stream.commit(r.SegmentId, r.Revision); err != nil {
				t.Fatal(err)
			}
			time.Sleep(30 * time.Millisecond)
		}
		if err := stream.CloseSend(); err != nil {
			t.Fatal(err)
		}
		for {
			r, err := stream.Recv()
			if err == io.EOF {
				break
			}
			if err != nil {
				t.Fatalf("tail recv: %v", err)
			}
			_ = stream.commit(r.SegmentId, r.Revision)
		}
		<-stream.done

		sawPreFuse := false
		for _, ev := range gw.SlowMigrationEvents() {
			if ev.Kind == "migration_started" && ev.Reason == "slow_prefuse" {
				sawPreFuse = true
			}
		}
		if !sawPreFuse {
			t.Fatalf("expected slow_prefuse migration, events=%+v", gw.SlowMigrationEvents())
		}
	})

	t.Run("hard_fuse_triggers_on_fence_ack_when_no_target", func(t *testing.T) {
		w0 := &controllableSlowServer{decodeUs: 240_000, fenceDelay: 120 * time.Millisecond}
		pool, err := workerpool.NewAdaptivePool([]workerpool.WorkerCapacity{
			{Worker: workerpool.Worker{ID: "w0", Client: w0}, Limit: 2},
		}, workerpool.AdaptiveConfig{Strategy: workerpool.StrategyP2CEWMA})
		if err != nil {
			t.Fatal(err)
		}
		gwCtx, cancelGW := context.WithCancel(context.Background())
		defer cancelGW()
		gw, err := NewWithFailover(gwCtx, pool, Config{V2: &V2Config{}}, FailoverConfig{
			Profile:       "p",
			SegmentBytes:  16,
			MaxAudioBytes: 256,
			FenceInterval: 30 * time.Millisecond,
			SlowMigration: SlowMigrationConfig{
				Enabled:          true,
				BacklogSoftBytes: 8,
				BacklogHardBytes: 12,
				MinGainRatio:     0.6,
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		stream, err := newFailoverStream(gwCtx, gw.failover, time.Second)
		if err != nil {
			t.Fatal(err)
		}
		// 喂第一块触发 Fence(4B)，在 FenceAck 返回前继续喂 4 块使 h.end=20B -> FenceAck(4B) 到达时 unacked=16B > hard=12B -> 硬熔断！
		var offset uint64
		var termErr error
		doneRecv := make(chan error, 1)
		go func() {
			for {
				r, err := stream.Recv()
				if err != nil {
					doneRecv <- err
					return
				}
				if err := stream.commit(r.SegmentId, r.Revision); err != nil {
					doneRecv <- err
					return
				}
			}
		}()
		for range 8 {
			if err := stream.reserve(offset, []byte{1, 2, 3, 4}); err != nil {
				termErr = err
				break
			}
			if err := stream.admit(); err != nil {
				termErr = err
				break
			}
			if err := stream.Send(&asrv1.StreamingRecognizeRequest{Data: []byte{1, 2, 3, 4}}); err != nil {
				termErr = err
				break
			}
			offset += 4
			time.Sleep(25 * time.Millisecond)
		}
		recvErr := <-doneRecv
		if termErr == nil {
			termErr = recvErr
		}
		if !errors.Is(termErr, ErrAudioBacklogExceeded) {
			t.Fatalf("expected ErrAudioBacklogExceeded, got %v", termErr)
		}
		if code := sessionFailureCode(termErr); code != wsprotocol.V2FailureAudioBacklogExceeded {
			t.Fatalf("sessionFailureCode = %q, want %q", code, wsprotocol.V2FailureAudioBacklogExceeded)
		}
		<-stream.done
	})
}

func TestHardFuseDoesNotPreemptSIGSTOPDirection4Failover(t *testing.T) {
	w0 := &controllableSlowServer{decodeUs: 25_000}
	w1 := &controllableSlowServer{decodeUs: 25_000}
	pool, err := workerpool.NewAdaptivePool([]workerpool.WorkerCapacity{
		{Worker: workerpool.Worker{ID: "w0", Client: w0}, Limit: 2},
		{Worker: workerpool.Worker{ID: "w1", Client: w1}, Limit: 2},
	}, workerpool.AdaptiveConfig{Strategy: workerpool.StrategySWRR})
	if err != nil {
		t.Fatal(err)
	}
	gwCtx, cancelGW := context.WithCancel(context.Background())
	defer cancelGW()
	// 关闭慢迁移、开启硬熔断（12B），模拟 SIGSTOP（w0 彻底停止返回 FenceAck）。
	// 即使 unacked 远超 12B，也不能触发 ErrAudioBacklogExceeded，必须由 FenceTimeout 触发方向 4 故障迁移救回！
	gw, err := NewWithFailover(gwCtx, pool, Config{V2: &V2Config{}}, FailoverConfig{
		Profile:       "p",
		SegmentBytes:  16,
		MaxAudioBytes: 256,
		FenceInterval: 25 * time.Millisecond,
		FenceTimeout:  220 * time.Millisecond,
		SlowMigration: SlowMigrationConfig{
			Enabled:          false,
			BacklogHardBytes: 12,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	stream, err := newFailoverStream(gwCtx, gw.failover, time.Second)
	if err != nil {
		t.Fatal(err)
	}

	// 第一块在 w0 正常完成并推进 acked=4。
	feedChunk(t, stream, 0, []byte{1, 2, 3, 4})
	r0, err := stream.Recv()
	if err != nil {
		t.Fatal(err)
	}
	if err := stream.commit(r0.SegmentId, r0.Revision); err != nil {
		t.Fatal(err)
	}
	time.Sleep(40 * time.Millisecond)

	// 对 w0 模拟 SIGSTOP：完全停止返回 FenceAck，再连续写入 20B（unacked=20B > hard=12B）。
	w0.paused.Store(true)
	offset := uint64(4)
	for range 5 {
		feedChunk(t, stream, offset, []byte{1, 2, 3, 4})
		offset += 4
	}
	if err := stream.CloseSend(); err != nil {
		t.Fatal(err)
	}

	// 会话不得被硬熔断杀掉，而应等 220ms FenceTimeout 迁移到 w1 并正常完成！
	for {
		r, err := stream.Recv()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatalf("SIGSTOP session killed instead of rescued by direction-4 failover: %v", err)
		}
		if err := stream.commit(r.SegmentId, r.Revision); err != nil {
			t.Fatal(err)
		}
	}
	<-stream.done
	if w1.opens.Load() == 0 {
		t.Fatal("expected direction-4 failover to rescue onto w1")
	}
}

func TestMidSlowMigrationTargetCrashFallsBackToHardFaultAndZerosResources(t *testing.T) {
	w0 := &controllableSlowServer{decodeUs: 240_000}
	w1 := &controllableSlowServer{decodeUs: 20_000}
	w1.failAfterOn.Store(2) // 目标 w1 在慢迁移 Ready 后、接收第一块重放音频时崩溃（模拟 kill -9）
	w2 := &controllableSlowServer{decodeUs: 20_000}

	pool, err := workerpool.NewAdaptivePool([]workerpool.WorkerCapacity{
		{Worker: workerpool.Worker{ID: "w0", Client: w0}, Limit: 2},
		{Worker: workerpool.Worker{ID: "w1", Client: w1}, Limit: 2},
		{Worker: workerpool.Worker{ID: "w2", Client: w2}, Limit: 2},
	}, workerpool.AdaptiveConfig{
		Strategy:        workerpool.StrategyFullScanEWMA,
		AbsThresholdMs:  100,
		RelativeRatio:   2.0,
		MinSamples:      2,
		SustainedWindow: 50 * time.Millisecond,
		EWMA:            workerpool.EWMAConfig{RiseTau: 30 * time.Millisecond, DecayTau: 200 * time.Millisecond},
	})
	if err != nil {
		t.Fatal(err)
	}
	gwCtx, cancelGW := context.WithCancel(context.Background())
	defer cancelGW()
	gw, err := NewWithFailover(gwCtx, pool, Config{V2: &V2Config{}}, FailoverConfig{
		Profile:       "p",
		SegmentBytes:  16,
		MaxAudioBytes: 256,
		FenceInterval: 30 * time.Millisecond,
		SlowMigration: SlowMigrationConfig{
			Enabled:           true,
			BacklogSoftBytes:  128,
			BacklogHardBytes:  200,
			MaxConcurrentSlow: 1,
			DrainDebounce:     40 * time.Millisecond,
			DrainScanInterval: 20 * time.Millisecond,
			SessionCooldown:   5 * time.Second,
			MaxSlowAttempts:   2,
			MinGainRatio:      0.6,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	// 初始让首流落到 w0，随后让 w1 分数略优于 w2，使慢迁移选中会崩溃的 w1，再由硬故障切到 w2。
	now := time.Now()
	pool.ObserveDecodeTiming("w0", now, 1, 15_000, 15_000)
	pool.ObserveDecodeTiming("w1", now, 5, 100_000, 20_000)
	pool.ObserveDecodeTiming("w2", now, 5, 125_000, 25_000)

	stream, err := newFailoverStream(gwCtx, gw.failover, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	var offset uint64
	for i := range 8 {
		feedChunk(t, stream, offset, []byte{1, 2, 3, 4})
		offset += 4
		r, err := stream.Recv()
		if err != nil {
			t.Fatalf("recv %d: %v", i, err)
		}
		if err := stream.commit(r.SegmentId, r.Revision); err != nil {
			t.Fatal(err)
		}
		time.Sleep(35 * time.Millisecond)
	}
	if err := stream.CloseSend(); err != nil {
		t.Fatal(err)
	}
	for {
		r, err := stream.Recv()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatalf("tail recv: %v", err)
		}
		_ = stream.commit(r.SegmentId, r.Revision)
	}
	<-stream.done

	// 验证 w1 被硬故障隔离、w2 接管完成、且所有慢迁移令牌/名额/追赶计数全部归零。
	if w1.opens.Load() == 0 || w2.opens.Load() == 0 {
		t.Fatalf("expected slow migration to w1 then hard failover to w2: w1.opens=%d w2.opens=%d", w1.opens.Load(), w2.opens.Load())
	}
	for _, s := range gw.WorkerSnapshots() {
		if s.WorkerID == "w1" && s.Health != workerpool.HealthUnhealthy {
			t.Fatalf("crashed target w1 should be quarantined: %+v", s)
		}
		if s.ActiveLeases != 0 || s.CatchingUp != 0 {
			t.Fatalf("resource leak on %s: %+v", s.WorkerID, s)
		}
	}
	if fs := gw.FailoverSnapshot(); fs.SlowMigrationsActive != 0 || fs.ActiveMigrations != 0 || fs.ReplayBytes != 0 {
		t.Fatalf("failover snapshot not zeroed: %+v", fs)
	}
}

// TestSlowMigrationDrainLoopJoinedByGatewayWait 验证即使外部未先取消 Gateway ctx，
// StopAccepting + Wait 也能确定性停止并等待慢排空后台协程退出，不遗留后台泄漏。
func TestSlowMigrationDrainLoopJoinedByGatewayWait(t *testing.T) {
	w0 := &recordingWorker{}
	pool, err := workerpool.NewAdaptivePool([]workerpool.WorkerCapacity{
		{Worker: workerpool.Worker{ID: "w0", Client: w0}, Limit: 2},
	}, workerpool.AdaptiveConfig{Strategy: workerpool.StrategyP2CEWMA})
	if err != nil {
		t.Fatal(err)
	}
	gw, err := NewWithFailover(context.Background(), pool, Config{V2: &V2Config{}}, FailoverConfig{
		Profile:       "p",
		SegmentBytes:  64,
		MaxAudioBytes: 512,
		SlowMigration: SlowMigrationConfig{
			Enabled:           true,
			DrainScanInterval: 10 * time.Millisecond,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if !gw.failover.slow.started.Load() {
		t.Fatal("expected drain loop to be started")
	}
	gw.StopAccepting()
	waitCtx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := gw.Wait(waitCtx); err != nil {
		t.Fatalf("Gateway.Wait failed: %v", err)
	}
	select {
	case <-gw.failover.slow.done:
	default:
		t.Fatal("drain loop goroutine still running after Gateway.Wait")
	}
}
