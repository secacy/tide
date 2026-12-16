package gateway

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/secacy/tide-artisan/internal/workerpool"
	asrv1 "github.com/secacy/tide-artisan/proto/tide/asr/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type memoryResult struct {
	r   *asrv1.StreamingRecognizeResponse
	err error
}
type memoryReplayServer struct {
	startGate                                                               <-chan struct{}
	failNext, paused, ghost, corrupt, skipRevision, multiStep, reject, failClose, pauseClose, silent atomic.Bool
	opens                                                                   atomic.Int32
	mu                                                                      sync.Mutex
	bases                                                                   []uint64
}
type memoryReplayRPC struct {
	grpc.ClientStream
	ctx                         context.Context
	server                      *memoryReplayServer
	out                         chan memoryResult
	profile                     string
	start, n, segment, revision uint64
	ghostSent                   bool
}

func (m *memoryReplayServer) StreamingRecognize(ctx context.Context, _ ...grpc.CallOption) (grpc.BidiStreamingClient[asrv1.StreamingRecognizeRequest, asrv1.StreamingRecognizeResponse], error) {
	m.opens.Add(1)
	return &memoryReplayRPC{ctx: ctx, server: m, out: make(chan memoryResult, 64)}, nil
}
func (s *memoryReplayRPC) emit(r *asrv1.StreamingRecognizeResponse) {
	select {
	case s.out <- memoryResult{r: r}:
	case <-s.ctx.Done():
	}
}
func (s *memoryReplayRPC) Send(r *asrv1.StreamingRecognizeRequest) error {
	if s.server.failNext.Swap(false) {
		return status.Error(codes.Unavailable, "injected send failure")
	}
	if start := r.Start; start != nil {
		s.start = start.BaseOffset
		s.n = start.BaseOffset
		s.segment = s.start/16 + 1
		s.profile = start.Profile
		s.server.mu.Lock()
		s.server.bases = append(s.server.bases, start.BaseOffset)
		s.server.mu.Unlock()
		if s.server.reject.Load() {
			s.out <- memoryResult{err: status.Error(codes.ResourceExhausted, "busy")}
			return nil
		}
		if s.server.startGate != nil {
			select {
			case <-s.server.startGate:
			case <-s.ctx.Done():
				return s.ctx.Err()
			}
		}
		s.emit(&asrv1.StreamingRecognizeResponse{Ready: &asrv1.ReplayReady{Profile: start.Profile, BaseOffset: start.BaseOffset, SegmentBytes: 16, MaxAudioBytes: 128, MaxChunkBytes: 3200}})
		return nil
	}
	if s.server.paused.Load() {
		return nil
	} // Send succeeds, no model execution/ACK.
	if f := r.Fence; f != nil {
		s.emit(&asrv1.StreamingRecognizeResponse{FenceAck: &asrv1.ReplayFence{Id: f.Id, EndOffset: f.EndOffset}})
		return nil
	}
	if s.n%16 == 0 && s.n > s.start {
		s.segment++
		s.revision = 0
	}
	s.n += uint64(len(r.Data))
	s.result(false, asrv1.ResultInputAnchor_AUDIO_CHUNK)
	if s.server.multiStep.Load() {
		s.result(false, asrv1.ResultInputAnchor_AUDIO_CHUNK)
	}
	if s.n%16 == 0 {
		s.result(true, asrv1.ResultInputAnchor_SEGMENT_END)
	}
	return nil
}
func (s *memoryReplayRPC) result(final bool, origin asrv1.ResultInputAnchor_Origin) {
	if s.server.silent.Load() && !final {
		return
	}
	s.revision++
	if s.server.skipRevision.Load() {
		s.revision++
	}
	text := fmt.Sprint(s.n - (s.segment-1)*16)
	if s.server.multiStep.Load() && !final {
		text = fmt.Sprintf("%s#%d", text, s.revision)
	}
	if s.server.silent.Load() {
		text = ""
	}
	if s.server.corrupt.Load() {
		text = fmt.Sprintf("alt-%d-%d", s.n, s.revision)
	}
	s.emit(&asrv1.StreamingRecognizeResponse{SegmentId: strconv.FormatUint(s.segment, 10), Text: text, IsFinal: final, Revision: s.revision, InputAnchor: &asrv1.ResultInputAnchor{EndOffset: s.n, Origin: origin}})
}
func (s *memoryReplayRPC) CloseSend() error {
	if s.server.paused.Load() {
		return nil
	}
	if s.n%16 != 0 {
		s.result(false, asrv1.ResultInputAnchor_INPUT_END)
		s.result(true, asrv1.ResultInputAnchor_INPUT_END)
	}
	if s.server.failClose.Swap(false) {
		s.out <- memoryResult{err: status.Error(codes.Unavailable, "lost EOF")}
		return nil
	}
	if s.server.pauseClose.Load() {
		return nil
	}
	s.out <- memoryResult{err: io.EOF}
	return nil
}
func (s *memoryReplayRPC) Recv() (*asrv1.StreamingRecognizeResponse, error) {
	select {
	case r := <-s.out:
		return r.r, r.err
	case <-s.ctx.Done():
		if s.server.ghost.Load() && !s.ghostSent {
			s.ghostSent = true
			return &asrv1.StreamingRecognizeResponse{SegmentId: "999", Text: "stale must never leak", Revision: 999}, nil
		}
		return nil, status.FromContextError(s.ctx.Err()).Err()
	}
}
func newReplayFixture(t *testing.T, servers ...*memoryReplayServer) (*failoverStream, *failoverRuntime, context.CancelFunc) {
	t.Helper()
	var workers []workerpool.WorkerCapacity
	for i, s := range servers {
		workers = append(workers, workerpool.WorkerCapacity{Worker: workerpool.Worker{ID: fmt.Sprint(i), Client: s}, Limit: 1})
	}
	pool, err := workerpool.NewFailoverPool(workers)
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := normalizeFailover(FailoverConfig{Profile: "test", SegmentBytes: 16, MaxAudioBytes: 128, MaxReplayBytes: 64, GlobalReplayBytes: 128, MaxReplayChunks: 64, FenceInterval: 5 * time.Millisecond, FenceTimeout: 50 * time.Millisecond, ReadyTimeout: 50 * time.Millisecond, MigrationTimeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	runtime := &failoverRuntime{cfg: cfg, pool: pool, budget: &replayBudget{cfg: cfg, changed: make(chan struct{})}}
	ctx, cancel := context.WithCancel(context.Background())
	s, err := newFailoverStream(ctx, runtime, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cancel()
		<-s.done
		if snap := runtime.snapshot(); snap.ReplayBytes != 0 || snap.ActiveMigrations != 0 {
			t.Errorf("leaked runtime accounting: %+v", snap)
		}
	})
	return s, runtime, cancel
}
func admitReplay(t *testing.T, s *failoverStream, offset uint64, data []byte) {
	t.Helper()
	if err := s.reserve(offset, data); err != nil {
		t.Fatal(err)
	}
	if err := s.admit(); err != nil {
		t.Fatal(err)
	}
	if err := s.Send(&asrv1.StreamingRecognizeRequest{Data: data}); err != nil {
		t.Fatal(err)
	}
}
func readReplay(t *testing.T, s *failoverStream) *asrv1.StreamingRecognizeResponse {
	t.Helper()
	r, e := s.Recv()
	if e != nil {
		t.Fatal(e)
	}
	if e = s.commit(r.SegmentId, r.Revision); e != nil {
		t.Fatal(e)
	}
	return r
}
func finishReplay(t *testing.T, s *failoverStream) []*asrv1.StreamingRecognizeResponse {
	t.Helper()
	if e := s.CloseSend(); e != nil {
		t.Fatal(e)
	}
	var out []*asrv1.StreamingRecognizeResponse
	for {
		r, e := s.Recv()
		if e == io.EOF {
			return out
		}
		if e != nil {
			t.Fatal(e)
		}
		out = append(out, r)
		if e = s.commit(r.SegmentId, r.Revision); e != nil {
			t.Fatal(e)
		}
	}
}

func TestFailoverReplaysCommittedPrefixAndFencesStaleResults(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a, b := &memoryReplayServer{}, &memoryReplayServer{}
		a.ghost.Store(true)
		s, r, _ := newReplayFixture(t, a, b)
		admitReplay(t, s, 0, []byte{0, 0})
		if got := readReplay(t, s); got.Revision != 1 {
			t.Fatal(got)
		}
		a.failNext.Store(true)
		admitReplay(t, s, 2, []byte{1, 0})
		got := readReplay(t, s)
		if got.Revision != 2 || got.Text != "4" {
			t.Fatal("duplicate/missing/stale result", got)
		}
		synctest.Wait()
		time.Sleep(20 * time.Millisecond)
		synctest.Wait()
		if snap := r.snapshot(); snap.Started != 1 || snap.Attempts != 1 || snap.CaughtUp != 1 || snap.StaleEvents == 0 {
			t.Fatalf("migration not observed: %+v", snap)
		}
		// Successful catchup clears this episode's deadline; later normal operation
		// must not be killed when its old one-second recovery budget passes.
		time.Sleep(2 * time.Second)
		tail := finishReplay(t, s)
		if len(tail) != 2 || !tail[1].IsFinal {
			t.Fatal(tail)
		}
		if a.opens.Load() != 1 || b.opens.Load() != 1 {
			t.Fatal("unexpected retry")
		}
	})
}
func TestFailoverDetectsSilentPausedWorkerDespiteSuccessfulSends(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a, b := &memoryReplayServer{}, &memoryReplayServer{}
		a.paused.Store(true)
		s, r, _ := newReplayFixture(t, a, b)
		admitReplay(t, s, 0, []byte{0, 0})
		got := readReplay(t, s)
		if got.Text != "2" {
			t.Fatal(got)
		}
		finishReplay(t, s)
		if snap := r.snapshot(); snap.Started != 1 || snap.Attempts != 1 {
			t.Fatal(snap)
		}
	})
}
func TestFailoverToleratesNonDeterministicReplayAndSuppressesWatermark(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a, b := &memoryReplayServer{}, &memoryReplayServer{}
		// 目标节点输出不同文本且同块触发多步 partial，验证不触发误杀且不倒带。
		b.corrupt.Store(true)
		b.multiStep.Store(true)
		s, _, _ := newReplayFixture(t, a, b)
		admitReplay(t, s, 0, []byte{0, 0})
		first := readReplay(t, s)
		if first.InputAnchor.EndOffset != 2 || first.Text != "2" {
			t.Fatal(first)
		}
		a.failNext.Store(true)
		admitReplay(t, s, 2, []byte{1, 0})
		// 重放 offset<=2 的所有 partial 均被水位抑制，直接收到 offset=4 的新 partial。
		p1 := readReplay(t, s)
		p2 := readReplay(t, s)
		if p1.InputAnchor.EndOffset != 4 || p2.InputAnchor.EndOffset != 4 || p1.Text == p2.Text {
			t.Fatalf("unexpected post-watermark multi-step partials: p1=%v p2=%v", p1, p2)
		}
		tail := finishReplay(t, s)
		if len(tail) != 2 || tail[0].IsFinal || !tail[1].IsFinal || tail[1].InputAnchor.EndOffset != 4 {
			t.Fatalf("unexpected tail: %v", tail)
		}
	})
}

func TestFailoverRejectsStructuralReplayMismatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a, b := &memoryReplayServer{}, &memoryReplayServer{}
		s, _, _ := newReplayFixture(t, a, b)
		admitReplay(t, s, 0, []byte{0, 0})
		readReplay(t, s)
		b.skipRevision.Store(true)
		a.failNext.Store(true)
		admitReplay(t, s, 2, []byte{0, 0})
		if _, err := s.Recv(); !errors.Is(err, ErrReplayMismatch) {
			t.Fatalf("got %v", err)
		}
	})
}

func TestFailoverEndAfterPartialAtEndOffsetStillDeliversFinal(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a, b := &memoryReplayServer{}, &memoryReplayServer{}
		a.paused.Store(false)
		b.corrupt.Store(true)
		s, _, _ := newReplayFixture(t, a, b)
		admitReplay(t, s, 0, []byte{0, 0})
		got := readReplay(t, s)
		if got.InputAnchor.EndOffset != 2 {
			t.Fatal(got)
		}
		// 故障前已交付 offset=2 的 partial（replayWatermark=2），随后在 CloseSend 阶段故障。
		a.paused.Store(true)
		tail := finishReplay(t, s)
		// 重放期 <=2 的 partial 被抑制，但同偏移的 final 不受水位拦截，必须正常交付。
		if len(tail) != 1 || !tail[0].IsFinal || tail[0].InputAnchor.EndOffset != 2 {
			t.Fatalf("expected single final without rewound partial, got %v", tail)
		}
	})
}

func TestFailoverAfterInputEndSuppressesDifferentFinalAndCompletes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a, b := &memoryReplayServer{}, &memoryReplayServer{}
		a.failClose.Store(true)
		// 新节点重放末段产出的 final 文本不同，仍按段号幂等抑制并正常完成 EOF。
		b.corrupt.Store(true)
		s, r, _ := newReplayFixture(t, a, b)
		admitReplay(t, s, 0, []byte{0, 0})
		readReplay(t, s)
		tail := finishReplay(t, s)
		if len(tail) != 2 || !tail[1].IsFinal || tail[1].Text != "2" {
			t.Fatalf("expected original committed final without duplicate, got %v", tail)
		}
		if snap := r.snapshot(); snap.Attempts != 1 {
			t.Fatal(snap)
		}
	})
}

func TestFailoverConsecutiveFailoversPreserveMonotonicWatermark(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a, b, c := &memoryReplayServer{}, &memoryReplayServer{}, &memoryReplayServer{}
		b.corrupt.Store(true)
		c.corrupt.Store(true)
		s, r, _ := newReplayFixture(t, a, b, c)
		admitReplay(t, s, 0, []byte{0, 0})
		readReplay(t, s)
		admitReplay(t, s, 2, []byte{1, 0})
		if got := readReplay(t, s); got.InputAnchor.EndOffset != 4 {
			t.Fatal(got)
		}
		// 第一次故障切到 b，b 在重放第一块后即失败（未追平水位 4），二次切到 c。
		a.failNext.Store(true)
		b.failNext.Store(true)
		admitReplay(t, s, 4, []byte{2, 0})
		got := readReplay(t, s)
		if got.InputAnchor.EndOffset != 6 {
			t.Fatalf("watermark regressed across consecutive failovers: %v", got)
		}
		tail := finishReplay(t, s)
		if len(tail) != 2 || tail[0].IsFinal || !tail[1].IsFinal || tail[1].InputAnchor.EndOffset != 6 {
			t.Fatalf("unexpected tail: %v", tail)
		}
		if snap := r.snapshot(); snap.Attempts != 2 {
			t.Fatalf("expected 2 replacement attempts, got %+v", snap)
		}
	})
}
func TestFailoverBudgetAndCancellationDuringCapacityWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := &memoryReplayServer{}
		s, r, cancel := newReplayFixture(t, a)
		admitReplay(t, s, 0, []byte{0, 0})
		readReplay(t, s)
		a.failNext.Store(true)
		admitReplay(t, s, 2, []byte{0, 0})
		synctest.Wait()
		if err := s.reserve(4, make([]byte, 64)); !errors.Is(err, ErrReplayBudget) {
			t.Fatal(err)
		}
		cancel()
		<-s.done
		if snap := r.snapshot(); snap.ReplayBytes != 0 || snap.ActiveMigrations != 0 {
			t.Fatal(snap)
		}
	})
}
func TestReplayCheckpointKeepsFinalUntilNextInputAndClipsOriginalChunk(t *testing.T) {
	cfg, _ := normalizeFailover(FailoverConfig{Profile: "test", SegmentBytes: 16, MaxAudioBytes: 128, MaxReplayBytes: 64, GlobalReplayBytes: 128})
	runtime := &failoverRuntime{cfg: cfg, budget: &replayBudget{cfg: cfg, changed: make(chan struct{})}}
	h := replayHistory{runtime: runtime}
	defer h.close()
	if err := h.reserve(0, make([]byte, 20)); err != nil {
		t.Fatal(err)
	}
	h.admit()
	h.queuedEnd = 20
	h.finalEnd = 16
	h.trim(16)
	if h.start != 16 || h.frames[0].offset != 16 || len(h.frames[0].data) != 4 || h.bytes != 20 {
		t.Fatal("lost suffix or undercharged allocation", h)
	}
	h.finalEnd = 20
	h.trim(20)
	if h.start != 16 {
		t.Fatal("lost terminal recovery segment")
	}
}

func TestFailoverCheckpointStartsAtNextSegmentAfterNewInput(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a, b := &memoryReplayServer{}, &memoryReplayServer{}
		s, _, _ := newReplayFixture(t, a, b)
		admitReplay(t, s, 0, make([]byte, 16))
		readReplay(t, s)
		if !readReplay(t, s).IsFinal {
			t.Fatal("missing boundary final")
		}
		a.failNext.Store(true)
		admitReplay(t, s, 16, []byte{0, 0})
		r := readReplay(t, s)
		if r.SegmentId != "2" || r.Revision != 1 {
			t.Fatal(r)
		}
		finishReplay(t, s)
		b.mu.Lock()
		defer b.mu.Unlock()
		if len(b.bases) != 1 || b.bases[0] != 16 {
			t.Fatal("restarted whole session", b.bases)
		}
	})
}
func TestFailoverRemoteBusyIsRetryableWithoutGlobalQuarantine(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a, b, c := &memoryReplayServer{}, &memoryReplayServer{}, &memoryReplayServer{}
		b.reject.Store(true)
		s, r, _ := newReplayFixture(t, a, b, c)
		admitReplay(t, s, 0, []byte{0, 0})
		readReplay(t, s)
		a.failNext.Store(true)
		admitReplay(t, s, 2, []byte{0, 0})
		readReplay(t, s)
		finishReplay(t, s)
		if snap := r.snapshot(); snap.Attempts != 2 {
			t.Fatal(snap)
		}
		lease, e := r.pool.TryAcquireExcluding(map[string]bool{"2": true})
		if e != nil || lease.Worker().ID != "1" {
			t.Fatal("busy was treated as dead", e)
		}
		lease.Release()
	})
}
func TestFailoverAttemptBudgetBoundsRepeatedFailures(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a, b, c := &memoryReplayServer{}, &memoryReplayServer{}, &memoryReplayServer{}
		b.reject.Store(true)
		c.reject.Store(true)
		s, r, _ := newReplayFixture(t, a, b, c)
		admitReplay(t, s, 0, []byte{0, 0})
		readReplay(t, s)
		a.failNext.Store(true)
		admitReplay(t, s, 2, []byte{0, 0})
		if _, e := s.Recv(); !errors.Is(e, ErrMigrationExpired) {
			t.Fatal(e)
		}
		if snap := r.snapshot(); snap.Attempts != 2 || snap.ReplayBytes != 0 || snap.ActiveMigrations != 0 {
			t.Fatal(snap)
		}
	})
}

func TestFailoverAfterInputEndReplaysCommittedTailWithoutDuplicateFinal(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a, b := &memoryReplayServer{}, &memoryReplayServer{}
		a.failClose.Store(true)
		s, r, _ := newReplayFixture(t, a, b)
		admitReplay(t, s, 0, []byte{0, 0})
		readReplay(t, s)
		tail := finishReplay(t, s)
		if len(tail) != 2 || !tail[1].IsFinal {
			t.Fatal("tail repeated or lost", tail)
		}
		if snap := r.snapshot(); snap.Attempts != 1 {
			t.Fatal(snap)
		}
	})
}
func TestFailoverAfterFinalButWithoutEOFTimesOutAndRebuildsTail(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a, b := &memoryReplayServer{}, &memoryReplayServer{}
		a.pauseClose.Store(true)
		s, _, _ := newReplayFixture(t, a, b)
		admitReplay(t, s, 0, []byte{0, 0})
		readReplay(t, s)
		tail := finishReplay(t, s)
		if len(tail) != 2 || !tail[1].IsFinal {
			t.Fatal(tail)
		}
	})
}
func TestFailoverDoesNotCancelHealthySessionOnTarget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a, b := &memoryReplayServer{}, &memoryReplayServer{}
		cfg, _ := normalizeFailover(FailoverConfig{Profile: "test", SegmentBytes: 16, MaxAudioBytes: 128, FenceInterval: 5 * time.Millisecond, FenceTimeout: 50 * time.Millisecond})
		runtime := &failoverRuntime{cfg: cfg}
		// The first fixture's actor owns A. Create a separate two-slot deployment.
		pool, _ := workerpool.NewFailoverPool([]workerpool.WorkerCapacity{{Worker: workerpool.Worker{ID: "a", Client: a}, Limit: 2}, {Worker: workerpool.Worker{ID: "b", Client: b}, Limit: 2}})
		runtime = &failoverRuntime{cfg: runtime.cfg, pool: pool, budget: &replayBudget{cfg: runtime.cfg, changed: make(chan struct{})}}
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		victim, _ := newFailoverStream(ctx, runtime, time.Second)
		healthy, _ := newFailoverStream(ctx, runtime, time.Second)
		t.Cleanup(func() { cancel(); <-victim.done; <-healthy.done })
		admitReplay(t, victim, 0, []byte{0, 0})
		readReplay(t, victim)
		admitReplay(t, healthy, 0, []byte{0, 0})
		readReplay(t, healthy)
		a.failNext.Store(true)
		admitReplay(t, victim, 2, []byte{0, 0})
		readReplay(t, victim)
		admitReplay(t, healthy, 2, []byte{0, 0})
		if got := readReplay(t, healthy); got.Text != "4" {
			t.Fatal(got)
		}
		finishReplay(t, victim)
		finishReplay(t, healthy)
		if runtime.snapshot().Attempts != 1 {
			t.Fatal(runtime.snapshot())
		}
	})
}

func TestFailoverConfigurationAndGlobalAdmissionBudget(t *testing.T) {
	base := FailoverConfig{Profile: "test", SegmentBytes: 16, MaxAudioBytes: 128, MaxReplayBytes: 64, GlobalReplayBytes: 64, MaxConcurrentMigrations: 1}
	cfg, e := normalizeFailover(base)
	if e != nil {
		t.Fatal(e)
	}
	for _, change := range []func(*FailoverConfig){func(c *FailoverConfig) { c.Profile = " " }, func(c *FailoverConfig) { c.SegmentBytes = 3 }, func(c *FailoverConfig) { c.MaxAudioBytes = 2 }, func(c *FailoverConfig) { c.MaxReplayBytes = 8 }, func(c *FailoverConfig) { c.MaxAttempts = 9 }, func(c *FailoverConfig) { c.ReadyTimeout = -1 }} {
		bad := base
		change(&bad)
		if _, e := normalizeFailover(bad); e == nil {
			t.Fatal("accepted invalid config", bad)
		}
	}
	budget := &replayBudget{cfg: cfg, changed: make(chan struct{})}
	r := &failoverRuntime{cfg: cfg, budget: budget}
	a, b := replayHistory{runtime: r}, replayHistory{runtime: r}
	defer a.close()
	defer b.close()
	if e := a.reserve(0, make([]byte, 64)); e != nil {
		t.Fatal(e)
	}
	if e := b.reserve(0, []byte{0, 0}); !errors.Is(e, ErrReplayBudget) {
		t.Fatal(e)
	}
	a.discard()
	if a.end != 0 || budget.bytes != 0 {
		t.Fatal("failed admission changed progress or retained bytes")
	}
	if e := b.reserve(0, []byte{0, 0}); e != nil {
		t.Fatal(e)
	}
	if !budget.tryMigration() || budget.tryMigration() {
		t.Fatal("migration semaphore exceeded")
	}
	wake := budget.wake()
	budget.releaseMigration()
	select {
	case <-wake:
	default:
		t.Fatal("missing semaphore wake")
	}
}

func TestFailoverEntryCapacityFailureKeepsPublicClassification(t *testing.T) {
	server := &memoryReplayServer{}
	pool, e := workerpool.NewFailoverPool([]workerpool.WorkerCapacity{{Worker: workerpool.Worker{ID: "a", Client: server}, Limit: 1}})
	if e != nil {
		t.Fatal(e)
	}
	lease, _ := pool.TryAcquire()
	defer lease.Release()
	g, e := NewWithFailover(context.Background(), pool, Config{V2: &V2Config{}}, FailoverConfig{Profile: "test", SegmentBytes: 16, MaxAudioBytes: 128})
	if e != nil {
		t.Fatal(e)
	}
	if _, e = g.prepareV2Worker(context.Background()); !errors.Is(e, workerpool.ErrNoWorkerCapacity) || !errors.Is(e, errV2WorkerUnavailable) {
		t.Fatal(e)
	}
	if server.opens.Load() != 0 {
		t.Fatal("capacity rejection opened RPC")
	}
}

func TestReplayCatchupUsesLogicalAdmissionNotUploaderHandoff(t *testing.T) {
	h := replayHistory{end: 10000, queuedEnd: 4}
	if h.caughtUp(4) {
		t.Fatal("mistook upload handoff for caught-up logical input")
	}
	h.end = 4
	if !h.caughtUp(4) {
		t.Fatal("equal execution frontier not caught up")
	}
	h.hasStaged = true
	if h.caughtUp(4) {
		t.Fatal("uncommitted reservation ignored")
	}
	h.hasStaged = false
	if h.caughtUp(5) {
		t.Fatal("future ACK accepted")
	}
}

func TestReplayRejectsPartialBoundaryFinalWithWrongOrigin(t *testing.T) {
	cfg, _ := normalizeFailover(FailoverConfig{Profile: "test", SegmentBytes: 16, MaxAudioBytes: 128})
	h := replayHistory{runtime: &failoverRuntime{cfg: cfg}, end: 2, queuedEnd: 2}
	r := &asrv1.StreamingRecognizeResponse{SegmentId: "1", Revision: 1, IsFinal: true, InputAnchor: &asrv1.ResultInputAnchor{EndOffset: 2, Origin: asrv1.ResultInputAnchor_SEGMENT_END}}
	if _, err := h.validate(r); err == nil {
		t.Fatal("partial segment masqueraded as a normal segment boundary")
	}
	r.InputAnchor.Origin = asrv1.ResultInputAnchor_INPUT_END
	if _, err := h.validate(r); err != nil {
		t.Fatal(err)
	}
}

func TestFailoverHealthySilenceDoesNotTriggerTextTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a, b := &memoryReplayServer{}, &memoryReplayServer{}
		a.silent.Store(true)
		s, r, _ := newReplayFixture(t, a, b)
		admitReplay(t, s, 0, []byte{0, 0})
		time.Sleep(250 * time.Millisecond)
		synctest.Wait()
		if snap := r.snapshot(); snap.Started != 0 || snap.Attempts != 0 {
			t.Fatal("healthy silence misclassified", snap)
		}
		finals := finishReplay(t, s)
		if len(finals) != 1 || !finals[0].IsFinal || finals[0].Text != "" || b.opens.Load() != 0 {
			t.Fatal("silence contract changed", finals)
		}
	})
}
