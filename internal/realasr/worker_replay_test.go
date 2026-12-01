package realasr

import (
	"context"
	"reflect"
	"testing"
	"testing/synctest"
	"time"

	asrv1 "github.com/secacy/tide-artisan/proto/tide/asr/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type workerReplayEngine struct {
	*segmentedTestEngine
	fences int
}

func (e *workerReplayEngine) Fence() error { e.fences++; e.trace.add("execution-fence"); return nil }
func newReplayWorker(t *testing.T) (*Worker, *workerReplayEngine) {
	t.Helper()
	e := &workerReplayEngine{segmentedTestEngine: newSegmentedTestEngine(false)}
	w, err := NewSegmented(Config{MaxAudioBytes: 128, ReplayProfile: "test"}, 16, func(context.Context) (SegmentedEngine, error) { return e, nil })
	if err != nil {
		t.Fatal(err)
	}
	return w, e
}
func replayStart(base uint64) *asrv1.StreamingRecognizeRequest {
	return &asrv1.StreamingRecognizeRequest{Start: &asrv1.ReplayStart{Profile: "test", SegmentBytes: 16, BaseOffset: base}}
}
func replayFence(id, end uint64) *asrv1.StreamingRecognizeRequest {
	return &asrv1.StreamingRecognizeRequest{Fence: &asrv1.ReplayFence{Id: id, EndOffset: end}}
}

func TestReplayWorkerGlobalCoordinatesRevisionsAndBoundaryFence(t *testing.T) {
	w, e := newReplayWorker(t)
	s := &workerTestStream{ctx: context.Background(), requests: []*asrv1.StreamingRecognizeRequest{replayStart(16), {Data: make([]byte, 4)}, replayFence(1, 20), {Data: make([]byte, 12)}, replayFence(2, 32)}}
	if err := w.StreamingRecognize(s); err != nil {
		t.Fatal(err)
	}
	if s.responses[0].Ready == nil || s.responses[0].Ready.BaseOffset != 16 {
		t.Fatal("missing actual ready")
	}
	var revisions []uint64
	var finals int
	var acks []uint64
	for _, r := range s.responses {
		if r.Ready != nil {
			continue
		}
		if r.FenceAck != nil {
			acks = append(acks, r.FenceAck.EndOffset)
			continue
		}
		if r.SegmentId != "2" || r.InputAnchor == nil || r.InputAnchor.EndOffset <= 16 {
			t.Fatal(r)
		}
		revisions = append(revisions, r.Revision)
		if r.IsFinal {
			finals++
			if r.InputAnchor.EndOffset != 32 || r.InputAnchor.Origin != asrv1.ResultInputAnchor_SEGMENT_END {
				t.Fatal(r)
			}
		}
	}
	for i, r := range revisions {
		if r != uint64(i+1) {
			t.Fatal(revisions)
		}
	}
	if finals != 1 || !reflect.DeepEqual(acks, []uint64{20, 32}) || e.fences != 2 || e.closed != 1 {
		t.Fatalf("bad lifecycle: %d %v %+v", finals, acks, e)
	}
	if s.responses[len(s.responses)-1].FenceAck == nil {
		t.Fatal("boundary fence did not follow final")
	}
}
func TestReplayWorkerRejectsIncompatibleAndMixedControls(t *testing.T) {
	for _, requests := range [][]*asrv1.StreamingRecognizeRequest{
		{{Start: &asrv1.ReplayStart{Profile: "wrong", SegmentBytes: 16}}},
		{{Start: &asrv1.ReplayStart{Profile: "test", SegmentBytes: 0}}},
		{replayStart(2)},
		{replayStart(0), replayStart(0)},
		{replayStart(0), replayFence(1, 2)},
		{replayStart(0), replayFence(1, 0), replayFence(1, 0)},
		{replayStart(0), {Data: []byte{0, 0}, Fence: &asrv1.ReplayFence{Id: 1}}},
	} {
		w, _ := newReplayWorker(t)
		s := &workerTestStream{ctx: context.Background(), requests: requests}
		if err := w.StreamingRecognize(s); err == nil {
			t.Fatalf("accepted invalid controls: %v", requests)
		}
	}
}
func TestReplayWorkerGlobalAudioLimitNotResetByNewRPC(t *testing.T) {
	w, e := newReplayWorker(t)
	s := &workerTestStream{ctx: context.Background(), requests: []*asrv1.StreamingRecognizeRequest{replayStart(112), {Data: make([]byte, 18)}}}
	if err := w.StreamingRecognize(s); status.Code(err) != codes.ResourceExhausted {
		t.Fatal(err)
	}
	if len(e.segments[0].accepted) != 0 || e.closed != 1 {
		t.Fatal("partial input or leak")
	}
}
func TestReplayWorkerLegacyPathKeepsWireSemantics(t *testing.T) {
	w, _ := newReplayWorker(t)
	s := &workerTestStream{ctx: context.Background(), requests: workerTestRequests(make([]byte, 4))}
	if err := w.StreamingRecognize(s); err != nil {
		t.Fatal(err)
	}
	for _, r := range s.responses {
		if r.Revision != 0 || r.Ready != nil || r.FenceAck != nil {
			t.Fatal("legacy protocol changed", r)
		}
	}
}

// A live stream and an already-released segment both fence through the owner;
// a cached/local readiness check would incorrectly return during blocked Decode.
func TestExecutorFenceCannotBypassBlockedNativeOwner(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var first *commandTestStream
		e, m := newCommandExecutor(t, executorTestConfig(2), func(s *commandTestStream) {
			if s.id == 1 {
				first = s
			}
		})
		a, b := openCommandEngine(t, e, context.Background()), openCommandEngine(t, e, context.Background())
		a.Accept([]float32{1})
		commandReady(t, a)
		b.ReleaseSegment()
		gate := m.barrier()
		first.onDecode = func() error { gate.block(); return nil }
		decode := asyncCommand(a.Decode)
		<-gate.entered
		fence := asyncCommand(b.Fence)
		synctest.Wait()
		requireCommandBlocked(t, fence)
		gate.unblock()
		requireCommand(t, decode, nil)
		requireCommand(t, fence, nil)
		a.Close()
		b.Close()
	})
}

func TestReplayWorkerTimingTelemetryNoDoubleCountAndChainsObserver(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e, _ := newCommandExecutor(t, executorTestConfig(2), func(s *commandTestStream) {
			var step int
			s.onDecode = func() error {
				step++
				time.Sleep(time.Duration(step*10) * time.Millisecond)
				return nil
			}
			// Return identical text on every decode so chunk 2's partial is suppressed
			// by snapshotMapper and its decode timing must be flushed by FenceAck 1.
			s.onResult = func() (string, error) { return "hello", nil }
		})
		w, err := NewSegmented(Config{MaxAudioBytes: 128, ReplayProfile: "test"}, 16, e.Open)
		if err != nil {
			t.Fatal(err)
		}
		var upstreamDecodes, upstreamFences int
		ctx := WithCommandObserver(context.Background(), func(o ExecutorObservation) {
			if o.Kind == string(executorDecode) {
				upstreamDecodes++
			}
			if o.Kind == string(executorFence) {
				upstreamFences++
			}
		})
		// Chunk 1 emits "hello" (step 1: 10ms); Chunk 2 decodes with unchanged text (step 2: 20ms, suppressed partial);
		// Fence 1 must carry the suppressed step 2 decode + fence wait, with zero double counting.
		s := &workerTestStream{
			ctx: ctx,
			requests: []*asrv1.StreamingRecognizeRequest{
				replayStart(0),
				{Data: make([]byte, 4)},
				{Data: make([]byte, 4)},
				replayFence(1, 8),
				replayFence(2, 8),
			},
		}
		if err := w.StreamingRecognize(s); err != nil {
			t.Fatal(err)
		}
		var totalDecodeCount uint32
		var resultWithTiming, fenceWithDecode, fenceEmptyDecode int
		for _, r := range s.responses {
			if r.Ready != nil {
				if r.Timing != nil {
					t.Fatalf("ready must not carry timing: %+v", r.Timing)
				}
				continue
			}
			if r.Timing != nil {
				totalDecodeCount += r.Timing.DecodeCount
			}
			if r.FenceAck != nil {
				if r.Timing == nil {
					t.Fatalf("fence %d missing timing", r.FenceAck.Id)
				}
				if r.Timing.DecodeCount > 0 {
					fenceWithDecode++
					if r.Timing.DecodeMaxTotalUs < 20000 {
						t.Fatalf("expected >=20ms decode max on fence, got %+v", r.Timing)
					}
				} else {
					fenceEmptyDecode++
				}
				continue
			}
			if !r.IsFinal && r.Timing != nil && r.Timing.DecodeCount == 1 {
				resultWithTiming++
				if r.Timing.DecodeSumTotalUs < 10000 || r.Timing.DecodeMaxTotalUs != r.Timing.DecodeSumTotalUs {
					t.Fatalf("unexpected first decode timing: %+v", r.Timing)
				}
			}
		}
		// Finish() at EOF also runs one tail Decode (step 3), carried on the final response.
		if upstreamDecodes != int(totalDecodeCount) || upstreamDecodes != 3 || upstreamFences != 2 {
			t.Fatalf("observer/timing mismatch: upstreamDecodes=%d totalDecodeCount=%d upstreamFences=%d", upstreamDecodes, totalDecodeCount, upstreamFences)
		}
		if resultWithTiming != 1 || fenceWithDecode != 1 || fenceEmptyDecode != 1 {
			t.Fatalf("unexpected timing distribution: result=%d fenceWithDecode=%d fenceEmpty=%d", resultWithTiming, fenceWithDecode, fenceEmptyDecode)
		}
	})
}
