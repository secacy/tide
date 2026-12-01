package realasr

import (
	"context"
	"math"
	"strconv"
	"sync"
	"time"

	asrv1 "github.com/secacy/tide-artisan/proto/tide/asr/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// replayTimingCollector 汇总单条重放 RPC 期间的解码与 Fence 排队耗时。
type replayTimingCollector struct {
	mu           sync.Mutex
	decodeCount  uint32
	decodeSumUs  uint64
	decodeMaxUs  uint64
	hasFenceWait bool
	fenceWaitUs  uint64
}

func (c *replayTimingCollector) observe(o ExecutorObservation) {
	if o.Skipped || o.Failed {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	switch o.Kind {
	case string(executorDecode):
		var totalUs uint64
		if !o.EnqueuedAt.IsZero() && !o.FinishedAt.IsZero() && !o.FinishedAt.Before(o.EnqueuedAt) {
			totalUs = uint64(o.FinishedAt.Sub(o.EnqueuedAt) / time.Microsecond)
		}
		if c.decodeCount < math.MaxUint32 {
			c.decodeCount++
		}
		if totalUs > math.MaxUint64-c.decodeSumUs {
			c.decodeSumUs = math.MaxUint64
		} else {
			c.decodeSumUs += totalUs
		}
		if totalUs > c.decodeMaxUs {
			c.decodeMaxUs = totalUs
		}
	case string(executorFence):
		var waitUs uint64
		if !o.EnqueuedAt.IsZero() && !o.StartedAt.IsZero() && !o.StartedAt.Before(o.EnqueuedAt) {
			waitUs = uint64(o.StartedAt.Sub(o.EnqueuedAt) / time.Microsecond)
		}
		c.fenceWaitUs = waitUs
		c.hasFenceWait = true
	}
}

func (c *replayTimingCollector) take(includeFence bool) *asrv1.WorkerTiming {
	if c == nil {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.decodeCount == 0 && (!includeFence || !c.hasFenceWait) {
		return nil
	}
	out := &asrv1.WorkerTiming{
		DecodeCount:      c.decodeCount,
		DecodeSumTotalUs: c.decodeSumUs,
		DecodeMaxTotalUs: c.decodeMaxUs,
	}
	c.decodeCount = 0
	c.decodeSumUs = 0
	c.decodeMaxUs = 0
	if includeFence && c.hasFenceWait {
		out.FenceQueueWaitUs = c.fenceWaitUs
		c.fenceWaitUs = 0
		c.hasFenceWait = false
	}
	return out
}

// replayServer adapts explicit global coordinates onto the unchanged segmented
// algorithm. Recv executes on the same goroutine AFTER the previous drain, so
// a Fence can never overtake an earlier Accept/Decode/result. Ready is issued
// by the factory only after actual native admission. It is not an input ACK.
type replayServer struct {
	asrv1.ASRService_StreamingRecognizeServer
	first     *asrv1.StreamingRecognizeRequest
	firstErr  error
	worker    *Worker
	start     *asrv1.ReplayStart
	engine    SegmentedEngine
	timing    *replayTimingCollector
	submitted uint64
	lastFence uint64
	segment   string
	revision  uint64
	fatal     error
}

func (w *Worker) recognizeReplay(stream asrv1.ASRService_StreamingRecognizeServer) error {
	first, err := stream.Recv()
	if first == nil && err == nil {
		return status.Error(codes.InvalidArgument, "nil replay request")
	}
	if err != nil || first == nil || first.Start == nil {
		return w.recognizeSegmented(&replayServer{ASRService_StreamingRecognizeServer: stream, first: first, firstErr: err})
	}
	start := first.Start
	if len(first.Data) != 0 || first.Fence != nil || start.Profile != w.cfg.ReplayProfile || start.SegmentBytes != uint64(w.maxSegmentBytes) || start.BaseOffset%start.SegmentBytes != 0 || start.BaseOffset >= uint64(w.cfg.MaxAudioBytes) {
		return status.Error(codes.FailedPrecondition, "incompatible replay start")
	}
	timing := &replayTimingCollector{}
	wrapper := &replayServer{ASRService_StreamingRecognizeServer: stream, worker: w, start: start, timing: timing}
	copyWorker := *w
	copyWorker.cfg.EmitInputAnchors = true
	copyWorker.segmentedFactory = func(ctx context.Context) (SegmentedEngine, error) {
		prev := commandObserver(ctx)
		observedCtx := WithCommandObserver(ctx, func(o ExecutorObservation) {
			timing.observe(o)
			if prev != nil {
				prev(o)
			}
		})
		engine, err := w.segmentedFactory(observedCtx)
		if err != nil {
			return engine, err
		}
		if engine == nil {
			return nil, status.Error(codes.Internal, "nil replay engine")
		}
		wrapper.engine = engine
		if _, ok := engine.(interface{ Fence() error }); !ok {
			wrapper.fatal = status.Error(codes.FailedPrecondition, "engine lacks execution fence")
			return engine, nil
		}
		wrapper.fatal = stream.Send(&asrv1.StreamingRecognizeResponse{Ready: &asrv1.ReplayReady{Profile: start.Profile, BaseOffset: start.BaseOffset, SegmentBytes: start.SegmentBytes, MaxAudioBytes: uint64(w.cfg.MaxAudioBytes), MaxChunkBytes: uint64(w.cfg.MaxChunkBytes)}})
		return engine, nil // common runner owns Close even if Ready sending failed.
	}
	return copyWorker.recognizeSegmented(wrapper)
}

func (s *replayServer) Recv() (*asrv1.StreamingRecognizeRequest, error) {
	if s.start == nil {
		if s.first != nil || s.firstErr != nil {
			r, e := s.first, s.firstErr
			s.first = nil
			s.firstErr = nil
			return r, e
		}
		return s.ASRService_StreamingRecognizeServer.Recv()
	}
	if s.fatal != nil {
		return nil, s.fatal
	}
	for {
		r, err := s.ASRService_StreamingRecognizeServer.Recv()
		if err != nil {
			return r, err
		}
		if r == nil {
			return nil, status.Error(codes.InvalidArgument, "nil replay request")
		}
		if r.Start != nil {
			return nil, status.Error(codes.InvalidArgument, "repeated replay start")
		}
		if f := r.Fence; f != nil {
			if len(r.Data) != 0 || f.Id == 0 || f.Id <= s.lastFence || f.EndOffset != s.start.BaseOffset+s.submitted {
				return nil, status.Error(codes.InvalidArgument, "invalid execution fence")
			}
			// The execution fence traverses the native owner even between segments.
			probe, ok := s.engine.(interface{ Fence() error })
			if !ok {
				return nil, status.Error(codes.FailedPrecondition, "engine lacks execution fence")
			}
			if e := probe.Fence(); e != nil {
				return nil, modelFailure(e, "execution fence failed")
			}

			if e := contextFailure(s.Context()); e != nil {
				return nil, e
			}
			if e := s.ASRService_StreamingRecognizeServer.Send(&asrv1.StreamingRecognizeResponse{
				FenceAck: &asrv1.ReplayFence{Id: f.Id, EndOffset: f.EndOffset},
				Timing:   s.timing.take(true),
			}); e != nil {
				return nil, e
			}
			s.lastFence = f.Id
			continue
		}
		n := uint64(len(r.Data))
		if n == 0 {
			return nil, status.Error(codes.InvalidArgument, "empty replay audio")
		}
		if n > uint64(s.worker.cfg.MaxAudioBytes)-s.start.BaseOffset-s.submitted {
			return nil, status.Error(codes.ResourceExhausted, "global audio limit exceeded")
		}
		s.submitted += n
		return r, nil
	}
}
func (s *replayServer) Send(r *asrv1.StreamingRecognizeResponse) error {
	if s.start == nil {
		return s.ASRService_StreamingRecognizeServer.Send(r)
	}
	if r == nil || r.InputAnchor == nil || r.Progress != nil {
		return status.Error(codes.Internal, "invalid replay result")
	}
	local, e := strconv.ParseUint(r.SegmentId, 10, 64)
	if e != nil || local == 0 {
		return status.Error(codes.Internal, "invalid replay segment")
	}
	if s.segment != r.SegmentId {
		s.segment = r.SegmentId
		s.revision = 0
	}
	if s.revision == math.MaxUint64 {
		return status.Error(codes.Internal, "revision exhausted")
	}
	s.revision++
	// Response is private to this Send. Never mutate a previously sent object.
	r.SegmentId = strconv.FormatUint(local+s.start.BaseOffset/s.start.SegmentBytes, 10)
	r.Revision = s.revision
	r.InputAnchor.EndOffset += s.start.BaseOffset
	if timing := s.timing.take(false); timing != nil {
		r.Timing = timing
	}
	return s.ASRService_StreamingRecognizeServer.Send(r)
}
