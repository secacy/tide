package mockasr

import (
	"errors"
	"fmt"
	"io"
	"math"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/secacy/tide-artisan/internal/audio"
	asrv1 "github.com/secacy/tide-artisan/proto/tide/asr/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// latencyBoundsUs 定义无锁微秒直方图的桶上界（覆盖 50µs 到 1s）。
var latencyBoundsUs = [...]uint64{
	50, 100, 200, 300, 500, 750,
	1000, 1500, 2000, 3000, 5000, 7500,
	10000, 15000, 20000, 30000, 50000,
	100000, 250000, 500000, 1000000,
}

// latencyHistogram 用原子数组记录处理耗时分布，避免高并发压测热路径产生锁争用和分配。
type latencyHistogram struct {
	buckets [len(latencyBoundsUs) + 1]atomic.Uint64
	count   atomic.Uint64
	sumUs   atomic.Uint64
	maxUs   atomic.Uint64
}

func (h *latencyHistogram) observe(us uint64) {
	idx := len(latencyBoundsUs)
	for i, bound := range latencyBoundsUs {
		if us <= bound {
			idx = i
			break
		}
	}
	h.buckets[idx].Add(1)
	h.count.Add(1)
	h.sumUs.Add(us)
	for {
		cur := h.maxUs.Load()
		if us <= cur || h.maxUs.CompareAndSwap(cur, us) {
			break
		}
	}
}

func (h *latencyHistogram) quantileMs(q float64) float64 {
	total := h.count.Load()
	if total == 0 {
		return 0
	}
	target := uint64(math.Ceil(q * float64(total)))
	if target == 0 {
		target = 1
	}
	var acc uint64
	for i, bound := range latencyBoundsUs {
		acc += h.buckets[i].Load()
		if acc >= target {
			return float64(bound) / 1000.0
		}
	}
	return float64(h.maxUs.Load()) / 1000.0
}

// MockStatsSnapshot 描述 Mock Worker 自身负载与处理耗时，用于 I1 压测有效性自检。
type MockStatsSnapshot struct {
	ActiveStreams   int64   `json:"active_streams"`
	TotalStreams    uint64  `json:"total_streams"`
	ChunksProcessed uint64  `json:"chunks_processed"`
	FencesProcessed uint64  `json:"fences_processed"`
	ProcP50Ms       float64 `json:"proc_p50_ms"`
	ProcP95Ms       float64 `json:"proc_p95_ms"`
	ProcP99Ms       float64 `json:"proc_p99_ms"`
	ProcMaxMs       float64 `json:"proc_max_ms"`
}

// StatsSnapshot 返回当前 Mock Worker 的无锁统计快照。
func (w *Worker) StatsSnapshot() MockStatsSnapshot {
	return MockStatsSnapshot{
		ActiveStreams:   w.activeStreams.Load(),
		TotalStreams:    w.totalStreams.Load(),
		ChunksProcessed: w.chunksProcessed.Load(),
		FencesProcessed: w.fencesProcessed.Load(),
		ProcP50Ms:       w.procHist.quantileMs(0.50),
		ProcP95Ms:       w.procHist.quantileMs(0.95),
		ProcP99Ms:       w.procHist.quantileMs(0.99),
		ProcMaxMs:       float64(w.procHist.maxUs.Load()) / 1000.0,
	}
}

type replayTimingAcc struct {
	count uint32
	sumUs uint64
	maxUs uint64
}

func (a *replayTimingAcc) add(us uint64) {
	if us == 0 {
		us = 1
	}
	a.count++
	a.sumUs += us
	if us > a.maxUs {
		a.maxUs = us
	}
}

const mockReplayMaxChunkBytes = 3200

func (a *replayTimingAcc) drain(fenceWaitUs uint64) *asrv1.WorkerTiming {
	if a.count == 0 && fenceWaitUs == 0 {
		return nil
	}
	t := &asrv1.WorkerTiming{
		DecodeCount:      a.count,
		DecodeSumTotalUs: a.sumUs,
		DecodeMaxTotalUs: a.maxUs,
		FenceQueueWaitUs: fenceWaitUs,
	}
	a.count = 0
	a.sumUs = 0
	a.maxUs = 0
	return t
}

// streamingRecognizeReplay 实现方向 4 兼容的轻量 Mock Replay 双向流（含分段、FenceAck、InputAnchor 与 WorkerTiming）。
func (w *Worker) streamingRecognizeReplay(stream asrv1.ASRService_StreamingRecognizeServer) error {
	ctx := stream.Context()

	first, err := stream.Recv()
	if err != nil {
		if ctx.Err() != nil {
			return status.FromContextError(ctx.Err()).Err()
		}
		return status.Errorf(codes.InvalidArgument, "missing replay start: %v", err)
	}
	startReq := first.GetStart()
	if startReq == nil || len(first.GetData()) != 0 || first.GetFence() != nil {
		return status.Error(codes.InvalidArgument, "first replay frame must be start")
	}
	if startReq.Profile != w.cfg.ReplayProfile || startReq.SegmentBytes != w.cfg.SegmentBytes {
		return status.Error(codes.FailedPrecondition, "replay profile or segment_bytes mismatch")
	}
	if startReq.BaseOffset >= w.cfg.MaxAudioBytes || startReq.BaseOffset%w.cfg.SegmentBytes != 0 {
		return status.Error(codes.InvalidArgument, "invalid replay base_offset")
	}

	if err := stream.Send(&asrv1.StreamingRecognizeResponse{
		Ready: &asrv1.ReplayReady{
			Profile:       w.cfg.ReplayProfile,
			BaseOffset:    startReq.BaseOffset,
			SegmentBytes:  w.cfg.SegmentBytes,
			MaxAudioBytes: w.cfg.MaxAudioBytes,
			MaxChunkBytes: mockReplayMaxChunkBytes,
		},
	}); err != nil {
		return err
	}

	segBytes := w.cfg.SegmentBytes
	partialStepBytes := uint64(w.cfg.PartialEvery) * uint64(audio.BytesPerSecond) / uint64(time.Second)
	if partialStepBytes == 0 {
		partialStepBytes = 16000
	}

	cursor := startReq.BaseOffset
	seg := cursor/segBytes + 1
	segStart := (seg - 1) * segBytes
	segEnd := seg * segBytes
	nextPartialAt := segStart + partialStepBytes
	var revision uint64
	var lastFence uint64
	segFinalized := false
	var timing replayTimingAcc

	for {
		req, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			if cursor == startReq.BaseOffset {
				return status.Error(codes.InvalidArgument, "no audio received")
			}
			if !segFinalized && cursor > segStart {
				if err := wait(ctx, w.cfg.ResponseDelay); err != nil {
					return status.FromContextError(err).Err()
				}
				revision++
				resp := &asrv1.StreamingRecognizeResponse{
					SegmentId: strconv.FormatUint(seg, 10),
					Text:      w.cfg.FinalText,
					IsFinal:   true,
					Revision:  revision,
					InputAnchor: &asrv1.ResultInputAnchor{
						EndOffset: cursor,
						Origin:    asrv1.ResultInputAnchor_INPUT_END,
					},
					Timing: timing.drain(0),
				}
				if err := stream.Send(resp); err != nil {
					return err
				}
			}
			return nil
		}
		if err != nil {
			if ctx.Err() != nil {
				return status.FromContextError(ctx.Err()).Err()
			}
			return status.Errorf(codes.Internal, "receive replay frame: %v", err)
		}
		if req.GetStart() != nil {
			return status.Error(codes.InvalidArgument, "duplicate replay start")
		}
		if fence := req.GetFence(); fence != nil {
			if len(req.GetData()) != 0 || fence.Id == 0 || fence.Id <= lastFence || fence.EndOffset != cursor {
				return status.Error(codes.InvalidArgument, "invalid replay fence")
			}
			w.fencesProcessed.Add(1)
			if err := stream.Send(&asrv1.StreamingRecognizeResponse{
				FenceAck: &asrv1.ReplayFence{
					Id:        fence.Id,
					EndOffset: fence.EndOffset,
				},
				Timing: timing.drain(1),
			}); err != nil {
				return err
			}
			lastFence = fence.Id
			continue
		}

		chunk := req.GetData()
		if len(chunk) == 0 {
			return status.Error(codes.InvalidArgument, "empty replay audio")
		}
		if len(chunk)%audio.BytesDepth != 0 {
			return status.Errorf(codes.InvalidArgument, "invalid PCM chunk size %d", len(chunk))
		}
		if len(chunk) > mockReplayMaxChunkBytes {
			return status.Error(codes.ResourceExhausted, "audio chunk limit exceeded")
		}
		if cursor+uint64(len(chunk)) > w.cfg.MaxAudioBytes {
			return status.Error(codes.ResourceExhausted, "max_audio_bytes exceeded")
		}

		procStart := time.Now()
		if err := w.processChunk(ctx); err != nil {
			return status.FromContextError(err).Err()
		}
		elapsedUs := uint64(time.Since(procStart).Microseconds())
		if elapsedUs == 0 {
			elapsedUs = 1
		}
		w.procHist.observe(elapsedUs)
		w.chunksProcessed.Add(1)
		timing.add(elapsedUs)

		remaining := uint64(len(chunk))
		for remaining > 0 {
			if segFinalized {
				seg++
				segStart = (seg - 1) * segBytes
				segEnd = seg * segBytes
				nextPartialAt = segStart + partialStepBytes
				revision = 0
				segFinalized = false
			}
			space := segEnd - cursor
			step := remaining
			if step > space {
				step = space
			}
			cursor += step
			remaining -= step

			if cursor == segEnd {
				if err := wait(ctx, w.cfg.ResponseDelay); err != nil {
					return status.FromContextError(err).Err()
				}
				revision++
				segFinalized = true
				resp := &asrv1.StreamingRecognizeResponse{
					SegmentId: strconv.FormatUint(seg, 10),
					Text:      w.cfg.FinalText,
					IsFinal:   true,
					Revision:  revision,
					InputAnchor: &asrv1.ResultInputAnchor{
						EndOffset: segEnd,
						Origin:    asrv1.ResultInputAnchor_SEGMENT_END,
					},
					Timing: timing.drain(0),
				}
				if err := stream.Send(resp); err != nil {
					return err
				}
				continue
			}

			if cursor >= nextPartialAt {
				if err := wait(ctx, w.cfg.ResponseDelay); err != nil {
					return status.FromContextError(err).Err()
				}
				revision++
				// 按段内步序确定性选择文本，确保重放签名严格一致。
				textIdx := int((revision - 1) % uint64(len(w.cfg.PartialTexts)))
				text := fmt.Sprintf("%s#%d", w.cfg.PartialTexts[textIdx], revision)
				resp := &asrv1.StreamingRecognizeResponse{
					SegmentId: strconv.FormatUint(seg, 10),
					Text:      text,
					IsFinal:   false,
					Revision:  revision,
					InputAnchor: &asrv1.ResultInputAnchor{
						EndOffset: cursor,
						Origin:    asrv1.ResultInputAnchor_AUDIO_CHUNK,
					},
					Timing: timing.drain(0),
				}
				if err := stream.Send(resp); err != nil {
					return err
				}
				for nextPartialAt <= cursor {
					nextPartialAt += partialStepBytes
				}
			}
		}
	}
}
