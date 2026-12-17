package gateway

import (
	"sort"
	"strconv"
	"time"

	asrv1 "github.com/secacy/tide-artisan/proto/tide/asr/v1"
)

// replayMeta 是通过结构校验的单条识别结果坐标。
type replayMeta struct {
	segment uint64
	end     uint64
	origin  asrv1.ResultInputAnchor_Origin
	isFinal bool
}

type replayFrame struct {
	offset     uint64
	data       []byte
	charge     uint64
	receivedAt time.Time
}

// replayHistory 由重放 actor 独占，维护未回收音频历史、段级定稿位置与 partial 抑制水位。
type replayHistory struct {
	runtime                         *failoverRuntime
	frames                          []replayFrame
	staged                          replayFrame
	hasStaged                       bool
	end, queuedEnd, start, finalEnd uint64
	committedFinalSeg               uint64 // 已提交定稿的最大段号，用于段级 final 幂等。
	deliveredEnd                    uint64 // 已交付结果的最大音频偏移。
	replayWatermark                 uint64 // 迁移切换时冻结的 partial 抑制水位。
	bytes                           uint64
}

func (h *replayHistory) reserve(offset uint64, data []byte) error {
	return h.reserveInternal(offset, data, true, time.Time{})
}

func (h *replayHistory) reserveAt(offset uint64, data []byte, receivedAt time.Time) error {
	return h.reserveInternal(offset, data, true, receivedAt)
}

// reserveOwnedAt 接管调用方已独立拷贝且只读的音频切片，避免与 audioInputBuffer 重复拷贝。
func (h *replayHistory) reserveOwnedAt(offset uint64, owned []byte, receivedAt time.Time) error {
	return h.reserveInternal(offset, owned, false, receivedAt)
}

func (h *replayHistory) reserveInternal(offset uint64, data []byte, copyData bool, receivedAt time.Time) error {
	n := uint64(len(data))
	c := h.runtime.cfg
	if h.hasStaged || offset != h.end || n == 0 || n%2 != 0 || n > replayMaxChunkBytes || offset > c.MaxAudioBytes || n > c.MaxAudioBytes-offset {
		return errReplayProtocol
	}
	if n > c.MaxReplayBytes-h.bytes || len(h.frames) >= c.MaxReplayChunks || !h.runtime.budget.reserve(n) {
		return ErrReplayBudget
	}
	stored := data
	if copyData {
		stored = append([]byte(nil), data...)
	}
	h.staged = replayFrame{offset: offset, data: stored, charge: n, receivedAt: receivedAt}
	h.hasStaged = true
	h.bytes += n
	return nil
}
func (h *replayHistory) admit() error {
	if !h.hasStaged {
		return errReplayProtocol
	}
	f := h.staged
	h.staged = replayFrame{}
	h.hasStaged = false
	h.frames = append(h.frames, f)
	h.end += uint64(len(f.data))
	return nil
}
func (h *replayHistory) discard() {
	if h.hasStaged {
		h.bytes -= h.staged.charge
		h.runtime.budget.release(h.staged.charge)
		h.staged = replayFrame{}
		h.hasStaged = false
	}
}
func (h *replayHistory) frame(offset uint64) (replayFrame, bool) {
	// h.frames 按 offset 严格递增且不重叠，使用二分定位避免长重放历史上的 O(N) 线性扫描。
	idx := sort.Search(len(h.frames), func(i int) bool {
		return h.frames[i].offset+uint64(len(h.frames[i].data)) > offset
	})
	if idx < len(h.frames) {
		f := h.frames[idx]
		if offset >= f.offset && offset < f.offset+uint64(len(f.data)) {
			return replayFrame{offset: offset, data: f.data[offset-f.offset:], charge: f.charge, receivedAt: f.receivedAt}, true
		}
	}
	return replayFrame{}, false
}
func (h *replayHistory) checkpoint() {
	// Keep the last finalized segment while no next-segment audio is admitted;
	// it is needed if final was committed but the normal RPC terminal is lost.
	cut := h.finalEnd
	if cut == 0 {
		return
	}
	if h.end == cut {
		cut = (cut - 1) / h.runtime.cfg.SegmentBytes * h.runtime.cfg.SegmentBytes
	}

	if cut > h.start {
		h.start = cut
	}
}
func (h *replayHistory) trim(pin uint64) {
	old := h.start
	h.checkpoint()
	if h.start > pin {
		h.start = max(old, pin/h.runtime.cfg.SegmentBytes*h.runtime.cfg.SegmentBytes)
	}
	kept := h.frames[:0]
	for _, f := range h.frames {
		end := f.offset + uint64(len(f.data))
		if end <= h.start {
			h.bytes -= f.charge
			h.runtime.budget.release(f.charge)
			continue
		}
		if f.offset < h.start {
			f.data = f.data[h.start-f.offset:]
			f.offset = h.start
		}
		kept = append(kept, f)
	}
	clear(h.frames[len(kept):])
	h.frames = kept
}

// onFailover 在切换到替代 attempt 时冻结 partial 抑制水位。
func (h *replayHistory) onFailover() {
	if h.deliveredEnd > h.replayWatermark {
		h.replayWatermark = h.deliveredEnd
	}
}

// validate 校验响应字段、段范围和 final 边界是否符合协议约定。
func (h *replayHistory) validate(r *asrv1.StreamingRecognizeResponse) (replayMeta, error) {
	seg, e := strconv.ParseUint(r.SegmentId, 10, 64)
	a := r.InputAnchor
	if e != nil || seg == 0 || r.Revision == 0 || a == nil || r.Progress != nil || r.Ready != nil || r.FenceAck != nil || len(r.Text) > replayMaxTextBytes {
		return replayMeta{}, errReplayProtocol
	}
	c := h.runtime.cfg
	if seg > (c.MaxAudioBytes-1)/c.SegmentBytes+1 || (seg-1)*c.SegmentBytes >= a.EndOffset || a.EndOffset > min(seg*c.SegmentBytes, h.queuedEnd) || a.Origin < asrv1.ResultInputAnchor_AUDIO_CHUNK || a.Origin > asrv1.ResultInputAnchor_INPUT_END {
		return replayMeta{}, errReplayProtocol
	}
	if a.Origin == asrv1.ResultInputAnchor_SEGMENT_END && a.EndOffset%c.SegmentBytes != 0 {
		return replayMeta{}, errReplayProtocol
	}
	expectedFinalEnd := min(seg*c.SegmentBytes, h.end)
	expectedOrigin := asrv1.ResultInputAnchor_INPUT_END
	if expectedFinalEnd%c.SegmentBytes == 0 {
		expectedOrigin = asrv1.ResultInputAnchor_SEGMENT_END
	}
	if r.IsFinal && (a.EndOffset != expectedFinalEnd || a.Origin != expectedOrigin) {
		return replayMeta{}, errReplayProtocol
	}
	return replayMeta{segment: seg, end: a.EndOffset, origin: a.Origin, isFinal: r.IsFinal}, nil
}

// shouldSuppress 按段级 final 幂等与 partial 进度水位判定结果是否应静默抑制。
func (h *replayHistory) shouldSuppress(m replayMeta) (bool, error) {
	if m.isFinal {
		if m.segment <= h.committedFinalSeg {
			return true, nil
		}
		if m.segment != h.committedFinalSeg+1 {
			return false, ErrReplayMismatch
		}
		return false, nil
	}
	if m.segment <= h.committedFinalSeg || m.end <= h.replayWatermark {
		return true, nil
	}
	return false, nil
}

// commit 记录已落盘的识别结果，推进已交付偏移水位与段级定稿号。
func (h *replayHistory) commit(r *asrv1.StreamingRecognizeResponse) error {
	m, e := h.validate(r)
	if e != nil {
		return e
	}
	if m.end > h.deliveredEnd {
		h.deliveredEnd = m.end
	}
	if m.isFinal {
		if m.segment > h.committedFinalSeg {
			h.committedFinalSeg = m.segment
		}
		if m.end > h.finalEnd {
			h.finalEnd = m.end
		}
	}
	return nil
}

func (h *replayHistory) close() {
	h.discard()
	h.runtime.budget.release(h.bytes)
	h.bytes = 0
	h.frames = nil
}

// caughtUp compares against logical admission, not just frames already handed
// to the virtual stream. A staged reservation is not yet committed admission.
func (h *replayHistory) caughtUp(acked uint64) bool {
	return !h.hasStaged && acked <= h.end && h.end-acked <= replayCaughtUpToleranceBytes
}
