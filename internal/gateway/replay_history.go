package gateway

import (
	"crypto/sha256"
	"fmt"
	asrv1 "github.com/secacy/tide-artisan/proto/tide/asr/v1"
	"strconv"
	"time"
)

type replayKey struct{ segment, revision uint64 }
type replaySignature struct {
	hash   [32]byte
	end    uint64
	origin asrv1.ResultInputAnchor_Origin
	final  bool
}
type replayFrame struct {
	offset     uint64
	data       []byte
	charge     uint64
	receivedAt time.Time
}

// replayHistory is owned solely by the replay actor. Staged admission cannot
// be sent until the logical coordinator commits it. Original chunk suffixes
// survive checkpoint trimming; a clipped allocation retains its full charge.
type replayHistory struct {
	runtime                         *failoverRuntime
	frames                          []replayFrame
	staged                          replayFrame
	hasStaged                       bool
	end, queuedEnd, start, finalEnd uint64
	bytes                           uint64
	ledger                          map[replayKey]replaySignature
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
	if h.hasStaged || offset != h.end || n == 0 || n%2 != 0 || n > 3200 || offset > c.MaxAudioBytes || n > c.MaxAudioBytes-offset {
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
	for _, f := range h.frames {
		end := f.offset + uint64(len(f.data))
		if offset >= f.offset && offset < end {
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
	for key := range h.ledger {
		if key.segment <= h.start/h.runtime.cfg.SegmentBytes {
			delete(h.ledger, key)
		}
	}
}
func (h *replayHistory) signature(r *asrv1.StreamingRecognizeResponse) (replayKey, replaySignature, error) {
	seg, e := strconv.ParseUint(r.SegmentId, 10, 64)
	a := r.InputAnchor
	if e != nil || seg == 0 || r.Revision == 0 || a == nil || r.Progress != nil || r.Ready != nil || r.FenceAck != nil || len(r.Text) > 4096 {
		return replayKey{}, replaySignature{}, errReplayProtocol
	}
	c := h.runtime.cfg
	if seg > (c.MaxAudioBytes-1)/c.SegmentBytes+1 || (seg-1)*c.SegmentBytes >= a.EndOffset || a.EndOffset > min(seg*c.SegmentBytes, h.queuedEnd) || a.Origin < asrv1.ResultInputAnchor_AUDIO_CHUNK || a.Origin > asrv1.ResultInputAnchor_INPUT_END {
		return replayKey{}, replaySignature{}, errReplayProtocol
	}
	if a.Origin == asrv1.ResultInputAnchor_SEGMENT_END && a.EndOffset%c.SegmentBytes != 0 {
		return replayKey{}, replaySignature{}, errReplayProtocol
	}
	expectedFinalEnd := min(seg*c.SegmentBytes, h.end)
	expectedOrigin := asrv1.ResultInputAnchor_INPUT_END
	if expectedFinalEnd%c.SegmentBytes == 0 {
		expectedOrigin = asrv1.ResultInputAnchor_SEGMENT_END
	}
	if r.IsFinal && (a.EndOffset != expectedFinalEnd || a.Origin != expectedOrigin) {
		return replayKey{}, replaySignature{}, errReplayProtocol
	}
	return replayKey{seg, r.Revision}, replaySignature{sha256.Sum256([]byte(r.Text)), a.EndOffset, a.Origin, r.IsFinal}, nil
}
func (h *replayHistory) check(r *asrv1.StreamingRecognizeResponse) (bool, error) {
	k, s, e := h.signature(r)
	if e != nil {
		return false, e
	}
	if old, ok := h.ledger[k]; ok {
		if old != s {
			return false, fmt.Errorf("%w: segment %d revision %d", ErrReplayMismatch, k.segment, k.revision)
		}
		return true, nil
	}
	if len(h.ledger) >= h.runtime.cfg.MaxRevisions {
		return false, ErrReplayBudget
	}
	return false, nil
}
func (h *replayHistory) commit(r *asrv1.StreamingRecognizeResponse) error {
	k, s, e := h.signature(r)
	if e != nil {
		return e
	}
	h.ledger[k] = s
	if r.IsFinal {
		h.finalEnd = s.end
	}
	return nil
}
func (h *replayHistory) close() {
	h.discard()
	h.runtime.budget.release(h.bytes)
	h.bytes = 0
	h.frames = nil
	h.ledger = nil
}

// caughtUp compares against logical admission, not just frames already handed
// to the virtual stream. A staged reservation is not yet committed admission.
func (h *replayHistory) caughtUp(acked uint64) bool {
	return !h.hasStaged && acked <= h.end && h.end-acked <= 6400
}
