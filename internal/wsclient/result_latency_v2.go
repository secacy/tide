package wsclient

import (
	"sort"
	"time"

	"github.com/secacy/tide-artisan/internal/wsprotocol"
)

// V2ResultLatencies 保留整个尝试的测量分母，失败场次也返回已有观测。
// Samples 仅包含 seq 校验通过的首次结果；预算耗尽后继续累计 ResultsSeen。
type V2ResultLatencies struct {
	ResultsSeen    uint64            `json:"results_seen"`
	DroppedResults uint64            `json:"dropped_results"`
	DroppedChunks  uint64            `json:"dropped_chunks"`
	Samples        []V2ResultLatency `json:"samples"`
}

// V2ResultLatency 不含文本或音频。Seconds 非 nil 才是有效延迟，单位秒。
// Kind 为固定的来源与 partial/final 分类；Status 描述无法关联的原因。
type V2ResultLatency struct {
	Seq       uint64   `json:"seq,string"`
	EndOffset uint64   `json:"end_offset,string"`
	Kind      string   `json:"kind"`
	Status    string   `json:"status"`
	Seconds   *float64 `json:"seconds"`
}

// v2TimedChunk 记录首次实际 Write 尝试，不随 ACK 回收或重发刷新。
type v2TimedChunk struct {
	start, end uint64
	at         time.Time
}

// v2TimedResult 只保留常数大小的关联值，不保留消息或可变锚点指针。
type v2TimedResult struct {
	sample     V2ResultLatency
	receivedAt time.Time
	origin     string
}

// v2ResultLatencyTracker 由协调者独占，清理完成后统一关联以容忍回执迟到。
// 两张表只保留预算内的前缀，超限不淘汰旧条目、不影响业务状态。
type v2ResultLatencyTracker struct {
	maxChunks, maxResults                                    int
	chunks                                                   []v2TimedChunk
	results                                                  []v2TimedResult
	writtenUntil, resultsSeen, droppedResults, droppedChunks uint64
	endAt                                                    time.Time
	endOffset                                                uint64
}

// observeWrite 接收每个实际写回执，包括失败但可能已送达的尝试。
// 原场恢复只重发原块边界；单调高水位跳过重发，不把失败尝试移到后续时间。
func (t *v2ResultLatencyTracker) observeWrite(r v2WriteReceipt) {
	if r.startedAt.IsZero() {
		return
	}
	switch r.kind {
	case v2WriteAudio:
		if r.audioBytes <= 0 || r.offset < t.writtenUntil {
			return
		}
		end := r.offset + uint64(r.audioBytes) // 协议授权已检查累计 offset 不溢出。
		t.writtenUntil = end
		if len(t.chunks) == t.maxChunks {
			t.droppedChunks++
			return
		}
		t.chunks = append(t.chunks, v2TimedChunk{start: r.offset, end: end, at: r.startedAt})
	case v2WriteEnd:
		if t.endAt.IsZero() {
			t.endAt, t.endOffset = r.startedAt, r.offset
		}
	}
}

// observeResult 必须在 checkResult 成功且非重复之后、业务回调之前调用。
// 未知来源不保存任意字符串，固定归为 unknown，避免增加不受控标签。
func (t *v2ResultLatencyTracker) observeResult(r wsprotocol.SequencedResultMessage, receivedAt time.Time) {
	t.resultsSeen++
	if len(t.results) == t.maxResults {
		t.droppedResults++
		return
	}
	v := v2TimedResult{sample: V2ResultLatency{Seq: r.Seq}, receivedAt: receivedAt}
	if a := r.InputAnchor; a == nil {
		v.sample.Status = "missing_anchor"
	} else {
		v.sample.EndOffset = a.EndOffset
		switch a.Origin {
		case wsprotocol.InputOriginAudioChunk:
			v.origin, v.sample.Kind = a.Origin, "audio"
		case wsprotocol.InputOriginSegmentEnd:
			v.origin, v.sample.Kind = a.Origin, "segment"
		case wsprotocol.InputOriginInputEnd:
			v.origin, v.sample.Kind = a.Origin, "input_end"
		default:
			v.sample.Status = "unknown_origin"
		}
	}
	if v.sample.Kind == "" {
		v.sample.Kind = "unknown"
	}
	if r.IsFinal {
		v.sample.Kind += "_final"
	} else {
		v.sample.Kind += "_partial"
	}
	t.results = append(t.results, v)
}

// finish 在所有连接写任务退出、回执排空后调用，计时不依赖任务交付顺序。
// 查找包含终点的原块，分段终点可以位于块内部；不推测文字与输入的对齐。
func (t *v2ResultLatencyTracker) finish() *V2ResultLatencies {
	out := &V2ResultLatencies{ResultsSeen: t.resultsSeen, DroppedResults: t.droppedResults, DroppedChunks: t.droppedChunks, Samples: make([]V2ResultLatency, len(t.results))}
	for i, v := range t.results {
		s := v.sample
		if s.Status != "" {
			out.Samples[i] = s
			continue
		}
		var from time.Time
		switch {
		case s.EndOffset%2 != 0 || s.EndOffset > t.writtenUntil:
			s.Status = "invalid_offset"
		case v.origin == wsprotocol.InputOriginInputEnd:
			if t.endAt.IsZero() {
				s.Status = "missing_write_time"
			} else if s.EndOffset != t.endOffset {
				s.Status = "invalid_offset"
			} else {
				from = t.endAt
			}
		case s.EndOffset == 0:
			s.Status = "invalid_offset"
		default:
			j := sort.Search(len(t.chunks), func(j int) bool { return t.chunks[j].end >= s.EndOffset })
			if j == len(t.chunks) || s.EndOffset <= t.chunks[j].start {
				s.Status = "missing_write_time"
			} else {
				from = t.chunks[j].at
			}
		}
		if s.Status == "" {
			if from.IsZero() || v.receivedAt.IsZero() {
				s.Status = "missing_write_time"
			} else if v.receivedAt.Before(from) {
				s.Status = "invalid_time"
			} else {
				seconds := v.receivedAt.Sub(from).Seconds()
				s.Seconds, s.Status = &seconds, "measured"
			}
		}
		out.Samples[i] = s
	}
	return out
}
