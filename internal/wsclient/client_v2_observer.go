package wsclient

import (
	"time"

	"github.com/secacy/tide-artisan/internal/audio"
	"github.com/secacy/tide-artisan/internal/wsprotocol"
)

// v2RunObserver 聚合单次 Run 的计时观测与逐条结果延迟关联，仅由协调者及清理阶段串行读写。
type v2RunObserver struct {
	timings            V2RunTimings
	sourceEpoch        time.Time
	measuredAudioUntil uint64
	resultLatency      *v2ResultLatencyTracker
}

func newV2RunObserver(cfg V2Config) v2RunObserver {
	var tracker *v2ResultLatencyTracker
	if cfg.ObserveResultLatencies {
		tracker = &v2ResultLatencyTracker{
			maxChunks:  cfg.MaxTimingChunks,
			maxResults: cfg.MaxTimingResults,
		}
	}
	return v2RunObserver{resultLatency: tracker}
}

func (o *v2RunObserver) observeSourceEpoch(plannedAt time.Time) {
	if o.sourceEpoch.IsZero() {
		o.sourceEpoch = plannedAt
	}
}

func (o *v2RunObserver) observeResult(msg wsprotocol.SequencedResultMessage, receivedAt time.Time) {
	if o.resultLatency != nil {
		o.resultLatency.observeResult(msg, receivedAt)
	}
}

func (o *v2RunObserver) observeFirstText(text string, receivedAt time.Time, enabled bool) {
	if enabled && o.timings.FirstTextAt.IsZero() && text != "" {
		o.timings.FirstTextAt = receivedAt
	}
}

func (o *v2RunObserver) observeCompleted(receivedAt time.Time, enabled bool) {
	if enabled && o.timings.CompletedAt.IsZero() {
		o.timings.CompletedAt = receivedAt
	}
}

// observeWrite 使用实际 writer 写前时间戳；重放不重复采样音频排期滞后。
func (o *v2RunObserver) observeWrite(receipt v2WriteReceipt) {
	if receipt.startedAt.IsZero() {
		return
	}
	if o.resultLatency != nil {
		o.resultLatency.observeWrite(receipt)
	}
	switch receipt.kind {
	case v2WriteEnd:
		if receipt.err == nil && o.timings.EndWriteStartedAt.IsZero() {
			o.timings.EndWriteStartedAt = receipt.startedAt
		}
	case v2WriteAudio:
		if !o.sourceEpoch.IsZero() && receipt.offset >= o.measuredAudioUntil {
			seconds, remainder := receipt.offset/audio.BytesPerSecond, receipt.offset%audio.BytesPerSecond
			planned := o.sourceEpoch.Add(time.Duration(seconds)*time.Second + audio.DurationFromBytes(int(remainder)))
			lag := receipt.startedAt.Sub(planned)
			if lag < 0 {
				lag = 0
			}
			o.timings.MaxAudioWriteLag = max(o.timings.MaxAudioWriteLag, lag)
			lagMs := float64(lag.Microseconds()) / 1000.0
			bidx := len(AudioWriteLagBoundsMs)
			for i, bound := range AudioWriteLagBoundsMs {
				if lagMs <= bound {
					bidx = i
					break
				}
			}
			o.timings.AudioWriteLagBuckets[bidx]++
			o.timings.AudioWriteSamples++
			o.measuredAudioUntil = receipt.offset + uint64(receipt.audioBytes)
		}
	}
}

func (o *v2RunObserver) finishLatencies() *V2ResultLatencies {
	if o.resultLatency == nil {
		return nil
	}
	return o.resultLatency.finish()
}
