package wsclient

import (
	"context"
	"errors"
	"io"
	"math"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/secacy/tide-artisan/internal/wsprotocol"
)

func anchoredResult(seq, end uint64, origin string, final bool) wsprotocol.SequencedResultMessage {
	return wsprotocol.SequencedResultMessage{Type: wsprotocol.MessageTypeResult, Seq: seq, IsFinal: final, InputAnchor: &wsprotocol.ResultInputAnchor{EndOffset: end, Origin: origin}}
}

func requireLatency(t *testing.T, sample V2ResultLatency, kind, status string, seconds float64) {
	t.Helper()
	if sample.Kind != kind || sample.Status != status {
		t.Fatalf("sample=%+v, want %s/%s", sample, kind, status)
	}
	if status == "measured" {
		if sample.Seconds == nil || math.Abs(*sample.Seconds-seconds) > 1e-9 {
			t.Fatalf("seconds=%v, want %.9f", sample.Seconds, seconds)
		}
	} else if sample.Seconds != nil {
		t.Fatal("invalid observation became a zero latency sample")
	}
}

func TestResultLatencyAssociation(t *testing.T) {
	at := time.Now()
	for _, tc := range []struct {
		name, origin, kind, status string
		end                        uint64
		final                      bool
		seconds                    float64
	}{
		{"first boundary", "AUDIO_CHUNK", "audio_partial", "measured", 4, false, .5},
		{"inside second chunk", "SEGMENT_END", "segment_final", "measured", 6, true, .4},
		{"segment flush partial", "SEGMENT_END", "segment_partial", "measured", 4, false, .5},
		{"input flush partial", "INPUT_END", "input_end_partial", "measured", 8, false, .2},
		{"input final", "INPUT_END", "input_end_final", "measured", 8, true, .2},
		{"unknown", "FUTURE", "unknown_partial", "unknown_origin", 4, false, 0},
		{"zero audio", "AUDIO_CHUNK", "audio_partial", "invalid_offset", 0, false, 0},
		{"odd", "AUDIO_CHUNK", "audio_partial", "invalid_offset", 3, false, 0},
		{"future offset", "AUDIO_CHUNK", "audio_partial", "invalid_offset", 10, false, 0},
		{"wrong input end", "INPUT_END", "input_end_final", "invalid_offset", 4, true, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tracker := &v2ResultLatencyTracker{maxChunks: 2, maxResults: 2}
			// 结果先交付，回执随后到达，最终关联仍应成功。
			tracker.observeResult(anchoredResult(1, tc.end, tc.origin, tc.final), at.Add(500*time.Millisecond))
			tracker.observeWrite(v2WriteReceipt{kind: v2WriteAudio, offset: 0, audioBytes: 4, startedAt: at, err: io.ErrClosedPipe})
			tracker.observeWrite(v2WriteReceipt{kind: v2WriteAudio, offset: 0, audioBytes: 4, startedAt: at.Add(50 * time.Millisecond)})
			tracker.observeWrite(v2WriteReceipt{kind: v2WriteAudio, offset: 4, audioBytes: 4, startedAt: at.Add(100 * time.Millisecond)})
			tracker.observeWrite(v2WriteReceipt{kind: v2WriteEnd, offset: 8, startedAt: at.Add(300 * time.Millisecond), err: io.ErrClosedPipe})
			tracker.observeWrite(v2WriteReceipt{kind: v2WriteEnd, offset: 8, startedAt: at.Add(400 * time.Millisecond)})
			out := tracker.finish()
			if out.ResultsSeen != 1 || out.DroppedChunks != 0 || len(out.Samples) != 1 {
				t.Fatal(out)
			}
			requireLatency(t, out.Samples[0], tc.kind, tc.status, tc.seconds)
		})
	}
}

func TestResultLatencyMissingTimeAndBudgets(t *testing.T) {
	at := time.Now()
	tracker := &v2ResultLatencyTracker{maxChunks: 1, maxResults: 4}
	tracker.observeWrite(v2WriteReceipt{kind: v2WriteAudio, audioBytes: 4, startedAt: at})
	tracker.observeWrite(v2WriteReceipt{kind: v2WriteAudio, offset: 4, audioBytes: 4, startedAt: at})
	tracker.observeWrite(v2WriteReceipt{kind: v2WriteAudio, offset: 4, audioBytes: 4, startedAt: at.Add(time.Second)})
	tracker.observeResult(wsprotocol.SequencedResultMessage{Seq: 1}, at)
	tracker.observeResult(anchoredResult(2, 8, "AUDIO_CHUNK", false), at.Add(time.Second))
	tracker.observeResult(anchoredResult(3, 4, "AUDIO_CHUNK", false), at.Add(-time.Second))
	tracker.observeResult(anchoredResult(4, 8, "INPUT_END", true), at)
	tracker.observeResult(anchoredResult(5, 4, "AUDIO_CHUNK", true), at)
	out := tracker.finish()
	if out.ResultsSeen != 5 || out.DroppedResults != 1 || out.DroppedChunks != 1 || len(out.Samples) != 4 || len(tracker.chunks) != 1 {
		t.Fatal(out)
	}
	requireLatency(t, out.Samples[0], "unknown_partial", "missing_anchor", 0)
	requireLatency(t, out.Samples[1], "audio_partial", "missing_write_time", 0)
	requireLatency(t, out.Samples[2], "audio_partial", "invalid_time", 0)
	requireLatency(t, out.Samples[3], "input_end_final", "missing_write_time", 0)

	empty := &v2ResultLatencyTracker{maxChunks: 1, maxResults: 1}
	empty.observeWrite(v2WriteReceipt{kind: v2WriteEnd, startedAt: at})
	empty.observeResult(anchoredResult(1, 0, "INPUT_END", true), at.Add(time.Millisecond))
	requireLatency(t, empty.finish().Samples[0], "input_end_final", "measured", .001)
}

// 一次真实协调循环覆盖回执迟到、失败写入、原块重发、重复结果和 end 刷新。
// 虚拟时钟与 I/O 屏障使延迟断言不依赖调度速度。
func TestV2ResultLatencyRecoveryAndReceiptOrdering(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		pr, pw := io.Pipe()
		defer pw.Close()
		f := newRecoveryFixture(t, V2Config{ChunkBytes: 4, ObserveResultLatencies: true, OnResult: func(_ context.Context, r wsprotocol.SequencedResultMessage, _ time.Time) error {
			// 业务方修改收到的可选指针不能污染已冻结的计时依据。
			if r.InputAnchor != nil {
				r.InputAnchor.EndOffset = 999
			}
			return nil
		}}, pr, nil)
		_, _ = pw.Write([]byte("aabb"))
		first := takeRecoveryWrite(t, f.first, wsprotocol.V2InputAudio)
		time.Sleep(25 * time.Millisecond)
		f.first.send(anchoredResult(1, 4, "AUDIO_CHUNK", false))
		synctest.Wait() // 结果先到，实际 Write 尚未返回。
		first.reply <- io.ErrClosedPipe
		request := <-f.dials
		time.Sleep(200 * time.Millisecond)
		_ = pw.Close()
		conn := newControlledV2Connection()
		request.reply <- recoveryDialReply{conn: conn}
		takeRecoveryHandshake(t, conn)
		conn.send(resumedReady(2, 0, 1, false))
		replay := takeRecoveryWrite(t, conn, wsprotocol.V2InputAudio)
		conn.send(anchoredResult(1, 4, "AUDIO_CHUNK", false))
		conn.send(anchoredResult(2, 2, "SEGMENT_END", true))
		synctest.Wait()
		time.Sleep(50 * time.Millisecond)
		replay.reply <- nil
		end := takeRecoveryWrite(t, conn, wsprotocol.V2InputEnd)
		time.Sleep(20 * time.Millisecond)
		conn.send(anchoredResult(3, 4, "INPUT_END", false))
		conn.send(anchoredResult(4, 4, "INPUT_END", true))
		synctest.Wait()
		end.reply <- nil
		conn.send(wsprotocol.CompletedMessage{Type: wsprotocol.MessageTypeCompleted, Generation: 2, FinalOffset: 4, LastSeq: 4})
		for {
			call := <-conn.writes
			control, _ := wsprotocol.DecodeV2Control(call.data)
			call.reply <- nil
			if control.Kind == wsprotocol.V2InputCompletedAck {
				break
			}
		}
		out := f.finish(t, nil)
		l := out.result.ResultLatencies
		if l == nil || l.ResultsSeen != 4 || len(l.Samples) != 4 || l.DroppedChunks != 0 || out.result.ResumeAttempts != 1 {
			t.Fatalf("out=%+v latencies=%+v", out.result, l)
		}
		requireLatency(t, l.Samples[0], "audio_partial", "measured", .025)
		requireLatency(t, l.Samples[1], "segment_final", "measured", .225)
		requireLatency(t, l.Samples[2], "input_end_partial", "measured", .020)
		requireLatency(t, l.Samples[3], "input_end_final", "measured", .020)
	})
}

func TestV2ResultLatencyFailedRunDrainsWriteReceipt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		pr, pw := io.Pipe()
		defer pw.Close()
		cause := errors.New("application failed")
		f := newRecoveryFixture(t, V2Config{ChunkBytes: 4, ObserveResultLatencies: true, OnResult: func(context.Context, wsprotocol.SequencedResultMessage, time.Time) error { return cause }}, pr, nil)
		_, _ = pw.Write([]byte("aabb"))
		_ = takeRecoveryWrite(t, f.first, wsprotocol.V2InputAudio) // 保持 Write 阻塞，清理负责取消及排空回执。
		time.Sleep(50 * time.Millisecond)
		f.first.send(anchoredResult(1, 4, "AUDIO_CHUNK", false))
		out := f.finish(t, cause)
		if out.result.Completed || out.result.AppliedSeq != 0 || out.result.ResultLatencies.ResultsSeen != 1 {
			t.Fatal(out.result)
		}
		requireLatency(t, out.result.ResultLatencies.Samples[0], "audio_partial", "measured", .05)
	})
}

func TestV2ResultLatencyOptInAndConfig(t *testing.T) {
	for _, cfg := range []V2Config{{URL: "ws://test", MaxTimingChunks: -1}, {URL: "ws://test", MaxTimingResults: -1}} {
		if _, err := NewV2(cfg); err == nil {
			t.Fatal("accepted negative timing budget")
		}
	}
	for _, enabled := range []bool{false, true} {
		c := v2TestClient(t, V2Config{URL: "ws://test", ObserveResultLatencies: enabled})
		r, err := c.newV2Run(context.Background(), io.NopCloser(strings.NewReader("")))
		if err != nil {
			t.Fatal(err)
		}
		if (r.observer.resultLatency != nil) != enabled || c.cfg.ObserveTimings != enabled {
			t.Fatal("incorrect opt-in")
		}
		r.cancel()
		if enabled && (c.cfg.MaxTimingChunks != 4096 || c.cfg.MaxTimingResults != 4096) {
			t.Fatal("incorrect budget defaults")
		}
	}
}

// 网关接收 ACK 回收 PCM 后，模型才返回结果，计时仍应保留原写入时间。
func TestV2ResultLatencyOutlivesAudioReplayCache(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		pr, pw := io.Pipe()
		defer pw.Close()
		cause := errors.New("stop after late result")
		f := newRecoveryFixture(t, V2Config{ChunkBytes: 4, MaxReplayBytes: 4, MaxReplayChunks: 1, ObserveResultLatencies: true, OnResult: func(context.Context, wsprotocol.SequencedResultMessage, time.Time) error { return cause }}, pr, nil)
		_, _ = pw.Write([]byte("aabb"))
		takeRecoveryWrite(t, f.first, wsprotocol.V2InputAudio).reply <- nil
		f.first.send(wsprotocol.AudioAckMessage{Type: wsprotocol.MessageTypeAudioAck, Generation: 1, NextOffset: 4})
		synctest.Wait()
		if f.run.state.audio.count != 0 {
			t.Fatal("audio ACK did not reclaim replay storage")
		}
		time.Sleep(100 * time.Millisecond)
		_, _ = pw.Write([]byte("ccdd"))
		takeRecoveryWrite(t, f.first, wsprotocol.V2InputAudio).reply <- nil
		f.first.send(anchoredResult(1, 4, "AUDIO_CHUNK", false))
		out := f.finish(t, cause)
		requireLatency(t, out.result.ResultLatencies.Samples[0], "audio_partial", "measured", .1)
	})
}
