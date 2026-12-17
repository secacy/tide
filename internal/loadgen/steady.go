package loadgen

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/secacy/tide-artisan/internal/audio"
	"github.com/secacy/tide-artisan/internal/telemetry"
	"github.com/secacy/tide-artisan/internal/wsclient"
	"github.com/secacy/tide-artisan/internal/wsprotocol"
)

// runSteady 以固定并发数错峰爬坡并持续滚动续场，维持稳态观测窗口并输出聚合统计（防 stdout 与磁盘 FD 失真）。
// 若稳态窗口内存在失败场次或序号乱序，则在完整落盘 summary 后返回非 nil 错误。
func runSteady(ctx context.Context, cfg Config, client *wsclient.V2Client, pcmBytes []byte, output io.Writer) error {
	expected := uint64(len(pcmBytes))
	audioDur := audio.DurationFromBytes(len(pcmBytes))

	registry := telemetry.NewRegistry()
	m := NewObservations(registry)
	server, err := telemetry.Listen(cfg.MetricsListen, registry)
	if err != nil {
		return fmt.Errorf("listen for load client metrics: %w", err)
	}
	defer server.Close()

	baseStart := time.Now().Add(cfg.StartDelay)
	if err := waitUntil(ctx, baseStart); err != nil {
		return err
	}
	steadyStart := baseStart.Add(cfg.RampDuration)
	steadyEnd := steadyStart.Add(cfg.SteadyDuration)

	var (
		mu               sync.Mutex
		nextID           atomic.Int64
		totalSessions    int
		steadySessions   int
		completedSteady  int
		canceledPlanned  int
		failedSteady     int
		seqErrors        int
		failureBreakdown = map[string]int{}
		chunkLagBuckets  = make([]int, len(wsclient.AudioWriteLagBoundsMs)+1)
		chunkLagMaxMs    float64
		sendLagMs        []float64
		partialMs        []float64
		tailMs           []float64
	)

	var wg sync.WaitGroup
	for lane := range cfg.SteadyConcurrency {
		wg.Add(1)
		go func(laneID int) {
			defer wg.Done()
			rng := rand.New(rand.NewPCG(cfg.Seed+uint64(laneID)+1, 0x9e3779b97f4a7c15))
			if cfg.RampDuration > 0 && cfg.SteadyConcurrency > 1 {
				offset := time.Duration(int64(cfg.RampDuration) * int64(laneID) / int64(cfg.SteadyConcurrency))
				if err := waitUntil(ctx, baseStart.Add(offset)); err != nil {
					return
				}
			}

			for time.Now().Before(steadyEnd) && ctx.Err() == nil {
				sid := int(nextID.Add(1))
				started := time.Now()
				m.started.Inc()

				plannedCancel := cfg.CancelRate > 0 && rng.Float64() < cfg.CancelRate
				var lastSeq uint64
				var localSeqErr bool

				sessCtx, cancelSess := context.WithTimeout(ctx, cfg.Timeout)
				var cancelTimer *time.Timer
				if plannedCancel {
					minDelay := max(500*time.Millisecond, audioDur/5)
					span := max(time.Second, audioDur*3/5)
					cancelAfter := minDelay + time.Duration(rng.Int64N(int64(span)))
					cancelTimer = time.AfterFunc(cancelAfter, cancelSess)
				}

				src := io.NopCloser(bytes.NewReader(pcmBytes))
				result, runErr := client.Run(sessCtx, src, wsclient.WithV2OnResult(func(_ context.Context, msg wsprotocol.SequencedResultMessage, _ time.Time) error {
					if msg.Seq != lastSeq+1 {
						localSeqErr = true
					}
					lastSeq = msg.Seq
					return nil
				}))
				if cancelTimer != nil {
					cancelTimer.Stop()
				}
				cancelSess()
				finished := time.Now()

				r := Report{
					Session:        sid,
					PlannedStartAt: started.UTC(),
					StartedAt:      started.UTC(),
					FinishedAt:     finished.UTC(),
				}
				r.Classify(expected, result, runErr, false)
				r = m.Record(r, result)

				// 仅将与稳态窗口重叠且在稳态开始之后结束的会话计入稳态 SLO 统计，避免爬坡尖刺污染。
				inSteady := !finished.Before(steadyStart) && started.Before(steadyEnd)
				mu.Lock()
				totalSessions++
				if inSteady {
					steadySessions++
					if localSeqErr {
						seqErrors++
					}
					if plannedCancel && (errors.Is(runErr, context.Canceled) || r.Outcome == "canceled" || r.Outcome == "completed") {
						canceledPlanned++
					} else if r.Outcome == "completed" {
						completedSteady++
					} else {
						failedSteady++
						key := r.Outcome
						if r.FailureKind != "" {
							key += ":" + r.FailureKind
						}
						if r.EntryErrorCode != "" {
							key += ":" + r.EntryErrorCode
						}
						if r.FailureCode != "" {
							key += ":" + r.FailureCode
						}
						failureBreakdown[key]++
					}
					if r.SendLag != nil {
						ms := *r.SendLag * 1000.0
						sendLagMs = append(sendLagMs, ms)
						if ms > chunkLagMaxMs {
							chunkLagMaxMs = ms
						}
					}
					for bi, cnt := range result.Timings.AudioWriteLagBuckets {
						chunkLagBuckets[bi] += cnt
					}
					if r.Tail != nil {
						tailMs = append(tailMs, *r.Tail*1000.0)
					}
					if r.ResultLatencies != nil {
						for _, s := range r.ResultLatencies.Samples {
							if s.Kind == "audio_partial" && s.Status == "measured" && s.Seconds != nil {
								partialMs = append(partialMs, *s.Seconds*1000.0)
							}
						}
					}
				}
				mu.Unlock()
			}
		}(lane)
	}
	wg.Wait()

	summary := SteadySummary{
		SteadyConcurrency:       cfg.SteadyConcurrency,
		AudioSeconds:            len(pcmBytes) / audio.BytesPerSecond,
		RampDurationSeconds:     cfg.RampDuration.Seconds(),
		SteadyDurationSeconds:   cfg.SteadyDuration.Seconds(),
		SteadyStartAt:           steadyStart.UTC(),
		SteadyEndAt:             steadyEnd.UTC(),
		CancelRate:              cfg.CancelRate,
		SessionsTotal:           totalSessions,
		SessionsSteadyWindow:    steadySessions,
		SessionsCompleted:       completedSteady,
		SessionsPlannedCanceled: canceledPlanned,
		SessionsFailed:          failedSteady,
		SeqErrors:               seqErrors,
		FailureBreakdown:        failureBreakdown,
		ChunkSendLagMs:          SummarizeLagBuckets(chunkLagBuckets, chunkLagMaxMs),
		SendLagMs:               SummarizeMs(sendLagMs),
		AudioPartialMs:          SummarizeMs(partialMs),
		EndToCompletedMs:        SummarizeMs(tailMs),
	}

	raw, err := json.MarshalIndent(summary, "", "  ")
	if err != nil {
		return err
	}
	if cfg.SummaryOut != "" {
		if err := os.WriteFile(cfg.SummaryOut, raw, 0o644); err != nil {
			return fmt.Errorf("write summary-out: %w", err)
		}
	}
	if !cfg.Quiet {
		_, _ = output.Write(append(raw, '\n'))
	}
	var steadyErr error
	if failedSteady > 0 || seqErrors > 0 {
		steadyErr = fmt.Errorf("steady run finished with %d failed sessions and %d sequence errors", failedSteady, seqErrors)
	}
	return errors.Join(steadyErr, waitUntil(ctx, time.Now().Add(cfg.ScrapeLinger)))
}
