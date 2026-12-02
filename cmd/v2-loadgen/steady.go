package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"os"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/secacy/tide-artisan/internal/telemetry"
	"github.com/secacy/tide-artisan/internal/wsclient"
	"github.com/secacy/tide-artisan/internal/wsprotocol"
)

type latencySummaryJSON struct {
	Count  int      `json:"count"`
	P50Ms  *float64 `json:"p50_ms"`
	P95Ms  *float64 `json:"p95_ms"`
	P99Ms  *float64 `json:"p99_ms"`
	P999Ms *float64 `json:"p999_ms"`
	MaxMs  *float64 `json:"max_ms"`
}

type steadySummaryJSON struct {
	SteadyConcurrency       int                `json:"steady_concurrency"`
	AudioSeconds            int                `json:"audio_seconds"`
	RampDurationSeconds     float64            `json:"ramp_duration_seconds"`
	SteadyDurationSeconds   float64            `json:"steady_duration_seconds"`
	SteadyStartAt           time.Time          `json:"steady_start_at"`
	SteadyEndAt             time.Time          `json:"steady_end_at"`
	CancelRate              float64            `json:"cancel_rate"`
	SessionsTotal           int                `json:"sessions_total"`
	SessionsSteadyWindow    int                `json:"sessions_steady_window"`
	SessionsCompleted       int                `json:"sessions_completed"`
	SessionsPlannedCanceled int                `json:"sessions_planned_canceled"`
	SessionsFailed          int                `json:"sessions_failed"`
	SeqErrors               int                `json:"seq_errors"`
	FailureBreakdown        map[string]int     `json:"failure_breakdown"`
	ChunkSendLagMs          latencySummaryJSON `json:"chunk_send_lag_ms"`
	SendLagMs               latencySummaryJSON `json:"send_lag_ms"`
	AudioPartialMs          latencySummaryJSON `json:"audio_partial_ms"`
	EndToCompletedMs        latencySummaryJSON `json:"end_to_completed_ms"`
}

func summarizeLagBuckets(buckets []int, maxMs float64) latencySummaryJSON {
	var total int
	for _, c := range buckets {
		total += c
	}
	if total == 0 {
		return latencySummaryJSON{}
	}
	pct := func(q float64) *float64 {
		target := max(1, int(math.Ceil(q*float64(total))))
		acc := 0
		for i, c := range buckets {
			acc += c
			if acc >= target {
				var v float64
				if i < len(wsclient.AudioWriteLagBoundsMs) {
					v = wsclient.AudioWriteLagBoundsMs[i]
				} else {
					v = math.Round(maxMs*1000) / 1000
				}
				return &v
			}
		}
		v := math.Round(maxMs*1000) / 1000
		return &v
	}
	maxV := math.Round(maxMs*1000) / 1000
	return latencySummaryJSON{
		Count:  total,
		P50Ms:  pct(0.50),
		P95Ms:  pct(0.95),
		P99Ms:  pct(0.99),
		P999Ms: pct(0.999),
		MaxMs:  &maxV,
	}
}

func summarizeMs(vals []float64) latencySummaryJSON {
	n := len(vals)
	if n == 0 {
		return latencySummaryJSON{}
	}
	sorted := append([]float64(nil), vals...)
	sort.Float64s(sorted)
	pct := func(q float64) *float64 {
		idx := max(1, int(math.Ceil(q*float64(n)))) - 1
		if idx >= n {
			idx = n - 1
		}
		v := math.Round(sorted[idx]*1000) / 1000
		return &v
	}
	maxV := math.Round(sorted[n-1]*1000) / 1000
	return latencySummaryJSON{
		Count:  n,
		P50Ms:  pct(0.50),
		P95Ms:  pct(0.95),
		P99Ms:  pct(0.99),
		P999Ms: pct(0.999),
		MaxMs:  &maxV,
	}
}

// runSteady 以固定并发数错峰爬坡并持续滚动续场，维持稳态观测窗口并输出聚合统计（防 stdout 与磁盘 FD 失真）。
func runSteady(ctx context.Context, c config, pcmBytes []byte, output io.Writer) error {
	expected := uint64(len(pcmBytes))
	clientConfig := wsclient.V2Config{
		URL:                    c.url,
		Realtime:               true,
		ObserveTimings:         true,
		ObserveResultLatencies: c.resultLatencies,
		MaxTimingChunks:        c.timingChunks,
		MaxTimingResults:       c.timingResults,
	}
	if c.resume {
		clientConfig.Resume = &wsclient.V2ResumeConfig{}
	}

	registry := telemetry.NewRegistry()
	m := newObservations(registry)
	server, err := telemetry.Listen(c.addr, registry)
	if err != nil {
		return fmt.Errorf("listen for load client metrics: %w", err)
	}
	defer server.Close()

	baseStart := time.Now().Add(c.startDelay)
	if err := waitUntil(ctx, baseStart); err != nil {
		return err
	}
	steadyStart := baseStart.Add(c.rampDuration)
	steadyEnd := steadyStart.Add(c.steadyDuration)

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
	for lane := range c.steadyConcurrency {
		wg.Add(1)
		go func(laneID int) {
			defer wg.Done()
			rng := rand.New(rand.NewPCG(c.seed+uint64(laneID)+1, 0x9e3779b97f4a7c15))
			if c.rampDuration > 0 && c.steadyConcurrency > 1 {
				offset := time.Duration(int64(c.rampDuration) * int64(laneID) / int64(c.steadyConcurrency))
				if err := waitUntil(ctx, baseStart.Add(offset)); err != nil {
					return
				}
			}

			for time.Now().Before(steadyEnd) && ctx.Err() == nil {
				sid := int(nextID.Add(1))
				started := time.Now()
				m.started.Inc()

				plannedCancel := c.cancelRate > 0 && rng.Float64() < c.cancelRate
				var lastSeq uint64
				var localSeqErr bool

				cfgCopy := clientConfig
				cfgCopy.OnResult = func(_ context.Context, msg wsprotocol.SequencedResultMessage, _ time.Time) error {
					if msg.Seq != lastSeq+1 {
						localSeqErr = true
					}
					lastSeq = msg.Seq
					return nil
				}
				runClient, err := wsclient.NewV2(cfgCopy)
				if err != nil {
					mu.Lock()
					totalSessions++
					failedSteady++
					failureBreakdown["client_init"]++
					mu.Unlock()
					continue
				}

				sessCtx, cancelSess := context.WithTimeout(ctx, c.timeout)
				var cancelTimer *time.Timer
				if plannedCancel {
					audioDur := time.Duration(len(pcmBytes)) * time.Second / 32000
					minDelay := max(500*time.Millisecond, audioDur/5)
					span := max(time.Second, audioDur*3/5)
					cancelAfter := minDelay + time.Duration(rng.Int64N(int64(span)))
					cancelTimer = time.AfterFunc(cancelAfter, cancelSess)
				}

				src := io.NopCloser(bytes.NewReader(pcmBytes))
				result, runErr := runClient.Run(sessCtx, src)
				if cancelTimer != nil {
					cancelTimer.Stop()
				}
				cancelSess()
				finished := time.Now()

				r := report{
					Session:        sid,
					PlannedStartAt: started.UTC(),
					StartedAt:      started.UTC(),
					FinishedAt:     finished.UTC(),
				}
				r.classify(expected, result, runErr, false)
				r = m.record(r, result)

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

	summary := steadySummaryJSON{
		SteadyConcurrency:       c.steadyConcurrency,
		AudioSeconds:            len(pcmBytes) / 32000,
		RampDurationSeconds:     c.rampDuration.Seconds(),
		SteadyDurationSeconds:   c.steadyDuration.Seconds(),
		SteadyStartAt:           steadyStart.UTC(),
		SteadyEndAt:             steadyEnd.UTC(),
		CancelRate:              c.cancelRate,
		SessionsTotal:           totalSessions,
		SessionsSteadyWindow:    steadySessions,
		SessionsCompleted:       completedSteady,
		SessionsPlannedCanceled: canceledPlanned,
		SessionsFailed:          failedSteady,
		SeqErrors:               seqErrors,
		FailureBreakdown:        failureBreakdown,
		ChunkSendLagMs:          summarizeLagBuckets(chunkLagBuckets, chunkLagMaxMs),
		SendLagMs:               summarizeMs(sendLagMs),
		AudioPartialMs:          summarizeMs(partialMs),
		EndToCompletedMs:        summarizeMs(tailMs),
	}

	raw, err := json.MarshalIndent(summary, "", "  ")
	if err != nil {
		return err
	}
	if c.summaryOut != "" {
		if err := os.WriteFile(c.summaryOut, raw, 0o644); err != nil {
			return fmt.Errorf("write summary-out: %w", err)
		}
	}
	if !c.quiet {
		_, _ = output.Write(append(raw, '\n'))
	}
	return waitUntil(ctx, time.Now().Add(c.linger))
}
