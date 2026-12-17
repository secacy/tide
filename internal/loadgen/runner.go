package loadgen

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"sync"
	"time"

	"github.com/secacy/tide-artisan/internal/telemetry"
	"github.com/secacy/tide-artisan/internal/wsclient"
	"github.com/secacy/tide-artisan/internal/wsprotocol"
)

// Run 按配置执行 v2 压测（batch 或 steady 模式），向 output 输出报告并暴露 Prometheus 指标。
func Run(ctx context.Context, cfg Config, output io.Writer) error {
	if cfg.AudioSeconds <= 0 {
		cfg.AudioSeconds = 6
	}
	clientConfig := wsclient.V2Config{
		URL:                    cfg.URL,
		Realtime:               true,
		ObserveTimings:         true,
		ObserveResultLatencies: cfg.ResultLatencies,
		MaxTimingChunks:        cfg.MaxTimingChunks,
		MaxTimingResults:       cfg.MaxTimingResults,
	}
	if cfg.Resume {
		clientConfig.Resume = &wsclient.V2ResumeConfig{}
	}
	client, err := wsclient.NewV2(clientConfig)
	if err != nil {
		return err
	}
	pcmBytes, err := loadPCM(cfg.AudioPath, cfg.AudioSeconds)
	if err != nil {
		return err
	}
	if cfg.SteadyConcurrency > 0 {
		return runSteady(ctx, cfg, client, pcmBytes, output)
	}
	return runBatch(ctx, cfg, client, pcmBytes, output)
}

func runBatch(ctx context.Context, cfg Config, client *wsclient.V2Client, pcmBytes []byte, output io.Writer) error {
	expected := uint64(len(pcmBytes))
	registry := telemetry.NewRegistry()
	m := NewObservations(registry)
	server, err := telemetry.Listen(cfg.MetricsListen, registry)
	if err != nil {
		return fmt.Errorf("listen for load client metrics: %w", err)
	}
	defer server.Close()
	log.Printf("load client metrics listening on %s", server.Addr)

	var workers sync.WaitGroup
	var outputMu sync.Mutex
	var batchErr error
	encoder := json.NewEncoder(output)
	next := time.Now().Add(cfg.StartDelay)
	for id := 1; id <= cfg.Sessions; id++ {
		planned := next
		if err := waitUntil(ctx, planned); err != nil {
			break
		}
		next = next.Add(cfg.Interval)
		workers.Go(func() {
			started := time.Now()
			m.started.Inc()
			source := io.NopCloser(bytes.NewReader(pcmBytes))
			var updates []TranscriptUpdate
			var runOpts []wsclient.V2RunOption
			if cfg.RecordTranscripts {
				runOpts = append(runOpts, wsclient.WithV2OnResult(func(_ context.Context, msg wsprotocol.SequencedResultMessage, _ time.Time) error {
					var end uint64
					var origin string
					if msg.InputAnchor != nil {
						end = msg.InputAnchor.EndOffset
						origin = msg.InputAnchor.Origin
					}
					updates = append(updates, TranscriptUpdate{
						Seq:     msg.Seq,
						Segment: msg.SegmentID,
						Text:    msg.Text,
						Final:   msg.IsFinal,
						End:     end,
						Origin:  origin,
					})
					return nil
				}))
			}
			sessionCtx, cancel := context.WithTimeout(ctx, cfg.Timeout)
			result, runErr := client.Run(sessionCtx, source, runOpts...)
			cancel()

			r := Report{
				Session:        id,
				PlannedStartAt: planned.UTC(),
				StartedAt:      started.UTC(),
				FinishedAt:     time.Now().UTC(),
				StartLag:       started.Sub(planned).Seconds(),
				Updates:        updates,
			}
			r.Classify(expected, result, runErr, false)
			r = m.Record(r, result)
			outputMu.Lock()
			defer outputMu.Unlock()
			if writeErr := encoder.Encode(r); writeErr != nil && batchErr == nil {
				batchErr = writeErr
			}
			if r.Outcome != "completed" && batchErr == nil {
				batchErr = fmt.Errorf("session %d: %s", id, r.Outcome)
			}
		})
	}
	workers.Wait()
	return errors.Join(batchErr, waitUntil(ctx, time.Now().Add(cfg.ScrapeLinger)))
}

func waitUntil(ctx context.Context, at time.Time) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if delay := time.Until(at); delay > 0 {
		timer := time.NewTimer(delay)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
		}
	}
	return ctx.Err()
}
