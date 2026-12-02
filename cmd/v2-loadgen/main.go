// v2-loadgen sends a finite, optionally staggered v2 batch and publishes client timings.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/secacy/tide-artisan/internal/telemetry"
	"github.com/secacy/tide-artisan/internal/wsclient"
	"github.com/secacy/tide-artisan/internal/wsprotocol"
)

type config struct {
	url, addr, audioPath        string
	sessions                    int
	interval, timeout           time.Duration
	startDelay, linger          time.Duration
	resume                      bool
	resultLatencies             bool
	recordTranscripts           bool
	timingChunks, timingResults int
	steadyConcurrency           int
	rampDuration                time.Duration
	steadyDuration              time.Duration
	audioSeconds                int
	cancelRate                  float64
	seed                        uint64
	summaryOut                  string
	quiet                       bool
}

func main() {
	var c config
	flag.StringVar(&c.url, "url", "ws://127.0.0.1:8080/v2/asr", "v2 WebSocket URL")
	flag.StringVar(&c.addr, "metrics-listen", "127.0.0.1:9092", "Prometheus scrape address")
	flag.StringVar(&c.audioPath, "pcm", "", "16 kHz mono S16LE raw PCM input; empty generates silence of -audio-seconds")
	flag.IntVar(&c.sessions, "sessions", 1, "number of planned session attempts (batch mode)")
	flag.DurationVar(&c.interval, "interval", 0, "time between scheduled starts (batch mode)")
	flag.DurationVar(&c.timeout, "timeout", time.Minute, "deadline per session, including setup and completion")
	flag.DurationVar(&c.startDelay, "start-delay", 5*time.Second, "wait for an initial scrape before starting the batch")
	flag.DurationVar(&c.linger, "scrape-linger", 10*time.Second, "keep serving metrics after the batch finishes")
	flag.BoolVar(&c.resume, "resume", false, "enable finite same-session recovery")
	flag.BoolVar(&c.resultLatencies, "result-latencies", false, "associate each unique result with its Worker input anchor; requires Worker result-input-anchors")
	flag.BoolVar(&c.recordTranscripts, "record-transcripts", false, "include ordered transcript updates in per-session JSON report for I1 verification")
	flag.IntVar(&c.timingChunks, "max-timing-chunks", 4096, "maximum original audio write timestamps per session")
	flag.IntVar(&c.timingResults, "max-timing-results", 4096, "maximum unique result measurements per session")
	flag.IntVar(&c.steadyConcurrency, "steady-concurrency", 0, "if > 0, maintain N concurrent rolling sessions over ramp+steady window")
	flag.DurationVar(&c.rampDuration, "ramp-duration", 20*time.Second, "staggered ramp duration in steady mode")
	flag.DurationVar(&c.steadyDuration, "steady-duration", 120*time.Second, "steady-state measurement duration in steady mode")
	flag.IntVar(&c.audioSeconds, "audio-seconds", 6, "generated silence length in seconds when -pcm is empty")
	flag.Float64Var(&c.cancelRate, "cancel-rate", 0, "fraction [0,1] of steady-mode sessions canceled mid-stream")
	flag.Uint64Var(&c.seed, "seed", 42, "deterministic PRNG seed for steady-mode cancel injection")
	flag.StringVar(&c.summaryOut, "summary-out", "", "path to write steady-mode JSON summary")
	flag.BoolVar(&c.quiet, "quiet", false, "suppress stdout JSON output in steady mode")
	flag.Parse()
	if flag.NArg() != 0 || c.sessions <= 0 || c.interval < 0 || c.timeout <= 0 || c.linger < 0 || c.startDelay < 0 || c.addr == "" || c.timingChunks < 0 || c.timingResults < 0 || c.steadyConcurrency < 0 || c.rampDuration < 0 || c.steadyDuration < 0 || c.audioSeconds <= 0 || c.cancelRate < 0 || c.cancelRate > 1 {
		log.Fatal("invalid load configuration")
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, c, os.Stdout); err != nil {
		log.Fatal(err)
	}
}

type observations struct {
	started, complete, resumeAttempts, resumed prometheus.Counter
	outcomes                                   *prometheus.CounterVec
	firstText, endToCompleted, audioWriteLag   prometheus.Histogram
	resultResponse                             *prometheus.HistogramVec
	resultSamples                              *prometheus.CounterVec
	timingDropped                              *prometheus.CounterVec
}

func newObservations(registry *prometheus.Registry) observations {
	counter := func(name, help string) prometheus.Counter {
		return prometheus.NewCounter(prometheus.CounterOpts{Name: "tide_loadgen_v2_" + name + "_total", Help: help})
	}
	histogram := func(name, help string, buckets []float64) prometheus.Histogram {
		return prometheus.NewHistogram(prometheus.HistogramOpts{Name: "tide_loadgen_v2_" + name + "_seconds", Help: help, Buckets: buckets})
	}
	latency := []float64{.01, .025, .05, .1, .25, .5, .75, 1, 1.25, 1.5, 2, 3, 5, 10, 15, 30}
	m := observations{
		started:        counter("attempts", "V2 session attempts started by the load client."),
		complete:       counter("completed", "Successful v2 sessions with the expected offset and completion ACK written."),
		resumeAttempts: counter("resume_attempts", "Reconnect dials for an existing logical session."),
		resumed:        counter("resumes", "Recovery handshakes accepted by the client."),
		outcomes:       prometheus.NewCounterVec(prometheus.CounterOpts{Name: "tide_loadgen_v2_outcomes_total", Help: "Finished v2 attempts by client outcome."}, []string{"outcome"}),
		firstText:      histogram("first_text", "Run start to first nonempty text received and successfully applied.", latency),
		endToCompleted: histogram("end_to_completed", "First successfully written end start to verified completed receive time.", latency),
		audioWriteLag:  histogram("max_audio_write_lag", "Maximum lag of first writes behind the audio source schedule, one observation per session.", []float64{.001, .005, .01, .025, .05, .1, .2, .5, 1, 2, 5, 10}),
		resultResponse: prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "tide_loadgen_v2_result_response_seconds", Help: "Original anchor chunk (or input end) write attempt start to unique result receive, published at session exit; includes decode and recovery wait.", Buckets: []float64{.001, .0025, .005, .01, .025, .05, .1, .25, .5, 1, 2, 5, 10, 30}}, []string{"kind", "outcome"}),
		resultSamples:  prometheus.NewCounterVec(prometheus.CounterOpts{Name: "tide_loadgen_v2_result_latency_samples_total", Help: "Retained unique result measurements, including missing or invalid anchors."}, []string{"kind", "status", "outcome"}),
		timingDropped:  prometheus.NewCounterVec(prometheus.CounterOpts{Name: "tide_loadgen_v2_timing_dropped_total", Help: "Measurement metadata omitted due to per-session budgets; does not interrupt transcription."}, []string{"kind"}),
	}
	for _, outcome := range []string{"completed", "entry_rejected", "timed_out", "canceled", "failed"} {
		m.outcomes.WithLabelValues(outcome)
	}
	registry.MustRegister(m.started, m.complete, m.resumeAttempts, m.resumed, m.outcomes, m.firstText, m.endToCompleted, m.audioWriteLag, m.resultResponse, m.resultSamples, m.timingDropped)
	return m
}

type transcriptUpdate struct {
	Seq     uint64 `json:"seq"`
	Segment string `json:"segment"`
	Text    string `json:"text"`
	Final   bool   `json:"final"`
	End     uint64 `json:"end"`
	Origin  string `json:"origin"`
}

type report struct {
	ResultLatencies *wsclient.V2ResultLatencies `json:"result_latencies,omitempty"`
	Updates         []transcriptUpdate          `json:"updates,omitempty"`
	Session         int                         `json:"session"`
	Outcome        string `json:"outcome"`
	FailureKind    string `json:"failure_kind,omitempty"`
	FailureCode    string `json:"failure_code,omitempty"`
	EntryErrorCode string `json:"entry_error_code,omitempty"`
	PlannedStartAt  time.Time                   `json:"planned_start_at"` // 原始绝对到达计划。
	StartedAt       time.Time                   `json:"started_at"`       // 开始该场尝试，含本地音频源准备。
	RunStartedAt    *time.Time                  `json:"run_started_at"`   // 未进入客户端 Run 时为 null。
	FinishedAt      time.Time                   `json:"finished_at"`      // 客户端得出终态，还未写报告。
	StartLag        float64                     `json:"start_lag_seconds"`
	First           *float64                    `json:"first_text_seconds"`
	Tail            *float64                    `json:"end_to_completed_seconds"`
	SendLag         *float64                    `json:"max_audio_write_lag_seconds"`
	AudioWrites     int                         `json:"audio_write_samples"`
	Offset          uint64                      `json:"final_offset"`
	ResumeAttempts  int                         `json:"resume_attempts"`
	Resumed         int                         `json:"resumes"`
}

// classify 维持已有 outcome 分类，另记录客户端能确定的细分原因。
// 入场公开码只描述握手失败，服务端收尾错误仍以 Gateway 指标和日志为准。
func (r *report) classify(expected uint64, result wsclient.V2RunResult, err error, sourceOpenFailed bool) {
	r.Outcome = "failed"
	var entry *wsclient.V2EntryError
	var sessionErr *wsclient.V2SessionError
	switch {
	case sourceOpenFailed:
		r.FailureKind = "source_open"
	case err == nil && result.Completed && result.FinalOffset == expected && result.CompletionAckWritten:
		r.Outcome = "completed"
	case errors.As(err, &entry) && result.ResumeAttempts == 0:
		r.Outcome, r.FailureKind = "entry_rejected", "gateway_entry"
		r.EntryErrorCode = publicEntryCode(entry.Code)
	case errors.As(err, &sessionErr):
		r.FailureKind = "session_failed"
		r.FailureCode = string(sessionErr.Code)
	case errors.Is(err, context.DeadlineExceeded):
		r.Outcome, r.FailureKind = "timed_out", "deadline_exceeded"
	case errors.Is(err, context.Canceled):
		r.Outcome, r.FailureKind = "canceled", "canceled"
	case errors.Is(err, wsclient.ErrV2RecoveryExhausted):
		r.FailureKind = "recovery_exhausted"
	case errors.Is(err, wsclient.ErrV2Incomplete):
		r.FailureKind = "incomplete"
	case err != nil:
		r.FailureKind = "client_error"
	case !result.Completed:
		r.FailureKind = "completion_unverified"
	case result.FinalOffset != expected:
		r.FailureKind = "final_offset_mismatch"
	default:
		r.FailureKind = "completion_ack_missing"
	}
}

func publicEntryCode(code wsprotocol.V2ErrorCode) string {
	switch code {
	case wsprotocol.V2ErrorServiceStopping, wsprotocol.V2ErrorHandshakeLimit, wsprotocol.V2ErrorSessionLimit,
		wsprotocol.V2ErrorInvalidHandshake, wsprotocol.V2ErrorEntryTimeout, wsprotocol.V2ErrorResumeUnavailable,
		wsprotocol.V2ErrorSessionBusy, wsprotocol.V2ErrorReplayGap, wsprotocol.V2ErrorInvalidResumePosition,
		wsprotocol.V2ErrorWorkerUnavailable, wsprotocol.V2ErrorInternalError:
		return string(code)
	default:
		return "unknown"
	}
}

func (m observations) record(r report, result wsclient.V2RunResult) report {
	if r.Outcome == "completed" {
		m.complete.Inc()
	}
	m.outcomes.WithLabelValues(r.Outcome).Inc()
	m.resumeAttempts.Add(float64(result.ResumeAttempts))
	m.resumed.Add(float64(result.ResumedConnections))
	t := result.Timings
	if !t.RunStartedAt.IsZero() {
		started := t.RunStartedAt.UTC()
		r.RunStartedAt = &started
	}
	r.Offset, r.AudioWrites = result.FinalOffset, t.AudioWriteSamples
	r.ResumeAttempts, r.Resumed = result.ResumeAttempts, result.ResumedConnections
	r.First = observeBetween(m.firstText, t.RunStartedAt, t.FirstTextAt)
	r.Tail = observeBetween(m.endToCompleted, t.EndWriteStartedAt, t.CompletedAt)
	if t.AudioWriteSamples > 0 {
		lag := t.MaxAudioWriteLag.Seconds()
		m.audioWriteLag.Observe(lag)
		r.SendLag = &lag
	}
	r.ResultLatencies = result.ResultLatencies
	if l := result.ResultLatencies; l != nil {
		m.timingDropped.WithLabelValues("chunks").Add(float64(l.DroppedChunks))
		m.timingDropped.WithLabelValues("results").Add(float64(l.DroppedResults))
		for _, s := range l.Samples {
			m.resultSamples.WithLabelValues(s.Kind, s.Status, r.Outcome).Inc()
			if s.Status == "measured" && s.Seconds != nil {
				m.resultResponse.WithLabelValues(s.Kind, r.Outcome).Observe(*s.Seconds)
			}
		}
	}
	return r
}

func observeBetween(metric prometheus.Histogram, from, to time.Time) *float64 {
	if from.IsZero() || to.IsZero() || to.Before(from) {
		return nil
	}
	value := to.Sub(from).Seconds()
	metric.Observe(value)
	return &value
}

func run(ctx context.Context, c config, output io.Writer) error {
	clientConfig := wsclient.V2Config{URL: c.url, Realtime: true, ObserveTimings: true, ObserveResultLatencies: c.resultLatencies, MaxTimingChunks: c.timingChunks, MaxTimingResults: c.timingResults}
	if c.resume {
		clientConfig.Resume = &wsclient.V2ResumeConfig{}
	}
	client, err := wsclient.NewV2(clientConfig)
	if err != nil {
		return err
	}
	if c.audioSeconds <= 0 {
		c.audioSeconds = 6
	}
	var pcmBytes []byte
	if c.audioPath != "" {
		info, err := os.Stat(c.audioPath)
		if err != nil {
			return err
		}
		if !info.Mode().IsRegular() || info.Size() <= 0 || info.Size()%2 != 0 {
			return errors.New("PCM input must be a nonempty, sample-aligned regular file")
		}
		pcmBytes, err = os.ReadFile(c.audioPath)
		if err != nil {
			return err
		}
	} else {
		pcmBytes = make([]byte, c.audioSeconds*32000)
	}
	if c.steadyConcurrency > 0 {
		return runSteady(ctx, c, pcmBytes, output)
	}
	expected := uint64(len(pcmBytes))
	openSource := func() (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(pcmBytes)), nil
	}
	registry := telemetry.NewRegistry()
	m := newObservations(registry)
	server, err := telemetry.Listen(c.addr, registry)
	if err != nil {
		return fmt.Errorf("listen for load client metrics: %w", err)
	}
	defer server.Close()
	log.Printf("load client metrics listening on %s", server.Addr)

	var workers sync.WaitGroup
	var outputMu sync.Mutex
	var batchErr error
	encoder := json.NewEncoder(output)
	next := time.Now().Add(c.startDelay)
	for id := 1; id <= c.sessions; id++ {
		planned := next
		if err := waitUntil(ctx, planned); err != nil {
			break
		}
		next = next.Add(c.interval)
		workers.Go(func() {
			started := time.Now()
			m.started.Inc()
			source, err := openSource()
			sourceOpenFailed := err != nil
			var result wsclient.V2RunResult
			var updates []transcriptUpdate
			if !sourceOpenFailed {
				runClient := client
				if c.recordTranscripts {
					cfgCopy := clientConfig
					cfgCopy.OnResult = func(_ context.Context, msg wsprotocol.SequencedResultMessage, _ time.Time) error {
						var end uint64
						var origin string
						if msg.InputAnchor != nil {
							end = msg.InputAnchor.EndOffset
							origin = msg.InputAnchor.Origin
						}
						updates = append(updates, transcriptUpdate{
							Seq:     msg.Seq,
							Segment: msg.SegmentID,
							Text:    msg.Text,
							Final:   msg.IsFinal,
							End:     end,
							Origin:  origin,
						})
						return nil
					}
					runClient, err = wsclient.NewV2(cfgCopy)
					if err != nil {
						sourceOpenFailed = true
					}
				}
				if !sourceOpenFailed {
					sessionCtx, cancel := context.WithTimeout(ctx, c.timeout)
					defer cancel()
					result, err = runClient.Run(sessionCtx, source)
				}
			}
			r := report{
				Session: id, PlannedStartAt: planned.UTC(), StartedAt: started.UTC(),
				FinishedAt: time.Now().UTC(), StartLag: started.Sub(planned).Seconds(),
				Updates: updates,
			}
			r.classify(expected, result, err, sourceOpenFailed)
			r = m.record(r, result)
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
	return errors.Join(batchErr, waitUntil(ctx, time.Now().Add(c.linger)))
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
