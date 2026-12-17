package loadgen

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/secacy/tide-artisan/internal/wsclient"
)

// Observations 持有压测客户端的 Prometheus 指标集合。
type Observations struct {
	started, complete, resumeAttempts, resumed prometheus.Counter
	outcomes                                   *prometheus.CounterVec
	firstText, endToCompleted, audioWriteLag   prometheus.Histogram
	resultResponse                             *prometheus.HistogramVec
	resultSamples                              *prometheus.CounterVec
	timingDropped                              *prometheus.CounterVec
}

// NewObservations 向指定 Registry 注册全套 tide_loadgen_v2_* 指标。
func NewObservations(registry *prometheus.Registry) Observations {
	counter := func(name, help string) prometheus.Counter {
		return prometheus.NewCounter(prometheus.CounterOpts{Name: "tide_loadgen_v2_" + name + "_total", Help: help})
	}
	histogram := func(name, help string, buckets []float64) prometheus.Histogram {
		return prometheus.NewHistogram(prometheus.HistogramOpts{Name: "tide_loadgen_v2_" + name + "_seconds", Help: help, Buckets: buckets})
	}
	latency := []float64{.01, .025, .05, .1, .25, .5, .75, 1, 1.25, 1.5, 2, 3, 5, 10, 15, 30}
	m := Observations{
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

// Record 将单场结果写入 Prometheus 指标并补齐 Report 中的时延与计数快照。
func (m Observations) Record(r Report, result wsclient.V2RunResult) Report {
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
