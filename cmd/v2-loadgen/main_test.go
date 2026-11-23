package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/secacy/tide-artisan/internal/wsclient"
	"github.com/secacy/tide-artisan/internal/wsprotocol"
)

func TestRunRecordsArrivalTimesWhenServerRejects(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusServiceUnavailable)
		_ = json.NewEncoder(w).Encode(wsprotocol.V2ErrorMessage{Type: wsprotocol.MessageTypeError, Code: wsprotocol.V2ErrorHandshakeLimit})
	}))
	defer server.Close()

	const interval = 10 * time.Millisecond
	var output bytes.Buffer
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err := run(ctx, config{
		url: "ws" + strings.TrimPrefix(server.URL, "http"), addr: "127.0.0.1:0",
		sessions: 3, interval: interval, timeout: 2 * time.Second,
	}, &output)
	if err == nil {
		t.Fatal("rejected batch returned success")
	}
	rows := make(map[int]report)
	decoder := json.NewDecoder(&output)
	for {
		var r report
		if err := decoder.Decode(&r); errors.Is(err, io.EOF) {
			break
		} else if err != nil {
			t.Fatal(err)
		}
		if _, duplicate := rows[r.Session]; duplicate {
			t.Fatalf("duplicate attempt %d", r.Session)
		}
		rows[r.Session] = r
	}
	if len(rows) != 3 {
		t.Fatalf("got %d report rows, want 3", len(rows))
	}
	for id := 1; id <= 3; id++ {
		r := rows[id]
		if r.Outcome != "entry_rejected" || r.FailureKind != "gateway_entry" || r.EntryErrorCode != "handshake_limit" {
			t.Fatalf("unexpected classification: %+v", r)
		}
		if r.PlannedStartAt.IsZero() || r.StartedAt.IsZero() || r.FinishedAt.IsZero() || r.RunStartedAt == nil ||
			r.StartedAt.Before(r.PlannedStartAt) || r.RunStartedAt.Before(r.StartedAt) || r.FinishedAt.Before(*r.RunStartedAt) || r.StartLag < 0 {
			t.Fatalf("invalid time boundaries: %+v", r)
		}
		if offset := r.PlannedStartAt.Sub(rows[1].PlannedStartAt); offset != time.Duration(id-1)*interval {
			t.Fatalf("attempt %d planned offset = %s", id, offset)
		}
		if r.First != nil || r.Tail != nil || r.SendLag != nil {
			t.Fatalf("rejected attempt has audio/result samples: %+v", r)
		}
	}
}

func TestResultLatencyReportsIncludeFailuresAndMissingSamples(t *testing.T) {
	registry := prometheus.NewRegistry()
	m := newObservations(registry)
	value := .037
	result := wsclient.V2RunResult{ResultLatencies: &wsclient.V2ResultLatencies{
		ResultsSeen: 4, DroppedResults: 1, DroppedChunks: 2,
		Samples: []wsclient.V2ResultLatency{
			{Seq: 1, EndOffset: 3200, Kind: "audio_partial", Status: "measured", Seconds: &value},
			{Seq: 2, EndOffset: 3200, Kind: "input_end_final", Status: "measured", Seconds: &value},
			{Seq: 3, Kind: "unknown_partial", Status: "missing_anchor"},
		},
	}}
	r := m.record(report{Outcome: "failed"}, result)
	data, err := json.Marshal(r)
	if err != nil {
		t.Fatal(err)
	}
	var restored report
	if err := json.Unmarshal(data, &restored); err != nil || restored.ResultLatencies == nil || restored.ResultLatencies.ResultsSeen != 4 || restored.ResultLatencies.Samples[2].Seconds != nil {
		t.Fatalf("report=%s err=%v", data, err)
	}
	families, err := registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	var histograms, counters int
	for _, family := range families {
		switch family.GetName() {
		case "tide_loadgen_v2_result_response_seconds":
			for _, metric := range family.Metric {
				histograms++
				if metric.Histogram.GetSampleCount() != 1 || metric.Histogram.GetSampleSum() != value {
					t.Fatal(metric)
				}
				for _, label := range metric.Label {
					if label.GetName() == "outcome" && label.GetValue() != "failed" {
						t.Fatal("failed sample relabeled", metric)
					}
				}
			}
		case "tide_loadgen_v2_result_latency_samples_total":
			for _, metric := range family.Metric {
				counters++
				if metric.Counter.GetValue() != 1 {
					t.Fatal(metric)
				}
			}
		case "tide_loadgen_v2_timing_dropped_total":
			for _, metric := range family.Metric {
				for _, label := range metric.Label {
					if label.GetValue() == "chunks" && metric.Counter.GetValue() != 2 || label.GetValue() == "results" && metric.Counter.GetValue() != 1 {
						t.Fatal(metric)
					}
				}
			}
		}
	}
	if histograms != 2 || counters != 3 {
		t.Fatalf("histograms=%d counters=%d", histograms, counters)
	}
	data, err = json.Marshal(m.record(report{Outcome: "completed"}, wsclient.V2RunResult{}))
	if err != nil || strings.Contains(string(data), "result_latencies") {
		t.Fatal("disabled measurement changed old report", string(data), err)
	}
}

func TestReportPreservesIncompleteOutcomes(t *testing.T) {
	for _, tt := range []struct {
		name, kind string
		result     wsclient.V2RunResult
		err        error
		openFailed bool
	}{
		{name: "unverified", kind: "completion_unverified"},
		{name: "wrong offset", kind: "final_offset_mismatch", result: wsclient.V2RunResult{Completed: true, FinalOffset: 4, CompletionAckWritten: true}},
		{name: "missing completion ACK", kind: "completion_ack_missing", result: wsclient.V2RunResult{Completed: true, FinalOffset: 8}},
		{name: "cannot open source", kind: "source_open", err: errors.New("file unavailable"), openFailed: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var r report
			r.classify(8, tt.result, tt.err, tt.openFailed)
			if r.Outcome != "failed" || r.FailureKind != tt.kind || r.EntryErrorCode != "" {
				t.Fatalf("unexpected classification: %+v", r)
			}
		})
	}
}
