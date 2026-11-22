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
