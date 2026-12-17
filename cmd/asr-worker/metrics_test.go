package main

import (
	"testing"

	"github.com/secacy/tide-artisan/internal/mockasr"
	"github.com/secacy/tide-artisan/internal/telemetry"
)

func TestRegisterWorkerMetrics(t *testing.T) {
	w, err := mockasr.New(mockasr.Config{ProcessingConcurrency: 2})
	if err != nil {
		t.Fatal(err)
	}
	reg := telemetry.NewRegistry()
	registerWorkerMetrics(reg, w)
	families, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	seen := make(map[string]bool, len(families))
	for _, f := range families {
		seen[f.GetName()] = true
	}
	for _, name := range []string{
		"tide_mock_worker_active_streams",
		"tide_mock_worker_streams_total",
		"tide_mock_worker_chunks_processed_total",
		"tide_mock_worker_fences_processed_total",
		"tide_mock_worker_processing_in_use",
		"tide_mock_worker_processing_waiting",
	} {
		if !seen[name] {
			t.Fatalf("missing metric %q in gathered families", name)
		}
	}
}
