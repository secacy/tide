package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"runtime/debug"
	"testing"

	"github.com/secacy/tide-artisan/workers/sherpa/internal/native"
)

// TestRealResultLatencyDiagnostic is an explicitly enabled real-time measurement,
// not a benchmark run during ordinary go test. Cases and pacing are preregistered.
func TestRealResultLatencyDiagnostic(t *testing.T) {
	out := os.Getenv("TIDE_RESULT_LATENCY_OUTPUT")
	if out == "" {
		t.Skip("explicit real-model result latency diagnostic")
	}
	if err := os.Mkdir(out, 0700); err != nil {
		t.Fatal(err)
	}
	pcm, err := os.ReadFile(os.Getenv("TIDE_RESULT_LATENCY_PCM"))
	if err != nil || len(pcm) != 640000 {
		t.Fatal("expected fixed 20-second PCM", err)
	}
	sum := sha256.Sum256(pcm)
	if hex.EncodeToString(sum[:]) != "f51ebd66caf66c5b51d58386ab9611e9653d6b9f34b0c41c810265a150e045d9" {
		t.Fatal("unexpected input hash")
	}
	info, _ := debug.ReadBuildInfo()
	var cases []map[string]any
	for group := 1; group <= 3; group++ {
		cases = append(cases, map[string]any{"name": fmt.Sprintf("control-%02d", group), "traced": false, "segment_bytes": 0})
		for run := 1; run <= 4; run++ {
			cases = append(cases, map[string]any{"name": fmt.Sprintf("regular-%02d", (group-1)*4+run), "traced": true, "segment_bytes": 0})
		}
	}
	for run := 1; run <= 3; run++ {
		cases = append(cases, map[string]any{"name": fmt.Sprintf("segmented-%02d", run), "traced": true, "segment_bytes": 320000})
	}
	writeGatewayJSON(t, filepath.Join(out, "conditions.json"), map[string]any{
		"cases": cases, "pcm_sha256": hex.EncodeToString(sum[:]), "input_bytes": len(pcm), "sample_rate": 16000, "chunk_bytes": 3200,
		"model_lifecycle": "resident", "native_threads": 2, "leading_padding_samples": 4800, "trailing_padding_samples": 9600,
		"clock": "one process monotonic clock; actual WebSocket and TCP gRPC", "build_info": info.String(),
		"max_audio_write_lag_ns": 50000000, "max_audio_write_gap_ns": 250000000, "quantiles": "nearest-rank ceil(p*n)",
	})
	model, err := native.NewResidentModel(context.Background(), native.Config{ModelDir: os.Getenv("TIDE_SHERPA_MODEL_DIR"), Threads: 2})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := model.Close(); err != nil {
			t.Error(err)
		}
	}()
	for _, c := range cases {
		name := c["name"].(string)
		t.Run(name, func(t *testing.T) {
			runStreamDiagnosticCase(t, out, name, pcm, true, c["traced"].(bool), model, true, c["segment_bytes"].(int))
		})
		if t.Failed() {
			break
		}
	}
}
