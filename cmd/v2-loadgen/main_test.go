package main

import (
	"bytes"
	"testing"
	"time"
)

func TestParseFlagsDefaultsAndOverrides(t *testing.T) {
	var stderr bytes.Buffer
	cfg, err := parseFlags(nil, &stderr)
	if err != nil {
		t.Fatalf("parse default flags: %v", err)
	}
	if cfg.URL != "ws://127.0.0.1:8080/v2/asr" || cfg.Sessions != 1 || cfg.AudioSeconds != 6 || cfg.Seed != 42 {
		t.Fatalf("unexpected defaults: %+v", cfg)
	}

	cfg, err = parseFlags([]string{
		"-url=ws://127.0.0.1:9999/v2/asr",
		"-steady-concurrency=8",
		"-ramp-duration=5s",
		"-steady-duration=30s",
		"-cancel-rate=0.25",
		"-result-latencies",
		"-quiet",
	}, &stderr)
	if err != nil {
		t.Fatalf("parse override flags: %v", err)
	}
	if cfg.SteadyConcurrency != 8 || cfg.RampDuration != 5*time.Second || cfg.SteadyDuration != 30*time.Second ||
		cfg.CancelRate != 0.25 || !cfg.ResultLatencies || !cfg.Quiet {
		t.Fatalf("unexpected overrides: %+v", cfg)
	}
}

func TestParseFlagsRejectsInvalidInput(t *testing.T) {
	for name, args := range map[string][]string{
		"positional_arg":  {"extra"},
		"zero_sessions":   {"-sessions=0"},
		"bad_cancel_rate": {"-cancel-rate=1.2"},
		"empty_metrics":   {"-metrics-listen="},
	} {
		t.Run(name, func(t *testing.T) {
			var stderr bytes.Buffer
			if _, err := parseFlags(args, &stderr); err == nil {
				t.Fatalf("expected error for %v", args)
			}
		})
	}
}
