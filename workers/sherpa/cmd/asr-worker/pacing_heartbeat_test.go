package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"
)

const pacingBeatLimit = 32768

// Each process owns its epoch. Compare elapsed intervals within a process;
// wall time only gives a coarse same-host correlation, not a scheduling cause.
type pacingBeat struct {
	ElapsedNS int64 `json:"elapsed_ns"`
	WallNS    int64 `json:"wall_ns"`
}

func appendPacingBeat(points []pacingBeat, epoch, at time.Time) ([]pacingBeat, error) {
	if len(points) >= pacingBeatLimit {
		return points, fmt.Errorf("heartbeat budget exhausted")
	}
	return append(points, pacingBeat{at.Sub(epoch).Nanoseconds(), at.UnixNano()}), nil
}

func recordPacingBeats(ctx context.Context, path string, epoch time.Time) error {
	points := make([]pacingBeat, 0, pacingBeatLimit)
	ready, err := json.Marshal(map[string]any{"pid": os.Getpid(), "epoch_wall_ns": epoch.UnixNano()})
	if err != nil {
		return err
	}
	if err = os.WriteFile(path+".ready.json", ready, 0600); err != nil {
		return err
	}
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			data, err := json.Marshal(map[string]any{"pid": os.Getpid(), "epoch_wall_ns": epoch.UnixNano(), "period_ns": 10000000, "limit": pacingBeatLimit, "points": points})
			if err != nil {
				return err
			}
			return os.WriteFile(path, data, 0600)
		case <-ticker.C:
			// Record execution time, not the tick's scheduled channel timestamp.
			points, err = appendPacingBeat(points, epoch, time.Now())
			if err != nil {
				return err
			}
		}
	}
}

func TestPacingHeartbeatProcess(t *testing.T) {
	path := os.Getenv("TIDE_PACING_PEER_BEATS")
	if path == "" {
		t.Skip("explicit independent heartbeat process")
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() { _, _ = io.Copy(io.Discard, os.Stdin); cancel() }()
	if err := recordPacingBeats(ctx, path, time.Now()); err != nil {
		t.Fatal(err)
	}
}

// Stop closes the peer's stdin and joins both recorders before returning.
// Neither process accumulates unbounded data or forces a GC.
func startPacingHeartbeats(t *testing.T, ctx context.Context, out string, epoch time.Time) func() {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(ctx, exe, "-test.run=^TestPacingHeartbeatProcess$", "-test.v", "-test.timeout=6m")
	cmd.Env = append(os.Environ(), "TIDE_PACING_PEER_BEATS="+filepath.Join(out, "peer-beats.json"))
	pipe, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	log, err := os.Create(filepath.Join(out, "peer-beats.log"))
	if err != nil {
		pipe.Close()
		t.Fatal(err)
	}
	cmd.Stdout, cmd.Stderr = log, log
	if err = cmd.Start(); err != nil {
		pipe.Close()
		log.Close()
		t.Fatal(err)
	}
	beatCtx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- recordPacingBeats(beatCtx, filepath.Join(out, "client-beats.json"), epoch) }()
	return func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
		if err := pipe.Close(); err != nil {
			t.Error(err)
		}
		if err := cmd.Wait(); err != nil {
			t.Error(err)
		}
		if err := log.Close(); err != nil {
			t.Error(err)
		}
	}
}

func TestPacingBeatBudgetAndStop(t *testing.T) {
	epoch := time.Now()
	p, err := appendPacingBeat(nil, epoch, epoch.Add(time.Millisecond))
	if err != nil || len(p) != 1 || p[0].ElapsedNS != 1000000 || p[0].WallNS != epoch.Add(time.Millisecond).UnixNano() {
		t.Fatal(p, err)
	}
	full := make([]pacingBeat, pacingBeatLimit)
	if p, err := appendPacingBeat(full, epoch, epoch); err == nil || len(p) != pacingBeatLimit {
		t.Fatal("unbounded beats")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	path := filepath.Join(t.TempDir(), "beats.json")
	if err := recordPacingBeats(ctx, path, epoch); err != nil {
		t.Fatal(err)
	}
	if _, err := os.ReadFile(path); err != nil {
		t.Fatal(err)
	}
}
