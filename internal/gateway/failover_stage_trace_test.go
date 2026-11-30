package gateway

import (
	"context"
	"github.com/secacy/tide-artisan/internal/streamtrace"
	"github.com/secacy/tide-artisan/internal/workerpool"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

func TestFailoverStageTraceCarriesOneStreamAcrossAttempts(t *testing.T) {
	for _, paused := range []bool{false, true} {
		t.Run(map[bool]string{false: "rpc", true: "fence"}[paused], func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				a, b := &memoryReplayServer{}, &memoryReplayServer{}
				pool, err := workerpool.NewFailoverPool([]workerpool.WorkerCapacity{{Worker: workerpool.Worker{ID: "A", Client: a}, Limit: 1}, {Worker: workerpool.Worker{ID: "B", Client: b}, Limit: 1}})
				if err != nil {
					t.Fatal(err)
				}
				cfg, err := normalizeFailover(FailoverConfig{Profile: "test", SegmentBytes: 16, MaxAudioBytes: 128, FenceInterval: time.Millisecond, FenceTimeout: 5 * time.Millisecond})
				if err != nil {
					t.Fatal(err)
				}
				runtime := &failoverRuntime{cfg: cfg, pool: pool, budget: &replayBudget{cfg: cfg, changed: make(chan struct{})}}
				var mu sync.Mutex
				var events []streamtrace.Event
				ctx, cancel := context.WithCancel(streamtrace.WithObserver(context.Background(), func(e streamtrace.Event) { mu.Lock(); defer mu.Unlock(); events = append(events, e) }))
				s, err := newFailoverStream(ctx, runtime, time.Second)
				if err != nil {
					cancel()
					t.Fatal(err)
				}
				defer func() { cancel(); <-s.done }()
				admitReplay(t, s, 0, []byte{0, 0})
				readReplay(t, s)
				if paused {
					a.paused.Store(true)
				} else {
					a.failNext.Store(true)
				}
				admitReplay(t, s, 2, []byte{0, 0})
				readReplay(t, s)
				time.Sleep(2 * time.Millisecond)
				synctest.Wait()
				mu.Lock()
				snapshot := append([]streamtrace.Event(nil), events...)
				mu.Unlock()
				expected := []string{"replay.selected", "replay.ready", "replay.detected", "replay.selected", "replay.ready", "replay.caught_up"}
				if len(snapshot) != len(expected) {
					t.Fatal(snapshot)
				}
				for i, e := range snapshot {
					if e.Kind != expected[i] || e.StreamID == 0 || e.StreamID != snapshot[0].StreamID || e.Attempt != uint64(1+i/3) || (i > 0 && e.At.Before(snapshot[i-1].At)) {
						t.Fatal("stage identity/order", snapshot)
					}
				}
				wantReason := "rpc_failure"
				if paused {
					wantReason = "execution_fence_timeout"
				}
				if snapshot[2].Reason != wantReason {
					t.Fatal("wrong cause", snapshot[2])
				}
				if snapshot[2].WorkerID != "A" || snapshot[3].WorkerID != "B" || !snapshot[2].Failed {
					t.Fatal(snapshot)
				}
			})
		})
	}
}
