package gateway

import (
	"context"
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"github.com/secacy/tide-artisan/internal/workerpool"
)

// One shared source failure must reserve two DISTINCT remaining slots while
// the target peers retain their original RPCs and result revision sequence.
func TestFailoverTwoColocatedSessionsUseSpareSlotsWithoutMovingPeers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a, b, c := &memoryReplayServer{}, &memoryReplayServer{}, &memoryReplayServer{}
		a.ghost.Store(true)
		var entries []workerpool.WorkerCapacity
		for i, s := range []*memoryReplayServer{a, b, c} {
			entries = append(entries, workerpool.WorkerCapacity{Worker: workerpool.Worker{ID: fmt.Sprint(i), Client: s}, Limit: 2})
		}
		pool, err := workerpool.NewFailoverPool(entries)
		if err != nil {
			t.Fatal(err)
		}
		cfg, err := normalizeFailover(FailoverConfig{Profile: "test", SegmentBytes: 16, MaxAudioBytes: 128, MaxReplayBytes: 64, GlobalReplayBytes: 256, FenceInterval: 5 * time.Millisecond, FenceTimeout: 50 * time.Millisecond, ReadyTimeout: 50 * time.Millisecond, MigrationTimeout: time.Second, MaxConcurrentMigrations: 2})
		if err != nil {
			t.Fatal(err)
		}
		r := &failoverRuntime{cfg: cfg, pool: pool, budget: &replayBudget{cfg: cfg, changed: make(chan struct{})}}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		var streams []*failoverStream
		t.Cleanup(func() {
			cancel()
			for _, s := range streams {
				<-s.done
			}
			if x := r.snapshot(); x.ReplayBytes != 0 || x.ActiveMigrations != 0 {
				t.Errorf("leaked shared accounting: %+v", x)
			}
		})
		for range 4 {
			s, e := newFailoverStream(ctx, r, time.Second)
			if e != nil {
				t.Fatal(e)
			}
			streams = append(streams, s)
			admitReplay(t, s, 0, []byte{0, 0})
			if got := readReplay(t, s); got.Text != "2" {
				t.Fatal(got)
			}
		}
		if a.opens.Load() != 2 || b.opens.Load() != 1 || c.opens.Load() != 1 {
			t.Fatal("incorrect colocated source topology")
		}
		a.paused.Store(true)
		for _, i := range []int{0, 3} {
			admitReplay(t, streams[i], 2, []byte{0, 0})
		}
		for _, i := range []int{1, 2} {
			admitReplay(t, streams[i], 2, []byte{0, 0})
			if got := readReplay(t, streams[i]); got.Text != "4" || got.Revision != 2 {
				t.Fatal("healthy peer changed", got)
			}
		}
		for _, i := range []int{0, 3} {
			if got := readReplay(t, streams[i]); got.Text != "4" || got.Revision != 2 {
				t.Fatal("replay lost or repeated revision", got)
			}
		}
		time.Sleep(20 * time.Millisecond)
		synctest.Wait()
		if x := r.snapshot(); x.Started != 2 || x.Attempts != 2 || x.CaughtUp != 2 {
			t.Fatalf("two migrations not completed: %+v", x)
		}
		if a.opens.Load() != 2 || b.opens.Load() != 2 || c.opens.Load() != 2 {
			t.Fatal("target peers moved or spare slots not used")
		}
		for _, s := range streams {
			tail := finishReplay(t, s)
			if len(tail) != 2 || !tail[1].IsFinal {
				t.Fatal("incorrect terminal results", tail)
			}
		}
		synctest.Wait()
		var leases []*workerpool.WorkerLease
		for {
			l, e := pool.TryAcquire()
			if e != nil {
				break
			}
			if l.Worker().ID == "0" {
				t.Fatal("quarantined source reused")
			}
			leases = append(leases, l)
		}
		if len(leases) != 4 {
			t.Fatalf("remaining slots=%d, want 4", len(leases))
		}
		for _, l := range leases {
			l.Release()
		}
	})
}

// A final offered to the coordinator is not yet a committed checkpoint.
// Failure detection must wait for its explicit storage acknowledgement.
func TestFailoverUncommittedFinalCannotAdvanceCheckpoint(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a, b := &memoryReplayServer{}, &memoryReplayServer{}
		s, r, _ := newReplayFixture(t, a, b)
		admitReplay(t, s, 0, make([]byte, 16))
		readReplay(t, s)
		offered, err := s.Recv()
		if err != nil || !offered.IsFinal {
			t.Fatal("expected offered final", offered, err)
		}
		a.paused.Store(true)
		time.Sleep(100 * time.Millisecond)
		synctest.Wait()
		if b.opens.Load() != 0 || r.snapshot().Started != 0 {
			t.Fatal("replaced attempt before pending final commit")
		}
		if err = s.commit(offered.SegmentId, offered.Revision); err != nil {
			t.Fatal(err)
		}
		// No next-segment input: even the now-committed final must remain available
		// to rebuild the unknown RPC terminal, and must never be offered twice.
		tail := finishReplay(t, s)
		if len(tail) != 0 {
			t.Fatal("committed final was duplicated", tail)
		}
		b.mu.Lock()
		defer b.mu.Unlock()
		if len(b.bases) != 1 || b.bases[0] != 0 {
			t.Fatal("tail checkpoint lost", b.bases)
		}
	})
}
