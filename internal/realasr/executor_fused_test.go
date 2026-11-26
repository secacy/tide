package realasr

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"testing"
	"testing/synctest"

	asrv1 "github.com/secacy/tide-artisan/proto/tide/asr/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func fusedTestConfig(n int) ExecutorConfig {
	cfg := executorTestConfig(n)
	cfg.FuseAcceptReady = true
	return cfg
}

func TestExecutorFusedCommandSequenceAndSnapshot(t *testing.T) {
	for _, fused := range []bool{false, true} {
		t.Run(fmt.Sprint(fused), func(t *testing.T) {
			cfg := executorTestConfig(1)
			cfg.FuseAcceptReady = fused
			var kinds []string
			cfg.Observe = func(o ExecutorObservation) { kinds = append(kinds, o.Kind) }
			var backend *commandTestStream
			e, _ := newCommandExecutor(t, cfg, func(s *commandTestStream) { backend = s })
			h := openCommandEngine(t, e, t.Context())
			if err := h.Accept([]float32{2}); err != nil {
				t.Fatal(err)
			}
			want := 0
			if fused {
				want = 1
			}
			if backend.readyCalls != want || backend.decodes != 0 {
				t.Fatal("unexpected eager work", backend.readyCalls, backend.decodes)
			}
			commandReady(t, h)
			if backend.readyCalls != 1 {
				t.Fatal("first Ready queried twice")
			}
			if err := h.Decode(); err != nil {
				t.Fatal(err)
			}
			if ready, err := h.Ready(); err != nil || ready {
				t.Fatal(ready, err)
			}
			if got, err := h.Result(); err != nil || got != "2:1" || backend.resultCalls != 1 {
				t.Fatal("Ready disturbed cached text", got, err, backend.resultCalls)
			}
			expected := []string{"accept", "ready", "decode_snapshot", "ready"}
			if fused {
				expected = []string{"accept_ready", "decode_snapshot", "ready"}
			}
			if !reflect.DeepEqual(kinds, expected) {
				t.Fatal(kinds, expected)
			}
			h.Close()
		})
	}
}

func TestExecutorFusedFalseIsCachedOnlyOnce(t *testing.T) {
	var backend *commandTestStream
	e, _ := newCommandExecutor(t, fusedTestConfig(1), func(s *commandTestStream) { backend = s; s.onReady = func() (bool, error) { return false, nil } })
	h := openCommandEngine(t, e, t.Context())
	if err := h.Accept([]float32{1}); err != nil {
		t.Fatal(err)
	}
	if ready, err := h.Ready(); ready || err != nil || backend.readyCalls != 1 {
		t.Fatal("false was not a cache hit", ready, err, backend.readyCalls)
	}
	if ready, err := h.Ready(); ready || err != nil || backend.readyCalls != 2 {
		t.Fatal("cache reused twice", ready, err, backend.readyCalls)
	}
	if err := h.Decode(); !errors.Is(err, ErrExecutorState) || backend.decodes != 0 {
		t.Fatal(err, backend.decodes)
	}
	h.Close()
}

func TestExecutorFusedPermissionAndInvalidation(t *testing.T) {
	for _, operation := range []string{"missing_ready", "invalid_accept", "second_accept", "finish", "second_decode", "segment"} {
		t.Run(operation, func(t *testing.T) {
			e, _ := newCommandExecutor(t, fusedTestConfig(1), nil)
			h := openCommandEngine(t, e, t.Context())
			if err := h.Accept([]float32{1}); err != nil {
				t.Fatal(err)
			}
			if operation != "missing_ready" {
				commandReady(t, h)
			}
			switch operation {
			case "second_accept":
				if err := h.Accept([]float32{2}); err != nil {
					t.Fatal(err)
				}
			case "invalid_accept":
				if err := h.Accept(nil); !errors.Is(err, ErrExecutorInput) {
					t.Fatal(err)
				}
			case "finish":
				if err := h.Finish(); err != nil {
					t.Fatal(err)
				}
			case "second_decode":
				if err := h.Decode(); err != nil {
					t.Fatal(err)
				}
			case "segment":
				h.ReleaseSegment()
				if err := h.StartSegment(); err != nil {
					t.Fatal(err)
				}
			}
			if err := h.Decode(); !errors.Is(err, ErrExecutorState) {
				t.Fatal("implicit or stale permission", err)
			}
			if operation == "segment" {
				if ready, err := h.Ready(); err != nil || ready {
					t.Fatal("old segment readiness escaped", ready, err)
				}
			} else if operation != "second_decode" {
				commandReady(t, h)
			}
			h.Close()
		})
	}
}

func TestExecutorFusedNewInputReplacesUnconsumedReady(t *testing.T) {
	var backend *commandTestStream
	e, _ := newCommandExecutor(t, fusedTestConfig(1), func(s *commandTestStream) {
		backend = s
		s.onReady = func() (bool, error) { return s.pending > 1, nil }
	})
	h := openCommandEngine(t, e, t.Context())
	if err := h.Accept([]float32{1}); err != nil {
		t.Fatal(err)
	} // Prefetch false, deliberately not consumed.
	if err := h.Accept([]float32{2}); err != nil {
		t.Fatal(err)
	} // Replace with true.
	commandReady(t, h)
	if backend.readyCalls != 2 {
		t.Fatal("stale prefetch or redundant query", backend.readyCalls)
	}
	if err := h.Decode(); err != nil {
		t.Fatal(err)
	}
	h.Close()
}

func TestExecutorFusedReadyFailureAbortsWorkerWithoutFinal(t *testing.T) {
	for _, fused := range []bool{false, true} {
		t.Run(fmt.Sprint(fused), func(t *testing.T) {
			cfg := executorTestConfig(1)
			cfg.FuseAcceptReady = fused
			marker := errors.New("private backend detail")
			e, _ := newCommandExecutor(t, cfg, func(s *commandTestStream) { s.onReady = func() (bool, error) { return false, marker } })
			w, err := New(Config{}, func(ctx context.Context) (Engine, error) { return e.Open(ctx) })
			if err != nil {
				t.Fatal(err)
			}
			s := &workerTestStream{ctx: t.Context(), requests: workerTestRequests([]byte{1, 0})}
			err = w.StreamingRecognize(s)
			want := "model ready check failed"
			if fused {
				want = "model accept failed"
			}
			if status.Code(err) != codes.Unavailable || status.Convert(err).Message() != want || len(s.responses) != 0 {
				t.Fatal(err, s.responses)
			}
			if strings.Contains(err.Error(), marker.Error()) || e.Snapshot() != (ExecutorSnapshot{}) {
				t.Fatal("error leak or incomplete cleanup", err, e.Snapshot())
			}
		})
	}
}

func TestExecutorFusedResultDoesNotConsumeReady(t *testing.T) {
	var backend *commandTestStream
	e, _ := newCommandExecutor(t, fusedTestConfig(1), func(s *commandTestStream) { backend = s })
	h := openCommandEngine(t, e, t.Context())
	if err := h.Accept([]float32{3}); err != nil {
		t.Fatal(err)
	}
	if _, err := h.Result(); err != nil {
		t.Fatal(err)
	}
	commandReady(t, h)
	if backend.readyCalls != 1 {
		t.Fatal("Result consumed prefetch")
	}
	if err := h.Decode(); err != nil {
		t.Fatal(err)
	}
	if got, err := h.Result(); err != nil || got != "3:1" || backend.resultCalls != 2 {
		t.Fatal(got, err, backend.resultCalls)
	}
	h.Close()
}

func TestExecutorFusedCachedReadyBypassesBusyOwnerOnlyOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var first, second *commandTestStream
		e, m := newCommandExecutor(t, fusedTestConfig(2), func(s *commandTestStream) {
			if s.id == 1 {
				first = s
			} else {
				second = s
			}
		})
		a, b := openCommandEngine(t, e, t.Context()), openCommandEngine(t, e, t.Context())
		if err := a.Accept([]float32{1}); err != nil {
			t.Fatal(err)
		}
		if err := b.Accept([]float32{2}); err != nil {
			t.Fatal(err)
		}
		commandReady(t, b)
		gate := m.barrier()
		second.onDecode = func() error { gate.block(); return nil }
		decoding := asyncCommand(b.Decode)
		<-gate.entered
		ready := asyncCommand(func() error {
			value, err := a.Ready()
			if err != nil {
				return err
			}
			if !value {
				return ErrExecutorState
			}
			return nil
		})
		synctest.Wait()
		select {
		case err := <-ready:
			if err != nil {
				t.Fatal(err)
			}
		default:
			t.Fatal("cached Ready waited for unrelated Decode")
		}
		if first.readyCalls != 1 {
			t.Fatal("cache called native Ready")
		}
		repeated := asyncCommand(func() error { _, err := a.Ready(); return err })
		synctest.Wait()
		requireCommandBlocked(t, repeated)
		gate.unblock()
		requireCommand(t, decoding, nil)
		requireCommand(t, repeated, nil)
		if first.readyCalls != 2 {
			t.Fatal("second Ready did not query again")
		}
		a.Close()
		b.Close()
	})
}

func TestExecutorFusedCancelBetweenNativeCalls(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var backend *commandTestStream
	e, _ := newCommandExecutor(t, fusedTestConfig(1), func(s *commandTestStream) { backend = s; s.onAccept = func([]float32) error { cancel(); return nil } })
	h := openCommandEngine(t, e, ctx)
	if err := h.Accept([]float32{1}); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if backend.readyCalls != 0 {
		t.Fatal("Ready started after cancellation")
	}
	if _, err := h.Ready(); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	h.Close()
}

func TestExecutorFusedBudgetCopyAndCloseWaitForReady(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := fusedTestConfig(2)
		cfg.MaxChunkSamples = 2
		cfg.MaxRetainedSampleBytes = 8
		var first *commandTestStream
		e, m := newCommandExecutor(t, cfg, func(s *commandTestStream) {
			if s.id == 1 {
				first = s
			}
		})
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		a, b := openCommandEngine(t, e, ctx), openCommandEngine(t, e, t.Context())
		gate := m.barrier()
		first.onReady = func() (bool, error) { gate.block(); return true, nil }
		samples := []float32{1, 2}
		done := asyncCommand(func() error { return a.Accept(samples) })
		<-gate.entered
		clear(samples)
		e.mu.Lock()
		copied := append([]float32(nil), a.slot.command.samples...)
		e.mu.Unlock()
		if !reflect.DeepEqual(copied, []float32{1, 2}) || e.Snapshot().RetainedSampleBytes != 8 {
			t.Fatal("lost copy/budget", copied, e.Snapshot())
		}
		if err := b.Accept([]float32{1, 2, 3}); !errors.Is(err, ErrExecutorInput) {
			t.Fatal(err)
		}
		if err := b.Accept(nil); !errors.Is(err, ErrExecutorInput) {
			t.Fatal(err)
		}
		if err := b.Accept([]float32{1}); !errors.Is(err, ErrExecutorBudget) {
			t.Fatal("in-flight samples not charged", err)
		}
		cancel()
		synctest.Wait()
		var closes sync.WaitGroup
		for range 4 {
			closes.Go(a.Close)
		}
		synctest.Wait()
		requireCommandBlocked(t, done)
		if first.closed.Load() != 0 || e.Snapshot().RetainedSampleBytes != 8 {
			t.Fatal("released before Ready returned")
		}
		gate.unblock()
		requireCommand(t, done, context.Canceled)
		closes.Wait()
		if e.Snapshot().RetainedSampleBytes != 0 {
			t.Fatal(e.Snapshot())
		}
		a.mu.Lock()
		stale := a.prefetchedReadyValid || a.decodeAllowed
		a.mu.Unlock()
		if stale {
			t.Fatal("closed proxy retained readiness")
		}
		if err := b.Accept([]float32{4}); err != nil {
			t.Fatal("capacity not reusable", err)
		}
		b.Close()
	})
}

func TestExecutorFusedFailureScope(t *testing.T) {
	for _, operation := range []string{"accept", "ready", "ready_fault_and_cancel", "related_cancel"} {
		t.Run(operation, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			marker := errors.New("backend operation failed")
			var first *commandTestStream
			e, _ := newCommandExecutor(t, fusedTestConfig(2), func(s *commandTestStream) {
				if s.id != 1 {
					return
				}
				first = s
				switch operation {
				case "accept":
					s.onAccept = func([]float32) error { return marker }
				case "ready":
					s.onReady = func() (bool, error) { return false, marker }
				case "ready_fault_and_cancel":
					s.onReady = func() (bool, error) { cancel(); return false, ErrExecutorFault }
				case "related_cancel":
					s.onReady = func() (bool, error) { cancel(); return false, ctx.Err() }
				}
			})
			a, b := openCommandEngine(t, e, ctx), openCommandEngine(t, e, t.Context())
			if err := b.Accept([]float32{2}); err != nil {
				t.Fatal(err)
			} // B has a cached positive Ready.
			err := a.Accept([]float32{1})
			want := marker
			if operation == "ready_fault_and_cancel" {
				want = ErrExecutorFault
			}
			if operation == "related_cancel" {
				want = context.Canceled
			}
			if !errors.Is(err, want) {
				t.Fatal("error deferred or hidden", err)
			}
			if operation == "accept" && first.readyCalls != 0 {
				t.Fatal("Ready after failed Accept")
			}
			if operation == "related_cancel" {
				select {
				case <-e.Failed():
					t.Fatal("local cancel poisoned model")
				default:
				}
				commandReady(t, b)
			} else {
				select {
				case <-e.Failed():
				default:
					t.Fatal("fault notification missing")
				}
				if _, err := b.Ready(); !errors.Is(err, ErrExecutorFault) {
					t.Fatal("cache hid shared failure", err)
				}
			}
			a.mu.Lock()
			stale := a.prefetchedReadyValid || a.decodeAllowed
			a.mu.Unlock()
			if stale {
				t.Fatal("failure cached success")
			}
			a.Close()
			b.Close()
		})
	}
}

func TestExecutorFusedCachedReadyCannotHideCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	e, _ := newCommandExecutor(t, fusedTestConfig(1), nil)
	h := openCommandEngine(t, e, ctx)
	if err := h.Accept([]float32{1}); err != nil {
		t.Fatal(err)
	}
	cancel()
	if _, err := h.Ready(); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if err := h.Decode(); !errors.Is(err, context.Canceled) {
		t.Fatal("permission error hid cancellation", err)
	}
	h.Close()
}

func TestExecutorFusedLateSuccessfulReplyCannotReviveClosedCache(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := fusedTestConfig(1)
		var gate *executorTestBarrier
		cfg.Observe = func(o ExecutorObservation) {
			if o.Kind == "accept_ready" {
				gate.block()
			}
		}
		e, m := newCommandExecutor(t, cfg, nil)
		gate = m.barrier()
		h := openCommandEngine(t, e, t.Context())
		done := asyncCommand(func() error { return h.Accept([]float32{1}) })
		<-gate.entered
		closed := make(chan struct{})
		go func() { h.Close(); close(closed) }()
		synctest.Wait()
		gate.unblock()
		requireCommand(t, done, nil)
		<-closed
		h.mu.Lock()
		stale := h.prefetchedReadyValid || h.decodeAllowed
		h.mu.Unlock()
		if stale {
			t.Fatal("late success revived cache")
		}
		if _, err := h.Ready(); !errors.Is(err, errExecutorSessionClosed) {
			t.Fatal(err)
		}
	})
}

func TestExecutorFusedQueuedPeersRunBeforeHotDecode(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var first *commandTestStream
		e, m := newCommandExecutor(t, fusedTestConfig(3), func(s *commandTestStream) {
			if s.id == 1 {
				first = s
			}
		})
		a, b, c := openCommandEngine(t, e, t.Context()), openCommandEngine(t, e, t.Context()), openCommandEngine(t, e, t.Context())
		gate := m.barrier()
		first.onReady = func() (bool, error) { gate.block(); return true, nil }
		hot := asyncCommand(func() error {
			if err := a.Accept([]float32{1}); err != nil {
				return err
			}
			if ready, err := a.Ready(); err != nil || !ready {
				return fmt.Errorf("ready %v %v", ready, err)
			}
			return a.Decode()
		})
		<-gate.entered
		db := asyncCommand(func() error { return b.Accept([]float32{2}) })
		dc := asyncCommand(func() error { return c.Accept([]float32{3}) })
		synctest.Wait()
		if e.Snapshot().QueuedCommands != 2 {
			t.Fatal(e.Snapshot())
		}
		gate.unblock()
		requireCommand(t, db, nil)
		requireCommand(t, dc, nil)
		requireCommand(t, hot, nil)
		m.mu.Lock()
		events := append([]string(nil), m.events...)
		m.mu.Unlock()
		index := func(want string) int {
			for i, s := range events {
				if s == want {
					return i
				}
			}
			return -1
		}
		for _, peer := range []int{2, 3} {
			if index(fmt.Sprintf("ready:%d:return", peer)) < 0 || index(fmt.Sprintf("ready:%d:return", peer)) >= index("decode:1:enter") {
				t.Fatal("hot stream bypassed queued peer", events)
			}
		}
		a.Close()
		b.Close()
		c.Close()
	})
}

func TestExecutorFusedWorkerSegmentedOutputMatchesBaseline(t *testing.T) {
	var baseline []*asrv1.StreamingRecognizeResponse
	for _, fused := range []bool{false, true} {
		cfg := executorTestConfig(1)
		cfg.FuseAcceptReady = fused
		e, _ := newCommandExecutor(t, cfg, nil)
		w, err := NewSegmented(Config{MaxAudioBytes: 10, MaxChunkBytes: 4, EmitInputAnchors: true}, 4, e.Open)
		if err != nil {
			t.Fatal(err)
		}
		s := &workerTestStream{ctx: t.Context(), requests: []*asrv1.StreamingRecognizeRequest{{Data: []byte{1, 0, 2, 0}}, {Data: []byte{3, 0}}}}
		if err := w.StreamingRecognize(s); err != nil {
			t.Fatal(err)
		}
		if !fused {
			baseline = s.responses
		} else if !reflect.DeepEqual(s.responses, baseline) {
			t.Fatal("changed snapshots or segment/input-end anchors")
		}
		if e.Snapshot() != (ExecutorSnapshot{}) {
			t.Fatal("Worker retained resources", e.Snapshot())
		}
		if strings.Join([]string{s.responses[0].SegmentId, s.responses[len(s.responses)-1].SegmentId}, ",") != "1,2" {
			t.Fatal(s.responses)
		}
	}
}
