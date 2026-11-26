package realasr

import (
	"context"
	"testing"
	"testing/synctest"
	"time"
)

func TestSessionCommandObserversAreScopedAndIndependent(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var global, one, two []ExecutorObservation
		cfg := executorTestConfig(3)
		cfg.Observe = func(o ExecutorObservation) { global = append(global, o) }
		e, _ := newCommandExecutor(t, cfg, nil)
		a := openCommandEngine(t, e, WithCommandObserver(t.Context(), func(o ExecutorObservation) { one = append(one, o) }))
		b := openCommandEngine(t, e, WithCommandObserver(t.Context(), func(o ExecutorObservation) { two = append(two, o) }))
		c := openCommandEngine(t, e, WithCommandObserver(WithCommandObserver(t.Context(), func(o ExecutorObservation) { t.Error("disabled observer called") }), nil))
		for _, h := range []Engine{a, b, c} {
			if err := h.Accept([]float32{1}); err != nil {
				t.Fatal(err)
			}
		}
		if len(global) != 3 || len(one) != 1 || len(two) != 1 || one[0] != global[0] || two[0] != global[1] || one[0].SessionID == two[0].SessionID {
			t.Fatal(global, one, two)
		}
		a.Close()
		b.Close()
		c.Close()
	})
}

func TestSessionObserverWithoutGlobalAndAfterRetirement(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var first *commandTestStream
		e, m := newCommandExecutor(t, executorTestConfig(2), func(s *commandTestStream) {
			if s.id == 1 {
				first = s
			}
		})
		a := openCommandEngine(t, e, t.Context())
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		var observations []ExecutorObservation
		b := openCommandEngine(t, e, WithCommandObserver(ctx, func(o ExecutorObservation) { observations = append(observations, o) }))
		if err := b.Accept([]float32{1}); err != nil {
			t.Fatal(err)
		}
		if len(observations) != 1 || observations[0].StartedAt.IsZero() || observations[0].FinishedAt.Before(observations[0].StartedAt) {
			t.Fatal(observations)
		}
		observations = nil
		gate := m.barrier()
		first.onAccept = func([]float32) error { gate.block(); return nil }
		da := asyncCommand(func() error { return a.Accept([]float32{1}) })
		<-gate.entered
		db := asyncCommand(func() error { return b.Accept([]float32{2}) })
		synctest.Wait()
		cancel()
		time.Sleep(time.Second)
		gate.unblock()
		requireCommand(t, da, nil)
		requireCommand(t, db, context.Canceled)
		if len(observations) != 1 || !observations[0].Skipped || !observations[0].Failed || observations[0].EnqueuedAt.IsZero() || !observations[0].StartedAt.IsZero() {
			t.Fatal(observations)
		}
		a.Close()
		b.Close()
	})
}
