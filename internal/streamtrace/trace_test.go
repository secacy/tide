package streamtrace

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestContextIsolationAndTimestamp(t *testing.T) {
	if !Now(context.Background()).IsZero() {
		t.Fatal("disabled trace read a clock")
	}
	var calls atomic.Int32
	ctx := WithObserver(context.Background(), func(event Event) {
		if event.At.IsZero() || event.Kind != "probe" {
			t.Error(event)
		}
		calls.Add(1)
	})
	if Now(ctx).IsZero() {
		t.Fatal("missing diagnostic clock")
	}
	Emit(context.Background(), Event{Kind: "unexpected"})
	const count = 32
	var wg sync.WaitGroup
	for i := 0; i < count; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); Emit(ctx, Event{Kind: "probe"}) }()
	}
	wg.Wait()
	if calls.Load() != count {
		t.Fatal(calls.Load())
	}
	at := time.Now()
	Emit(WithObserver(ctx, func(event Event) {
		if event.At != at {
			t.Fatal("receive time changed")
		}
	}), Event{At: at})
}
