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

func TestOptInIdentityInheritanceAndIsolation(t *testing.T) {
	plain := context.Background()
	if WithIdentity(plain, 1, 1) != plain || Enabled(plain) {
		t.Fatal("disabled identity allocated trace state")
	}
	var seen []Event
	root := WithObserver(plain, func(e Event) { seen = append(seen, e) })
	first := WithIdentity(root, 10, 1)
	second := WithIdentity(first, 0, 2)
	other := WithIdentity(root, 11, 1)
	Emit(first, Event{Kind: "selected"})
	Emit(second, Event{Kind: "rpc", RPC: 3, WorkerID: "B"})
	Emit(other, Event{Kind: "ready"})
	if seen[0].StreamID != 10 || seen[0].Attempt != 1 || seen[1].StreamID != 10 || seen[1].Attempt != 2 || seen[1].RPC != 3 || seen[2].StreamID != 11 {
		t.Fatal(seen)
	}
}
