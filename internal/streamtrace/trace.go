// Package streamtrace supplies opt-in, context-scoped diagnostic events.
// Observers must be concurrency-safe, bounded, fast, and perform no blocking I/O.
package streamtrace

import (
	"context"
	"time"
)

// Event associates an operation with a raw audio range or a result ordinal.
// Offset/Bytes describe submitted input, never model processing confirmation.
type Event struct {
	Kind       string
	At         time.Time
	StartedAt  time.Time
	PlannedAt  time.Time
	Offset     uint64
	Bytes      int
	Seq        uint64
	Ready      bool
	Text       string
	Tokens     []string
	TokenTimes []float32
	Failed     bool
}

// Observer receives an immutable event. It must copy slice fields it retains.
type Observer func(Event)
type key struct{}

// WithObserver enables tracing for descendants of ctx.
func WithObserver(ctx context.Context, observer Observer) context.Context {
	return context.WithValue(ctx, key{}, observer)
}

// Now avoids reading the clock when this context has no observer.
func Now(ctx context.Context) time.Time {
	if observer, _ := ctx.Value(key{}).(Observer); observer != nil {
		return time.Now()
	}
	return time.Time{}
}

// Emit synchronously publishes one event. A missing At is captured here.
func Emit(ctx context.Context, event Event) {
	if observer, _ := ctx.Value(key{}).(Observer); observer != nil {
		if event.At.IsZero() {
			event.At = time.Now()
		}
		observer(event)
	}
}
