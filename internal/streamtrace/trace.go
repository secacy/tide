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
	StreamID   uint64 // Process-local diagnostic identity, never a public session ID.
	Attempt    uint64 // Worker attempt within this diagnostic stream.
	RPC        uint64 // Physical RPC ordinal supplied by an opt-in transport observer.
	WorkerID   string // Configured backend identity; no user credentials.
	Reason     string // Fixed diagnostic cause, never raw backend error text.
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
type identityKey struct{}
type identity struct{ stream, attempt uint64 }

// Enabled reports whether this context carries an opt-in diagnostic observer.
func Enabled(ctx context.Context) bool { o, _ := ctx.Value(key{}).(Observer); return o != nil }

// WithIdentity associates process-local stream/attempt identities with events.
// A zero stream preserves the inherited identity; disabled tracing is allocation-free.
func WithIdentity(ctx context.Context, stream, attempt uint64) context.Context {
	if !Enabled(ctx) {
		return ctx
	}
	if stream == 0 {
		old, _ := ctx.Value(identityKey{}).(identity)
		stream = old.stream
	}
	return context.WithValue(ctx, identityKey{}, identity{stream, attempt})
}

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
		if id, ok := ctx.Value(identityKey{}).(identity); ok {
			event.StreamID = id.stream
			event.Attempt = id.attempt
		}
		if event.At.IsZero() {
			event.At = time.Now()
		}
		observer(event)
	}
}
