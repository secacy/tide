package realasr

import "context"

type commandObserverKey struct{}

// WithCommandObserver adds an opt-in observer for commands accepted by this
// session context. nil disables an inherited observer; global metrics remain.
// The observer runs on the owner outside its lock, including after cancellation.
// It must be fast, bounded, perform no blocking I/O and not reenter Engine or
// Executor lifecycle methods. Collectors shared with RPC I/O must synchronize.
// Events contain IDs/times only; IDs must not become Prometheus labels.
func WithCommandObserver(ctx context.Context, observer func(ExecutorObservation)) context.Context {
	return context.WithValue(ctx, commandObserverKey{}, observer)
}

func commandObserver(ctx context.Context) func(ExecutorObservation) {
	observer, _ := ctx.Value(commandObserverKey{}).(func(ExecutorObservation))
	return observer
}
