package native

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/secacy/tide-artisan/internal/realasr"
)

type residentTestStream struct {
	realasr.SegmentedEngine
	close func()
}

func (s *residentTestStream) Close() { s.close() }

func TestResidentReservationUntilActualClose(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	defer releaseOnce.Do(func() { close(release) })
	closed, modelClosed := 0, 0
	m := &ResidentModel{
		open: func(context.Context) (realasr.SegmentedEngine, error) {
			return &residentTestStream{close: func() { close(entered); <-release; closed++ }}, nil
		},
		closeModel: func() { modelClosed++ },
	}
	stream, err := m.OpenStream(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() { stream.Close(); close(done) }()
	<-entered
	if _, err := m.OpenStream(context.Background()); !errors.Is(err, ErrResidentBusy) {
		t.Fatal(err)
	}
	if err := m.Close(); !errors.Is(err, ErrResidentBusy) || modelClosed != 0 {
		t.Fatal("model freed before stream", err)
	}
	releaseOnce.Do(func() { close(release) })
	<-done
	stream.Close()
	if closed != 1 {
		t.Fatal(closed)
	}
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}
	if err := m.Close(); err != nil || modelClosed != 1 {
		t.Fatal(err, modelClosed)
	}
	if _, err := m.OpenStream(context.Background()); !errors.Is(err, errClosed) {
		t.Fatal(err)
	}
}

func TestResidentCanceledCreationRollsBackBeforeReuse(t *testing.T) {
	opened, proceed, cleaning, cleaned := make(chan struct{}), make(chan struct{}), make(chan struct{}), make(chan struct{})
	var proceedOnce, cleanedOnce sync.Once
	defer proceedOnce.Do(func() { close(proceed) })
	defer cleanedOnce.Do(func() { close(cleaned) })
	m := &ResidentModel{
		open: func(context.Context) (realasr.SegmentedEngine, error) {
			close(opened)
			<-proceed
			return &residentTestStream{close: func() { close(cleaning); <-cleaned }}, nil
		},
		closeModel: func() {},
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		stream, err := m.OpenStream(ctx)
		if stream != nil {
			err = errors.New("late stream escaped")
		}
		done <- err
	}()
	<-opened
	cancel()
	proceedOnce.Do(func() { close(proceed) })
	<-cleaning
	if _, err := m.OpenStream(context.Background()); !errors.Is(err, ErrResidentBusy) {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		t.Fatalf("returned before rollback: %v", err)
	default:
	}
	cleanedOnce.Do(func() { close(cleaned) })
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	m.open = func(context.Context) (realasr.SegmentedEngine, error) {
		return &residentTestStream{close: func() {}}, nil
	}
	stream, err := m.OpenStream(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	stream.Close()
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestResidentFactoryErrorAndValidation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := NewResidentModel(ctx, Config{ModelDir: writeTestAssets(t)}); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if _, err := NewResidentModel(nil, Config{ModelDir: writeTestAssets(t)}); err == nil {
		t.Fatal("nil startup context")
	}
	m := &ResidentModel{open: func(context.Context) (realasr.SegmentedEngine, error) { return nil, nil }, closeModel: func() {}}
	if _, err := m.OpenStream(nil); err == nil {
		t.Fatal("nil session context")
	}
	if _, err := m.OpenStream(ctx); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if _, err := m.OpenStream(context.Background()); err == nil {
		t.Fatal("nil stream accepted")
	}
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestResidentConcurrentAcquireAndStaleClose(t *testing.T) {
	m := &ResidentModel{
		open: func(context.Context) (realasr.SegmentedEngine, error) {
			return &residentTestStream{close: func() {}}, nil
		},
		closeModel: func() {},
	}
	const count = 32
	start := make(chan struct{})
	results := make(chan realasr.SegmentedEngine, count)
	errs := make(chan error, count)
	for i := 0; i < count; i++ {
		go func() {
			<-start
			stream, err := m.OpenStream(context.Background())
			results <- stream
			errs <- err
		}()
	}
	close(start)
	var winner realasr.SegmentedEngine
	acquired := 0
	for i := 0; i < count; i++ {
		if stream := <-results; stream != nil {
			acquired++
			winner = stream
		}
	}
	if acquired != 1 {
		t.Fatal(acquired)
	}
	busy := 0
	for i := 0; i < count; i++ {
		if err := <-errs; errors.Is(err, ErrResidentBusy) {
			busy++
		} else if err != nil {
			t.Fatal(err)
		}
	}
	if busy != count-1 {
		t.Fatal(busy)
	}
	winner.Close()
	next, err := m.OpenStream(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	winner.Close()
	if _, err := m.OpenStream(context.Background()); !errors.Is(err, ErrResidentBusy) {
		t.Fatal("old Close released the replacement session", err)
	}
	next.Close()
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}
}
