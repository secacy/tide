package native

import (
	"context"
	"errors"
	"sync"

	"github.com/secacy/tide-artisan/internal/realasr"
)

// ErrResidentBusy means a session still owns this model, including cleanup.
var ErrResidentBusy = errors.New("resident model is in use")

// ResidentModel holds one preloaded recognizer and permits one session at a time.
// All session methods are synchronous and must be called serially by their owner.
type ResidentModel struct {
	mu         sync.Mutex
	active     bool
	closed     bool
	open       func(context.Context) (realasr.SegmentedEngine, error)
	closeModel func()
}

// NewResidentModel validates assets and loads the recognizer before returning.
// It creates no session stream. On failure it releases partially created resources.
func NewResidentModel(ctx context.Context, cfg Config) (*ResidentModel, error) {
	cfg, err := validateConfig(cfg)
	if err != nil {
		return nil, err
	}
	model, err := newRecognizer(ctx, cfg)
	if err != nil {
		return nil, err
	}
	return &ResidentModel{
		closeModel: model.Close,
		open: func(ctx context.Context) (realasr.SegmentedEngine, error) {
			e := &engine{ctx: ctx, recognizer: model.recognizer, retainRecognizer: true}
			if err := e.StartSegment(); err != nil {
				e.Close()
				return nil, err
			}
			return e, nil
		},
	}, nil
}

// OpenStream reserves exclusive use before entering native code. A canceled,
// late-created stream is closed before the reservation can be reused.
func (m *ResidentModel) OpenStream(ctx context.Context) (realasr.SegmentedEngine, error) {
	if ctx == nil {
		return nil, errors.New("session context is required")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return nil, errClosed
	}
	if m.active {
		m.mu.Unlock()
		return nil, ErrResidentBusy
	}
	m.active = true
	m.mu.Unlock()
	stream, err := m.open(ctx)
	if ctx.Err() != nil {
		err = errors.Join(err, ctx.Err())
	}
	if stream == nil && err == nil {
		err = errors.New("resident factory returned nil stream")
	}
	if err != nil {
		if stream != nil {
			stream.Close()
		}
		m.release()
		return nil, err
	}
	return &residentStream{SegmentedEngine: stream, release: m.release}, nil
}

func (m *ResidentModel) release() {
	m.mu.Lock()
	m.active = false
	m.mu.Unlock()
}

// Close releases the model once, after all session cleanup. Busy returns an
// error without altering the active session; the service joins handlers first.
func (m *ResidentModel) Close() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return nil
	}
	if m.active {
		return ErrResidentBusy
	}
	m.closed = true
	m.closeModel()
	return nil
}

// residentStream retains its reservation across segment boundaries.
type residentStream struct {
	realasr.SegmentedEngine
	once    sync.Once
	release func()
}

func (s *residentStream) Close() {
	s.once.Do(func() {
		s.SegmentedEngine.Close()
		s.release()
	})
}
