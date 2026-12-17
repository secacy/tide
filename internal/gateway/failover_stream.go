package gateway

import (
	"context"
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"github.com/secacy/tide-artisan/internal/streamtrace"
	"github.com/secacy/tide-artisan/internal/workerpool"
	asrv1 "github.com/secacy/tide-artisan/proto/tide/asr/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	replayMaxChunkBytes          = 3200
	replayMaxTextBytes           = 4096
	replayCaughtUpToleranceBytes = 6400
	slowMigrationOfferTimeout    = 50 * time.Millisecond
	slowPreFuseRetryInterval     = 200 * time.Millisecond
	failoverTickMaxInterval      = 50 * time.Millisecond
)

var replayDiagnosticSequence atomic.Uint64

type replayCommandKind uint8

const (
	replayCmdInvalid replayCommandKind = iota
	replayCmdReserve
	replayCmdAdmit
	replayCmdDiscard
	replayCmdQueue
	replayCmdEnd
	replayCmdCommit
	replayCmdSlowMigrate
)

type attemptJobKind uint8

const (
	attemptJobStart attemptJobKind = iota + 1
	attemptJobAudio
	attemptJobFence
	attemptJobClose
)

type attemptEventKind uint8

const (
	attemptEventWrite attemptEventKind = iota + 1
	attemptEventResponse
	attemptEventTerminal
	attemptEventRetired
)

type replayCommand struct {
	kind       replayCommandKind
	offset     uint64
	data       []byte
	owned      bool
	receivedAt time.Time
	segment    string
	revision   uint64
	permit     *slowMigrationPermit
	reply      chan error
}

type attemptJob struct {
	kind       attemptJobKind
	request    *asrv1.StreamingRecognizeRequest
	end        uint64
	receivedAt time.Time
}

type attemptEvent struct {
	id       uint64
	kind     attemptEventKind
	response *asrv1.StreamingRecognizeResponse
	recvAt   time.Time
	job      attemptJob
	err      error
}

type timedWorkerResponse struct {
	response *asrv1.StreamingRecognizeResponse
	recvAt   time.Time
}

type replayAttempt struct {
	base   uint64
	id     uint64
	lease  *workerpool.WorkerLease
	ctx    context.Context
	cancel context.CancelCauseFunc
	jobs   chan attemptJob
	done   chan struct{}
}

// run owns one sender/receiver and joins both. Every event is immutable and
// fenced by attempt ID. Cancel releases local I/O, not the remote native slot.
func (a *replayAttempt) run(parent context.Context, events chan<- attemptEvent, timeout time.Duration, metrics *Metrics, latency *internalLatencyTracker) {
	emit := func(e attemptEvent) {
		e.id = a.id
		select {
		case events <- e:
		case <-parent.Done():
		}
	}
	defer func() {
		close(a.done)
		select {
		case events <- attemptEvent{id: a.id, kind: attemptEventRetired}:
		case <-parent.Done():
		}
	}()
	stream, err := a.lease.Worker().Client.StreamingRecognize(a.ctx)
	if err != nil {
		emit(attemptEvent{kind: attemptEventTerminal, err: err})
		return
	}
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-a.ctx.Done():
				return
			case job := <-a.jobs:
				var err error
				started := time.Now()
				if job.kind == attemptJobClose {
					err = stream.CloseSend()
				} else {
					err = sendWithTimeout(a.ctx, a.cancel, stream, job.request, timeout)
				}
				if job.kind == attemptJobAudio {
					if metrics != nil {
						metrics.sendSeconds.Observe(time.Since(started).Seconds())
					}
					if err == nil && latency != nil && !job.receivedAt.IsZero() {
						latency.observeIngressToSend(time.Since(job.receivedAt))
					}
				}
				emit(attemptEvent{kind: attemptEventWrite, job: job, err: err})
				if err != nil || job.kind == attemptJobClose {
					return
				}
			}
		}
	}()
	go func() {
		defer wg.Done()
		for {
			r, e := stream.Recv()
			if e != nil {
				emit(attemptEvent{kind: attemptEventTerminal, err: e})
				return
			}
			var recvAt time.Time
			if latency != nil {
				recvAt = time.Now()
			}
			emit(attemptEvent{kind: attemptEventResponse, response: r, recvAt: recvAt})
			if a.ctx.Err() != nil {
				return
			}
		}
	}()
	wg.Wait()
}

// failoverStream is a logical Worker stream; it survives multiple RPC attempts.
// Its actor is the sole replay-state writer. A result offer remains fenced until
// the existing session coordinator confirms successful resultBuffer storage.
//
// Anti-deadlock invariant: runCoordinator synchronously submits commands to
// failoverStream.commands while failoverStream delivers results through
// unbuffered output -> workerReceiver -> receiver.events -> runCoordinator.
// This cycle cannot deadlock because failoverActor.run multiplexes `offer <- ...`
// and `<-s.commands` in the same select statement, so commands remain servable
// even when workerReceiver is blocked waiting for runCoordinator.
type failoverStream struct {
	ctx         context.Context
	runtime     *failoverRuntime
	commands    chan replayCommand
	output      chan timedWorkerResponse
	done        chan struct{}
	terminal    error // published by done.
	sendTimeout time.Duration
	initial     *workerpool.WorkerLease
}

func newFailoverStream(ctx context.Context, r *failoverRuntime, timeout time.Duration) (*failoverStream, error) {
	if cause := context.Cause(ctx); cause != nil {
		return nil, cause
	}
	lease, err := r.pool.TryAcquire()
	if err != nil {
		return nil, err
	}
	if streamtrace.Enabled(ctx) {
		ctx = streamtrace.WithIdentity(ctx, replayDiagnosticSequence.Add(1), 0)
	}
	s := &failoverStream{
		ctx:         ctx,
		runtime:     r,
		commands:    make(chan replayCommand),
		output:      make(chan timedWorkerResponse),
		done:        make(chan struct{}),
		sendTimeout: timeout,
		initial:     lease,
	}
	go s.run()
	return s, nil
}

func (s *failoverStream) submit(c replayCommand) error {
	c.reply = make(chan error, 1)
	select {
	case s.commands <- c:
	case <-s.done:
		return s.stopError()
	case <-s.ctx.Done():
		return context.Cause(s.ctx)
	}
	select {
	case e := <-c.reply:
		return e
	case <-s.done:
		// The owner may publish the reply and finish before this waiter runs.
		// Preserve the handled command's result when both channels are ready;
		// otherwise select can turn a committed final result into a false EOF.
		// This acknowledges only the command, not session success: Recv still
		// supplies the stream's terminal status independently.
		select {
		case e := <-c.reply:
			return e
		default:
			return s.stopError()
		}
	}
}

func (s *failoverStream) stopError() error {
	if s.terminal != nil {
		return s.terminal
	}
	return io.EOF
}

func (s *failoverStream) Send(r *asrv1.StreamingRecognizeRequest) error {
	if r == nil || r.Start != nil || r.Fence != nil {
		return errReplayProtocol
	}
	return s.submit(replayCommand{kind: replayCmdQueue, data: r.Data})
}

func (s *failoverStream) CloseSend() error { return s.submit(replayCommand{kind: replayCmdEnd}) }

func (s *failoverStream) Recv() (*asrv1.StreamingRecognizeResponse, error) {
	r, _, err := s.recvTimed()
	return r, err
}

func (s *failoverStream) recvTimed() (*asrv1.StreamingRecognizeResponse, time.Time, error) {
	select {
	case item := <-s.output:
		return item.response, item.recvAt, nil
	case <-s.done:
		return nil, time.Time{}, s.stopError()
	}
}

func (s *failoverStream) reserve(offset uint64, data []byte) error {
	return s.reserveAt(offset, data, time.Time{})
}

func (s *failoverStream) reserveAt(offset uint64, data []byte, receivedAt time.Time) error {
	return s.submit(replayCommand{kind: replayCmdReserve, offset: offset, data: data, receivedAt: receivedAt})
}

func (s *failoverStream) reserveOwnedAt(offset uint64, owned []byte, receivedAt time.Time) error {
	return s.submit(replayCommand{kind: replayCmdReserve, offset: offset, data: owned, owned: true, receivedAt: receivedAt})
}

func (s *failoverStream) admit() error { return s.submit(replayCommand{kind: replayCmdAdmit}) }
func (s *failoverStream) discard()     { _ = s.submit(replayCommand{kind: replayCmdDiscard}) }

func (s *failoverStream) commit(segment string, revision uint64) error {
	return s.submit(replayCommand{kind: replayCmdCommit, segment: segment, revision: revision})
}

// offerSlowMigration 将已预占的慢迁移许可有界投递给流 actor，返回是否被接管。
func (s *failoverStream) offerSlowMigration(ctx context.Context, permit *slowMigrationPermit) bool {
	c := replayCommand{kind: replayCmdSlowMigrate, permit: permit, reply: make(chan error, 1)}
	timer := time.NewTimer(slowMigrationOfferTimeout)
	defer timer.Stop()
	select {
	case s.commands <- c:
	case <-s.done:
		return false
	case <-ctx.Done():
		return false
	case <-timer.C:
		return false
	}
	select {
	case err := <-c.reply:
		return err == nil
	case <-s.done:
		select {
		case err := <-c.reply:
			return err == nil
		default:
			return false
		}
	}
}

func retryableReplay(err error) bool {
	if errors.Is(err, io.EOF) || errors.Is(err, errFenceTimeout) || errors.Is(err, ErrWorkerSendTimeout) {
		return true
	}
	switch status.Code(err) {
	case codes.Unavailable, codes.DeadlineExceeded, codes.Aborted:
		return true
	}
	return false
}
