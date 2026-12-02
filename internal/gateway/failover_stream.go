package gateway

import (
	"bytes"
	"context"
	"errors"
	"github.com/secacy/tide-artisan/internal/streamtrace"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"github.com/secacy/tide-artisan/internal/workerpool"
	asrv1 "github.com/secacy/tide-artisan/proto/tide/asr/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var replayDiagnosticSequence atomic.Uint64

type replayCommand struct {
	kind       string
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
	kind       string
	request    *asrv1.StreamingRecognizeRequest
	end        uint64
	receivedAt time.Time
}
type attemptEvent struct {
	id       uint64
	kind     string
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
		case events <- attemptEvent{id: a.id, kind: "retired"}:
		case <-parent.Done():
		}
	}()
	stream, err := a.lease.Worker().Client.StreamingRecognize(a.ctx)
	if err != nil {
		emit(attemptEvent{kind: "terminal", err: err})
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
				if job.kind == "close" {
					err = stream.CloseSend()
				} else {
					err = sendWithTimeout(a.ctx, a.cancel, stream, job.request, timeout)
				}
				if job.kind == "audio" {
					if metrics != nil {
						metrics.sendSeconds.Observe(time.Since(started).Seconds())
					}
					if err == nil && latency != nil && !job.receivedAt.IsZero() {
						latency.observeIngressToSend(time.Since(job.receivedAt))
					}
				}
				emit(attemptEvent{kind: "write", job: job, err: err})
				if err != nil || job.kind == "close" {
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
				emit(attemptEvent{kind: "terminal", err: e})
				return
			}
			var recvAt time.Time
			if latency != nil {
				recvAt = time.Now()
			}
			emit(attemptEvent{kind: "response", response: r, recvAt: recvAt})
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
	s := &failoverStream{ctx: ctx, runtime: r, commands: make(chan replayCommand), output: make(chan timedWorkerResponse), done: make(chan struct{}), sendTimeout: timeout, initial: lease}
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
	return s.submit(replayCommand{kind: "queue", data: r.Data})
}
func (s *failoverStream) CloseSend() error { return s.submit(replayCommand{kind: "end"}) }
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
	return s.submit(replayCommand{kind: "reserve", offset: offset, data: data, receivedAt: receivedAt})
}
func (s *failoverStream) reserveOwnedAt(offset uint64, owned []byte, receivedAt time.Time) error {
	return s.submit(replayCommand{kind: "reserve", offset: offset, data: owned, owned: true, receivedAt: receivedAt})
}
func (s *failoverStream) admit() error { return s.submit(replayCommand{kind: "admit"}) }
func (s *failoverStream) discard()     { _ = s.submit(replayCommand{kind: "discard"}) }
func (s *failoverStream) commit(segment string, revision uint64) error {
	return s.submit(replayCommand{kind: "commit", segment: segment, revision: revision})
}

// offerSlowMigration 将已预占的慢迁移许可有界投递给流 actor，返回是否被接管。
func (s *failoverStream) offerSlowMigration(ctx context.Context, permit *slowMigrationPermit) bool {
	c := replayCommand{kind: "slow_migrate", permit: permit, reply: make(chan error, 1)}
	timer := time.NewTimer(50 * time.Millisecond)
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

func (s *failoverStream) run() {
	ctx, cancel := context.WithCancel(s.ctx)
	h := replayHistory{runtime: s.runtime, ledger: map[replayKey]replaySignature{}}
	events := make(chan attemptEvent, 8)
	attempts := []*replayAttempt{}
	var current *replayAttempt
	var number uint64
	excluded := map[string]bool{}
	var cursor, acked, target uint64
	var pending *asrv1.StreamingRecognizeResponse
	var pendingRecvAt time.Time
	offered := false
	var deferredFailure error
	var ready, writing, closed, closing, ended, readEOF bool
	var nextFence uint64
	var awaiting *asrv1.ReplayFence
	var readyDeadline, fenceDeadline, lastFence, migrationDeadline, terminalDeadline time.Time
	migrating, token := false, false
	var releaseCatchUp func()
	endCatchUp := func() {
		if releaseCatchUp != nil {
			releaseCatchUp()
			releaseCatchUp = nil
		}
	}
	var slowPermit *slowMigrationPermit
	releaseSlow := func(kind string) {
		if slowPermit != nil {
			slowPermit.releaseProgress(kind)
			slowPermit = nil
		}
	}
	backlogArmed := true
	slowAttempts := 0
	var lastSlowAt, lastPreFuseTry time.Time
	var trackID uint64
	if s.runtime.slow != nil {
		trackID = s.runtime.slow.register(s)
	}
	replacement := 0
	var seenSeg, seenRevision, seenEnd uint64
	seenFinal := false
	releaseRetired := func() {
		for _, a := range attempts {
			select {
			case <-a.done:
				a.lease.Release()
			default:
			}
		}
	}
	allIdle := func() bool {
		for _, a := range attempts {
			if a == current {
				if writing {
					return false
				}
				continue
			}
			select {
			case <-a.done:
			default:
				return false
			}
		}
		return true
	}
	defer func() {
		cancel()
		for _, a := range attempts {
			a.cancel(s.terminal)
		}
		for _, a := range attempts {
			<-a.done
			a.lease.Release()
		}
		endCatchUp()
		releaseSlow("migration_ended")
		if s.runtime.slow != nil && trackID != 0 {
			s.runtime.slow.unregister(trackID)
		}
		if token {
			s.runtime.budget.releaseMigration()
		}
		h.close()
		close(s.done)
	}()
	start := func(lease *workerpool.WorkerLease) {
		number++
		actx, acancel := context.WithCancelCause(streamtrace.WithIdentity(ctx, 0, number))
		current = &replayAttempt{id: number, base: h.start, lease: lease, ctx: actx, cancel: acancel, jobs: make(chan attemptJob, 1), done: make(chan struct{})}
		if migrating && slowPermit == nil {
			endCatchUp()
			releaseCatchUp = s.runtime.pool.BeginCatchingUp(lease.Worker().ID)
		}
		streamtrace.Emit(actx, streamtrace.Event{Kind: "replay.selected", WorkerID: lease.Worker().ID, Offset: h.start})
		attempts = append(attempts, current)
		cursor = h.start
		acked = cursor
		target = h.queuedEnd
		ready = false
		writing = true
		closed = false
		closing = false
		readEOF = false
		awaiting = nil
		fenceDeadline = time.Time{}
		readyDeadline = time.Now().Add(s.runtime.cfg.ReadyTimeout)
		seenSeg = h.start/s.runtime.cfg.SegmentBytes + 1
		seenRevision = 0
		seenEnd = h.start
		terminalDeadline = time.Time{}
		seenFinal = false
		current.jobs <- attemptJob{kind: "start", request: &asrv1.StreamingRecognizeRequest{Start: &asrv1.ReplayStart{Profile: s.runtime.cfg.Profile, BaseOffset: h.start, SegmentBytes: s.runtime.cfg.SegmentBytes}}}
		go current.run(ctx, events, s.sendTimeout, s.runtime.metrics, s.runtime.latency)
	}
	start(s.initial)
	// startSlowMigration 切出当前慢节点（不 Quarantine），立即用预占好的健康目标启动新 attempt。
	startSlowMigration := func(permit *slowMigrationPermit, now time.Time) {
		slowAttempts++
		lastSlowAt = now
		slowPermit = permit
		migrating = true
		backlogArmed = false
		if migrationDeadline.IsZero() {
			migrationDeadline = now.Add(s.runtime.cfg.MigrationTimeout)
		}
		s.runtime.stats.started.Add(1)
		s.runtime.stats.attempts.Add(1)
		if current != nil {
			streamtrace.Emit(current.ctx, streamtrace.Event{Kind: "replay.detected", Reason: permit.reason, WorkerID: current.lease.Worker().ID})
			endCatchUp()
			current.cancel(errSlowMigrationSwitch)
			current = nil
		}
		ready = false
		writing = false
		awaiting = nil
		readyDeadline = time.Time{}
		fenceDeadline = time.Time{}
		start(permit.takeLease())
	}
	fail := func(err error) bool {
		if !retryableReplay(err) && !(status.Code(err) == codes.ResourceExhausted && !ready) {
			s.terminal = err
			return false
		}
		if pending != nil {
			deferredFailure = err
			return true
		}
		if current != nil {
			reason := "rpc_failure"
			if errors.Is(err, errFenceTimeout) {
				reason = "execution_fence_timeout"
				if !ready {
					reason = "ready_timeout"
				} else if closing && !readEOF {
					reason = "terminal_timeout"
				}
			} else if errors.Is(err, ErrWorkerSendTimeout) {
				reason = "send_timeout"
			} else if status.Code(err) == codes.ResourceExhausted {
				reason = "busy"
			}
			streamtrace.Emit(current.ctx, streamtrace.Event{Kind: "replay.detected", Reason: reason, WorkerID: current.lease.Worker().ID, Failed: true})
		}
		if migrationDeadline.IsZero() {
			migrationDeadline = time.Now().Add(s.runtime.cfg.MigrationTimeout)
			s.runtime.stats.started.Add(1)
			s.runtime.event("started")
		}
		if current != nil {
			excluded[current.lease.Worker().ID] = true
			if status.Code(err) != codes.ResourceExhausted {
				s.runtime.pool.Quarantine(current.lease.Worker().ID)
			}
			endCatchUp()
			releaseSlow("migration_failed")
			current.cancel(err)
			current = nil
		}
		ready = false
		writing = false
		awaiting = nil
		readyDeadline = time.Time{}
		fenceDeadline = time.Time{}
		migrating = true
		backlogArmed = false
		return true
	}
	tick := time.NewTicker(min(50*time.Millisecond, s.runtime.cfg.FenceInterval))
	defer tick.Stop()
	for {
		releaseRetired()
		if allIdle() {
			pin := h.end
			if current != nil {
				pin = (seenSeg - 1) * s.runtime.cfg.SegmentBytes
				if seenFinal {
					pin = min(seenSeg*s.runtime.cfg.SegmentBytes, h.end)
				}
				pin = min(pin, cursor)
			}
			h.trim(pin)
		}
		now := time.Now()
		if s.runtime.slow != nil && trackID != 0 {
			wid := ""
			if current != nil {
				wid = current.lease.Worker().ID
			}
			var unacked uint64
			if h.end > acked {
				unacked = h.end - acked
			}
			eligible := current != nil && ready && !migrating && !ended && !closing && pending == nil
			s.runtime.slow.updateStream(trackID, wid, unacked, eligible, slowAttempts, lastSlowAt)
		}
		if ctx.Err() != nil {
			s.terminal = context.Cause(s.ctx)
			return
		}
		// 触发源 B：会话级未确认积压达到软水位，先尝试前置慢迁移；失败则留原流继续。
		if s.runtime.slow != nil && s.runtime.cfg.SlowMigration.Enabled && s.runtime.cfg.SlowMigration.BacklogSoftBytes > 0 &&
			backlogArmed && !migrating && !ended && !closing && pending == nil && current != nil && ready &&
			h.end > acked && h.end-acked >= s.runtime.cfg.SlowMigration.BacklogSoftBytes &&
			now.Sub(lastPreFuseTry) >= 200*time.Millisecond {
			lastPreFuseTry = now
			if permit := s.runtime.slow.tryAcquirePermit(trackID, current.lease.Worker().ID, "slow_prefuse", slowAttempts, lastSlowAt, now); permit != nil {
				startSlowMigration(permit, now)
				continue
			}
		}
		if !migrationDeadline.IsZero() && !now.Before(migrationDeadline) {
			s.terminal = ErrMigrationExpired
			return
		}
		if deferredFailure != nil && pending == nil {
			err := deferredFailure
			deferredFailure = nil
			if !fail(err) {
				return
			}
			continue
		}
		// Pending offers serialize result commit before any attempt replacement.
		if pending == nil && current != nil {
			if !ready && !now.Before(readyDeadline) {
				if !fail(errFenceTimeout) {
					return
				}
				continue
			}
			if closing && !readEOF && !now.Before(terminalDeadline) {
				if !fail(errFenceTimeout) {
					return
				}
				continue
			}
			if awaiting != nil && !now.Before(fenceDeadline) {
				if !fail(errFenceTimeout) {
					return
				}
				continue
			}
		}
		// 仅在失去物理流且等待迁移名额/目标空槽时才订阅全局唤醒通道，避免稳态流在 selectgo 上争抢全局 hchan.lock。
		var poolWake, budgetWake <-chan struct{}
		if current == nil && pending == nil {
			if replacement >= s.runtime.cfg.MaxAttempts {
				s.terminal = ErrMigrationExpired
				return
			}
			if !token {
				budgetWake = s.runtime.budget.wake()
				token = s.runtime.budget.tryMigration()
				if token {
					budgetWake = nil
				}
			}
			if token {
				poolWake = s.runtime.pool.Changed()
				lease, e := s.runtime.pool.TryAcquireExcluding(excluded)
				if e == nil {
					poolWake = nil
					replacement++
					s.runtime.stats.attempts.Add(1)
					s.runtime.event("attempt")
					start(lease)
				} else if !errors.Is(e, workerpool.ErrNoWorkerCapacity) {
					s.terminal = e
					return
				}
			}
		}
		// One native send in flight. Periodic fences have priority over more audio.
		if current != nil && ready && !writing && pending == nil && !closed {
			send := func(job attemptJob) { writing = true; current.jobs <- job }
			if awaiting == nil && (migrating && cursor >= target && cursor > acked || now.Sub(lastFence) >= s.runtime.cfg.FenceInterval || ended && cursor == h.queuedEnd && acked < cursor) {
				nextFence++
				awaiting = &asrv1.ReplayFence{Id: nextFence, EndOffset: cursor}
				fenceDeadline = now.Add(s.runtime.cfg.FenceTimeout)
				send(attemptJob{kind: "fence", request: &asrv1.StreamingRecognizeRequest{Fence: awaiting}})
			} else if cursor < h.queuedEnd && (awaiting == nil || !migrating) {
				f, ok := h.frame(cursor)
				if !ok {
					s.terminal = errReplayProtocol
					return
				}
				if cursor+uint64(len(f.data)) > h.queuedEnd {
					s.terminal = errReplayProtocol
					return
				}
				var recvAt time.Time
				if !migrating {
					recvAt = f.receivedAt
				}
				send(attemptJob{kind: "audio", end: cursor + uint64(len(f.data)), receivedAt: recvAt, request: &asrv1.StreamingRecognizeRequest{Data: f.data}})
			} else if ended && cursor == h.queuedEnd && awaiting == nil && acked == cursor {
				closing = true
				terminalDeadline = now.Add(s.runtime.cfg.FenceTimeout)
				send(attemptJob{kind: "close"})
			}
		}
		if current != nil && readEOF && closed && pending == nil {
			// EOF must not hide missing/unreproduced committed revisions or finals.
			complete := true
			for key := range h.ledger {
				if key.segment > seenSeg || key.segment == seenSeg && key.revision > seenRevision {
					complete = false
				}
			}
			if !complete || h.finalEnd != h.end || seenSeg != (h.end-1)/s.runtime.cfg.SegmentBytes+1 || !seenFinal {
				s.terminal = ErrReplayMismatch
				return
			}
			s.terminal = nil
			return
		}
		var offer chan<- timedWorkerResponse
		if pending != nil && !offered {
			offer = s.output
		}
		var incoming <-chan attemptEvent = events
		if pending != nil {
			incoming = nil
		}
		select {
		case <-ctx.Done():
			s.terminal = context.Cause(s.ctx)
			return
		case <-tick.C:
		case <-poolWake:
		case <-budgetWake:
		case offer <- timedWorkerResponse{response: pending, recvAt: pendingRecvAt}:
			offered = true
		case c := <-s.commands:
			var err error
			switch c.kind {
			case "reserve":
				if c.owned {
					err = h.reserveOwnedAt(c.offset, c.data, c.receivedAt)
				} else {
					err = h.reserveAt(c.offset, c.data, c.receivedAt)
				}
			case "admit":
				err = h.admit()
			case "discard":
				h.discard()
			case "queue":
				f, ok := h.frame(h.queuedEnd)
				if ended || !ok || len(c.data) != len(f.data) || !bytes.Equal(c.data, f.data) {
					err = errReplayProtocol
				} else {
					h.queuedEnd += uint64(len(c.data))
				}
			case "end":
				if h.queuedEnd == 0 || h.queuedEnd != h.end {
					err = errReplayProtocol
				} else {
					ended = true
				}
			case "commit":
				if pending == nil || !offered || pending.SegmentId != c.segment || pending.Revision != c.revision {
					err = errReplayProtocol
				} else {
					err = h.commit(pending)
					pending = nil
					offered = false
				}
			case "slow_migrate":
				// 节点级慢排空控制器投递的预占许可：若此时会话已不满足条件则拒绝，不终止原会话。
				if c.permit == nil || current == nil || !ready || migrating || ended || closing || pending != nil ||
					current.lease.Worker().ID != c.permit.fromWorker ||
					slowAttempts >= s.runtime.cfg.SlowMigration.MaxSlowAttempts ||
					(!lastSlowAt.IsZero() && now.Sub(lastSlowAt) < s.runtime.cfg.SlowMigration.SessionCooldown) {
					err = errSlowMigrationSwitch
				} else {
					startSlowMigration(c.permit, now)
				}
			default:
				err = errReplayProtocol
			}
			c.reply <- err
			if err != nil && c.kind != "reserve" && c.kind != "slow_migrate" {
				s.terminal = err
				return
			}
		case event := <-incoming:
			if event.kind == "retired" {
				continue
			}
			if current == nil || event.id != current.id {
				s.runtime.stats.stale.Add(1)
				s.runtime.event("stale_event")
				continue
			} // stale errors/ACK/results cannot mutate state.
			switch event.kind {
			case "write":
				writing = false
				if event.err != nil {
					if !fail(event.err) {
						return
					}
					continue
				}
				switch event.job.kind {
				case "audio":
					cursor = event.job.end
				case "close":
					closed = true
				}
			case "terminal":
				if event.err == io.EOF && ended && closing {
					readEOF = true
				} else {
					if !fail(event.err) {
						return
					}
				}
			case "response":
				r := event.response
				if r == nil {
					s.terminal = errReplayProtocol
					return
				}
				if r.Ready != nil {
					a := r.Ready
					c := s.runtime.cfg
					if ready || a.Profile != c.Profile || a.BaseOffset != current.base || a.SegmentBytes != c.SegmentBytes || a.MaxAudioBytes != c.MaxAudioBytes || a.MaxChunkBytes != 3200 || r.FenceAck != nil || r.Timing != nil || r.SegmentId != "" || r.Text != "" || r.IsFinal || r.Revision != 0 || r.InputAnchor != nil || r.Progress != nil {
						s.terminal = errReplayProtocol
						return
					}
					streamtrace.Emit(current.ctx, streamtrace.Event{Kind: "replay.ready", WorkerID: current.lease.Worker().ID, Offset: current.base})
					ready = true
					readyDeadline = time.Time{}
					lastFence = time.Time{}
					continue
				}
				if !ready {
					s.terminal = errReplayProtocol
					return
				}
				// 仅在 Active（!migrating）期间上报耗时，避免追赶重放样本污染目标 EWMA。
				if !migrating && r.Timing != nil {
					if r.Timing.DecodeCount > 0 {
						s.runtime.pool.ObserveDecodeTiming(current.lease.Worker().ID, now, r.Timing.DecodeCount, r.Timing.DecodeSumTotalUs, r.Timing.DecodeMaxTotalUs)
					} else if r.FenceAck != nil {
						s.runtime.pool.ObserveFenceWait(current.lease.Worker().ID, now, r.Timing.FenceQueueWaitUs)
					}
				}
				if f := r.FenceAck; f != nil {
					if awaiting == nil || f.Id != awaiting.Id || f.EndOffset != awaiting.EndOffset || r.SegmentId != "" || r.Text != "" || r.IsFinal || r.Progress != nil || r.InputAnchor != nil || r.Revision != 0 {
						s.terminal = errReplayProtocol
						return
					}
					acked = f.EndOffset
					awaiting = nil
					fenceDeadline = time.Time{}
					lastFence = now
					// Every previously committed key at/before the fence must have replayed.
					if k, ok := lastCommittedAt(h.ledger, acked); ok && (seenSeg < k.segment || seenSeg == k.segment && seenRevision < k.revision) {
						s.terminal = ErrReplayMismatch
						return
					}
					if migrating {
						if h.caughtUp(acked) {
							migrating = false
							migrationDeadline = time.Time{}
							endCatchUp()
							if slowPermit != nil {
								releaseSlow("migration_caught_up")
								s.runtime.event("slow_caught_up")
							}
							streamtrace.Emit(current.ctx, streamtrace.Event{Kind: "replay.caught_up", WorkerID: current.lease.Worker().ID, Offset: acked})
							s.runtime.stats.caughtUp.Add(1)
							s.runtime.event("caught_up")
							if token {
								s.runtime.budget.releaseMigration()
								token = false
							}
						} else {
							target = h.queuedEnd
						}
					} else if !backlogArmed {
						// 迁移恢复后收到首条 Active FenceAck，重新武装积压水位判定。
						backlogArmed = true
					} else if !ended && !closing && pending == nil && s.runtime.cfg.SlowMigration.BacklogHardBytes > 0 && h.end > acked && h.end-acked > s.runtime.cfg.SlowMigration.BacklogHardBytes {
						// 硬熔断仅在收到新 FenceAck（证明 Worker 仍存活）时检查，绝不抢杀 SIGSTOP 会话。
						if s.runtime.slow != nil && s.runtime.cfg.SlowMigration.Enabled {
							if permit := s.runtime.slow.tryAcquirePermit(trackID, current.lease.Worker().ID, "slow_prefuse", slowAttempts, lastSlowAt, now); permit != nil {
								startSlowMigration(permit, now)
								continue
							}
						}
						if s.runtime.slow != nil {
							s.runtime.slow.recordEvent(SlowMigrationEvent{
								At:         now,
								Kind:       "backlog_hard_fuse",
								SessionID:  trackID,
								Reason:     "audio_backlog_exceeded",
								FromWorker: current.lease.Worker().ID,
							})
						}
						s.runtime.event("backlog_hard_fuse")
						s.terminal = ErrAudioBacklogExceeded
						return
					}
					continue
				}
				if r.InputAnchor != nil && r.InputAnchor.Origin == asrv1.ResultInputAnchor_INPUT_END && !closing {
					s.terminal = errReplayProtocol
					return
				}
				key, _, err := h.signature(r)
				if err != nil {
					s.terminal = err
					return
				}
				if key.segment == seenSeg+1 && seenFinal {
					seenSeg++
					seenRevision = 0
					seenFinal = false
				}
				if key.segment != seenSeg || key.revision != seenRevision+1 || seenFinal || r.InputAnchor.EndOffset < seenEnd {
					s.terminal = ErrReplayMismatch
					return
				}
				seenRevision = key.revision
				seenEnd = r.InputAnchor.EndOffset
				seenFinal = r.IsFinal
				duplicate, err := h.check(r)
				if err != nil {
					s.terminal = err
					return
				}
				if duplicate {
					continue
				}
				if pending != nil {
					s.terminal = errReplayProtocol
					return
				}
				pending = r
				pendingRecvAt = event.recvAt
				offered = false
			}
		}
	}
}
func lastCommittedAt(ledger map[replayKey]replaySignature, end uint64) (replayKey, bool) {
	var last replayKey
	ok := false
	for k, s := range ledger {
		if s.origin != asrv1.ResultInputAnchor_INPUT_END && s.end <= end && (!ok || k.segment > last.segment || k.segment == last.segment && k.revision > last.revision) {
			last = k
			ok = true
		}
	}
	return last, ok
}
