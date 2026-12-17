package gateway

import (
	"bytes"
	"context"
	"errors"
	"io"
	"time"

	"github.com/secacy/tide-artisan/internal/streamtrace"
	"github.com/secacy/tide-artisan/internal/workerpool"
	asrv1 "github.com/secacy/tide-artisan/proto/tide/asr/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type slowTrackerSnapshot struct {
	published    bool
	workerID     string
	unacked      uint64
	eligible     bool
	slowAttempts int
	lastSlowAt   time.Time
}

// failoverActor 是 failoverStream 的单写者状态机，集中管理 attempt、重放历史、Fence 与慢迁移状态。
type failoverActor struct {
	s      *failoverStream
	ctx    context.Context
	cancel context.CancelFunc
	nowFn  func() time.Time

	h        replayHistory
	events   chan attemptEvent
	attempts []*replayAttempt
	current  *replayAttempt
	number   uint64
	excluded map[string]bool

	cursor, acked, target uint64
	pending               *asrv1.StreamingRecognizeResponse
	pendingRecvAt         time.Time
	offered               bool
	deferredFailure       error

	ready, writing, closed, closing, ended, readEOF bool
	nextFence                                       uint64
	awaiting                                        *asrv1.ReplayFence
	readyDeadline, fenceDeadline, lastFence         time.Time
	migrationDeadline, terminalDeadline             time.Time

	migrating, token bool
	releaseCatchUp   func()
	slowPermit       *slowMigrationPermit
	backlogArmed     bool
	slowAttempts     int
	lastSlowAt       time.Time
	lastPreFuseTry   time.Time
	trackID          uint64
	lastTracked      slowTrackerSnapshot

	replacement  int
	seenSeg      uint64
	seenRevision uint64
	seenEnd      uint64
	seenFinal    bool
}

func (s *failoverStream) run() {
	ctx, cancel := context.WithCancel(s.ctx)
	a := &failoverActor{
		s:            s,
		ctx:          ctx,
		cancel:       cancel,
		nowFn:        time.Now,
		h:            replayHistory{runtime: s.runtime},
		events:       make(chan attemptEvent, 8),
		excluded:     map[string]bool{},
		backlogArmed: true,
	}
	if s.runtime.slow != nil {
		a.trackID = s.runtime.slow.register(s)
	}
	a.run()
}

func (a *failoverActor) run() {
	defer a.cleanup()

	a.startAttempt(a.s.initial)

	tick := time.NewTicker(min(failoverTickMaxInterval, a.s.runtime.cfg.FenceInterval))
	defer tick.Stop()

	for {
		a.releaseRetired()
		a.trimHistory()

		now := a.nowFn()
		a.syncSlowTracker()

		if a.ctx.Err() != nil {
			a.s.terminal = context.Cause(a.s.ctx)
			return
		}
		if a.maybeTriggerPreFuse(now) {
			continue
		}
		if cont, term := a.checkDeadlines(now); term {
			return
		} else if cont {
			continue
		}

		poolWake, budgetWake, term := a.ensureReplacementAttempt()
		if term {
			return
		}
		if a.maybeDispatchJob(now) {
			return
		}
		if a.checkNormalEOF() {
			return
		}

		var offer chan<- timedWorkerResponse
		if a.pending != nil && !a.offered {
			offer = a.s.output
		}
		var incoming <-chan attemptEvent = a.events
		if a.pending != nil {
			incoming = nil
		}

		select {
		case <-a.ctx.Done():
			a.s.terminal = context.Cause(a.s.ctx)
			return
		case <-tick.C:
		case <-poolWake:
		case <-budgetWake:
		case offer <- timedWorkerResponse{response: a.pending, recvAt: a.pendingRecvAt}:
			a.offered = true
		case c := <-a.s.commands:
			if a.handleCommand(c, now) {
				return
			}
		case event := <-incoming:
			if a.handleAttemptEvent(event, now) {
				return
			}
		}
	}
}

func (a *failoverActor) cleanup() {
	a.cancel()
	for _, att := range a.attempts {
		att.cancel(a.s.terminal)
	}
	for _, att := range a.attempts {
		<-att.done
		att.lease.Release()
	}
	a.endCatchUp()
	a.releaseSlow("migration_ended")
	if a.s.runtime.slow != nil && a.trackID != 0 {
		a.s.runtime.slow.unregister(a.trackID)
	}
	if a.token {
		a.s.runtime.budget.releaseMigration()
	}
	a.h.close()
	close(a.s.done)
}

func (a *failoverActor) endCatchUp() {
	if a.releaseCatchUp != nil {
		a.releaseCatchUp()
		a.releaseCatchUp = nil
	}
}

func (a *failoverActor) releaseSlow(kind string) {
	if a.slowPermit != nil {
		a.slowPermit.releaseProgress(kind)
		a.slowPermit = nil
	}
}

// releaseRetired 释放已退出且不再是当前活跃流的 attempt 物理 Lease，并将其从列表裁剪，
// 避免重复 Release 与切片增长；当前活跃 attempt 保留至事件消费完毕或 cleanup。
func (a *failoverActor) releaseRetired() {
	if len(a.attempts) == 0 {
		return
	}
	kept := a.attempts[:0]
	for _, att := range a.attempts {
		if att == a.current {
			kept = append(kept, att)
			continue
		}
		select {
		case <-att.done:
			att.lease.Release()
		default:
			kept = append(kept, att)
		}
	}
	clear(a.attempts[len(kept):])
	a.attempts = kept
}

func (a *failoverActor) allIdle() bool {
	for _, att := range a.attempts {
		if att == a.current {
			if a.writing {
				return false
			}
			continue
		}
		select {
		case <-att.done:
		default:
			return false
		}
	}
	return true
}

func (a *failoverActor) trimHistory() {
	if !a.allIdle() {
		return
	}
	pin := a.h.end
	if a.current != nil {
		pin = (a.seenSeg - 1) * a.s.runtime.cfg.SegmentBytes
		if a.seenFinal {
			pin = min(a.seenSeg*a.s.runtime.cfg.SegmentBytes, a.h.end)
		}
		pin = min(pin, a.cursor)
	}
	a.h.trim(pin)
}

// syncSlowTracker 仅在跟踪状态实际变化时更新全局控制器，避免 50ms ticker 无条件争抢全局互斥锁。
func (a *failoverActor) syncSlowTracker() {
	if a.s.runtime.slow == nil || a.trackID == 0 {
		return
	}
	wid := ""
	if a.current != nil {
		wid = a.current.lease.Worker().ID
	}
	var unacked uint64
	if a.h.end > a.acked {
		unacked = a.h.end - a.acked
	}
	eligible := a.current != nil && a.ready && !a.migrating && !a.ended && !a.closing && a.pending == nil
	next := slowTrackerSnapshot{
		published:    true,
		workerID:     wid,
		unacked:      unacked,
		eligible:     eligible,
		slowAttempts: a.slowAttempts,
		lastSlowAt:   a.lastSlowAt,
	}
	if next == a.lastTracked {
		return
	}
	a.lastTracked = next
	a.s.runtime.slow.updateStream(a.trackID, wid, unacked, eligible, a.slowAttempts, a.lastSlowAt)
}

func (a *failoverActor) startAttempt(lease *workerpool.WorkerLease) {
	a.number++
	if a.number > 1 {
		a.h.onFailover()
	}
	actx, acancel := context.WithCancelCause(streamtrace.WithIdentity(a.ctx, 0, a.number))
	a.current = &replayAttempt{
		id:     a.number,
		base:   a.h.start,
		lease:  lease,
		ctx:    actx,
		cancel: acancel,
		jobs:   make(chan attemptJob, 1),
		done:   make(chan struct{}),
	}
	if a.migrating && a.slowPermit == nil {
		a.endCatchUp()
		a.releaseCatchUp = a.s.runtime.pool.BeginCatchingUp(lease.Worker().ID)
	}
	streamtrace.Emit(actx, streamtrace.Event{Kind: "replay.selected", WorkerID: lease.Worker().ID, Offset: a.h.start})
	a.attempts = append(a.attempts, a.current)
	a.cursor = a.h.start
	a.acked = a.cursor
	a.target = a.h.queuedEnd
	a.ready = false
	a.writing = true
	a.closed = false
	a.closing = false
	a.readEOF = false
	a.awaiting = nil
	a.fenceDeadline = time.Time{}
	a.readyDeadline = a.nowFn().Add(a.s.runtime.cfg.ReadyTimeout)
	a.seenSeg = a.h.start/a.s.runtime.cfg.SegmentBytes + 1
	a.seenRevision = 0
	a.seenEnd = a.h.start
	a.terminalDeadline = time.Time{}
	a.seenFinal = false
	a.current.jobs <- attemptJob{
		kind: attemptJobStart,
		request: &asrv1.StreamingRecognizeRequest{
			Start: &asrv1.ReplayStart{
				Profile:      a.s.runtime.cfg.Profile,
				BaseOffset:   a.h.start,
				SegmentBytes: a.s.runtime.cfg.SegmentBytes,
			},
		},
	}
	go a.current.run(a.ctx, a.events, a.s.sendTimeout, a.s.runtime.metrics, a.s.runtime.latency)
}

// startSlowMigration 切出当前慢节点（不 Quarantine），立即用预占好的健康目标启动新 attempt。
func (a *failoverActor) startSlowMigration(permit *slowMigrationPermit, now time.Time) {
	a.slowAttempts++
	a.lastSlowAt = now
	a.slowPermit = permit
	a.migrating = true
	a.backlogArmed = false
	if a.migrationDeadline.IsZero() {
		a.migrationDeadline = now.Add(a.s.runtime.cfg.MigrationTimeout)
	}
	a.s.runtime.stats.started.Add(1)
	a.s.runtime.stats.attempts.Add(1)
	if a.current != nil {
		streamtrace.Emit(a.current.ctx, streamtrace.Event{Kind: "replay.detected", Reason: permit.reason, WorkerID: a.current.lease.Worker().ID})
		a.endCatchUp()
		a.current.cancel(errSlowMigrationSwitch)
		a.current = nil
	}
	a.ready = false
	a.writing = false
	a.awaiting = nil
	a.readyDeadline = time.Time{}
	a.fenceDeadline = time.Time{}
	a.startAttempt(permit.takeLease())
}

func (a *failoverActor) handleFailure(err error) bool {
	if !retryableReplay(err) && !(status.Code(err) == codes.ResourceExhausted && !a.ready) {
		a.s.terminal = err
		return false
	}
	if a.pending != nil {
		a.deferredFailure = err
		return true
	}
	if a.current != nil {
		reason := "rpc_failure"
		if errors.Is(err, errFenceTimeout) {
			reason = "execution_fence_timeout"
			if !a.ready {
				reason = "ready_timeout"
			} else if a.closing && !a.readEOF {
				reason = "terminal_timeout"
			}
		} else if errors.Is(err, ErrWorkerSendTimeout) {
			reason = "send_timeout"
		} else if status.Code(err) == codes.ResourceExhausted {
			reason = "busy"
		}
		streamtrace.Emit(a.current.ctx, streamtrace.Event{Kind: "replay.detected", Reason: reason, WorkerID: a.current.lease.Worker().ID, Failed: true})
	}
	if a.migrationDeadline.IsZero() {
		a.migrationDeadline = a.nowFn().Add(a.s.runtime.cfg.MigrationTimeout)
		a.s.runtime.stats.started.Add(1)
		a.s.runtime.event("started")
	}
	if a.current != nil {
		a.excluded[a.current.lease.Worker().ID] = true
		if status.Code(err) != codes.ResourceExhausted {
			a.s.runtime.pool.Quarantine(a.current.lease.Worker().ID)
		}
		a.endCatchUp()
		a.releaseSlow("migration_failed")
		a.current.cancel(err)
		a.current = nil
	}
	a.ready = false
	a.writing = false
	a.awaiting = nil
	a.readyDeadline = time.Time{}
	a.fenceDeadline = time.Time{}
	a.migrating = true
	a.backlogArmed = false
	return true
}

// maybeTriggerPreFuse 是触发源 B：会话级未确认积压达到软水位时尝试前置慢迁移；失败则留原流继续。
func (a *failoverActor) maybeTriggerPreFuse(now time.Time) bool {
	cfg := a.s.runtime.cfg.SlowMigration
	if a.s.runtime.slow == nil || !cfg.Enabled || cfg.BacklogSoftBytes == 0 ||
		!a.backlogArmed || a.migrating || a.ended || a.closing || a.pending != nil || a.current == nil || !a.ready ||
		a.h.end <= a.acked || a.h.end-a.acked < cfg.BacklogSoftBytes ||
		now.Sub(a.lastPreFuseTry) < slowPreFuseRetryInterval {
		return false
	}
	a.lastPreFuseTry = now
	if permit := a.s.runtime.slow.tryAcquirePermit(a.trackID, a.current.lease.Worker().ID, "slow_prefuse", a.slowAttempts, a.lastSlowAt, now); permit != nil {
		a.startSlowMigration(permit, now)
		return true
	}
	return false
}

func (a *failoverActor) checkDeadlines(now time.Time) (continueLoop, terminate bool) {
	if !a.migrationDeadline.IsZero() && !now.Before(a.migrationDeadline) {
		a.s.terminal = ErrMigrationExpired
		return false, true
	}
	if a.deferredFailure != nil && a.pending == nil {
		err := a.deferredFailure
		a.deferredFailure = nil
		if !a.handleFailure(err) {
			return false, true
		}
		return true, false
	}
	// Pending offers serialize result commit before any attempt replacement.
	if a.pending == nil && a.current != nil {
		if (!a.ready && !now.Before(a.readyDeadline)) ||
			(a.closing && !a.readEOF && !now.Before(a.terminalDeadline)) ||
			(a.awaiting != nil && !now.Before(a.fenceDeadline)) {
			if !a.handleFailure(errFenceTimeout) {
				return false, true
			}
			return true, false
		}
	}
	return false, false
}

// ensureReplacementAttempt 仅在失去物理流且等待迁移名额/目标空槽时才订阅全局唤醒通道，
// 避免稳态流在 selectgo 上争抢全局 hchan.lock。
func (a *failoverActor) ensureReplacementAttempt() (poolWake, budgetWake <-chan struct{}, terminate bool) {
	if a.current != nil || a.pending != nil {
		return nil, nil, false
	}
	if a.replacement >= a.s.runtime.cfg.MaxAttempts {
		a.s.terminal = ErrMigrationExpired
		return nil, nil, true
	}
	if !a.token {
		budgetWake = a.s.runtime.budget.wake()
		a.token = a.s.runtime.budget.tryMigration()
		if a.token {
			budgetWake = nil
		}
	}
	if a.token {
		poolWake = a.s.runtime.pool.Changed()
		lease, e := a.s.runtime.pool.TryAcquireExcluding(a.excluded)
		if e == nil {
			poolWake = nil
			a.replacement++
			a.s.runtime.stats.attempts.Add(1)
			a.s.runtime.event("attempt")
			a.startAttempt(lease)
		} else if !errors.Is(e, workerpool.ErrNoWorkerCapacity) {
			a.s.terminal = e
			return nil, nil, true
		}
	}
	return poolWake, budgetWake, false
}

// maybeDispatchJob 在无在途写时派发下一条 Fence / Audio / CloseSend；周期 Fence 优先于音频。
func (a *failoverActor) maybeDispatchJob(now time.Time) bool {
	if a.current == nil || !a.ready || a.writing || a.pending != nil || a.closed {
		return false
	}
	send := func(job attemptJob) {
		a.writing = true
		a.current.jobs <- job
	}
	if a.awaiting == nil && (a.migrating && a.cursor >= a.target && a.cursor > a.acked || now.Sub(a.lastFence) >= a.s.runtime.cfg.FenceInterval || a.ended && a.cursor == a.h.queuedEnd && a.acked < a.cursor) {
		a.nextFence++
		a.awaiting = &asrv1.ReplayFence{Id: a.nextFence, EndOffset: a.cursor}
		a.fenceDeadline = now.Add(a.s.runtime.cfg.FenceTimeout)
		send(attemptJob{kind: attemptJobFence, request: &asrv1.StreamingRecognizeRequest{Fence: a.awaiting}})
		return false
	}
	if a.cursor < a.h.queuedEnd && (a.awaiting == nil || !a.migrating) {
		f, ok := a.h.frame(a.cursor)
		if !ok || a.cursor+uint64(len(f.data)) > a.h.queuedEnd {
			a.s.terminal = errReplayProtocol
			return true
		}
		var recvAt time.Time
		if !a.migrating {
			recvAt = f.receivedAt
		}
		send(attemptJob{
			kind:       attemptJobAudio,
			end:        a.cursor + uint64(len(f.data)),
			receivedAt: recvAt,
			request:    &asrv1.StreamingRecognizeRequest{Data: f.data},
		})
		return false
	}
	if a.ended && a.cursor == a.h.queuedEnd && a.awaiting == nil && a.acked == a.cursor {
		a.closing = true
		a.terminalDeadline = now.Add(a.s.runtime.cfg.FenceTimeout)
		send(attemptJob{kind: attemptJobClose})
	}
	return false
}

func (a *failoverActor) checkNormalEOF() bool {
	if a.current == nil || !a.readEOF || !a.closed || a.pending != nil {
		return false
	}
	if a.h.end == 0 {
		a.s.terminal = ErrReplayMismatch
		return true
	}
	lastSeg := (a.h.end-1)/a.s.runtime.cfg.SegmentBytes + 1
	if a.h.finalEnd != a.h.end || a.h.committedFinalSeg != lastSeg || a.seenSeg != lastSeg || a.seenEnd != a.h.end || !a.seenFinal {
		a.s.terminal = ErrReplayMismatch
		return true
	}
	a.s.terminal = nil
	return true
}

func (a *failoverActor) handleCommand(c replayCommand, now time.Time) bool {
	var err error
	switch c.kind {
	case replayCmdReserve:
		if c.owned {
			err = a.h.reserveOwnedAt(c.offset, c.data, c.receivedAt)
		} else {
			err = a.h.reserveAt(c.offset, c.data, c.receivedAt)
		}
	case replayCmdAdmit:
		err = a.h.admit()
	case replayCmdDiscard:
		a.h.discard()
	case replayCmdQueue:
		f, ok := a.h.frame(a.h.queuedEnd)
		if a.ended || !ok || len(c.data) != len(f.data) || !bytes.Equal(c.data, f.data) {
			err = errReplayProtocol
		} else {
			a.h.queuedEnd += uint64(len(c.data))
		}
	case replayCmdEnd:
		if a.h.queuedEnd == 0 || a.h.queuedEnd != a.h.end {
			err = errReplayProtocol
		} else {
			a.ended = true
		}
	case replayCmdCommit:
		if a.pending == nil || !a.offered || a.pending.SegmentId != c.segment || a.pending.Revision != c.revision {
			err = errReplayProtocol
		} else {
			err = a.h.commit(a.pending)
			a.pending = nil
			a.offered = false
		}
	case replayCmdSlowMigrate:
		// 节点级慢排空控制器投递的预占许可：若此时会话已不满足条件则拒绝，不终止原会话。
		if c.permit == nil || a.current == nil || !a.ready || a.migrating || a.ended || a.closing || a.pending != nil ||
			a.current.lease.Worker().ID != c.permit.fromWorker ||
			a.slowAttempts >= a.s.runtime.cfg.SlowMigration.MaxSlowAttempts ||
			(!a.lastSlowAt.IsZero() && now.Sub(a.lastSlowAt) < a.s.runtime.cfg.SlowMigration.SessionCooldown) {
			err = errSlowMigrationSwitch
		} else {
			a.startSlowMigration(c.permit, now)
		}
	default:
		err = errReplayProtocol
	}
	c.reply <- err
	if err != nil && c.kind != replayCmdReserve && c.kind != replayCmdSlowMigrate {
		a.s.terminal = err
		return true
	}
	return false
}

func (a *failoverActor) handleAttemptEvent(event attemptEvent, now time.Time) bool {
	if event.kind == attemptEventRetired {
		return false
	}
	if a.current == nil || event.id != a.current.id {
		a.s.runtime.stats.stale.Add(1)
		a.s.runtime.event("stale_event")
		return false
	} // stale errors/ACK/results cannot mutate state.

	switch event.kind {
	case attemptEventWrite:
		a.writing = false
		if event.err != nil {
			return !a.handleFailure(event.err)
		}
		switch event.job.kind {
		case attemptJobAudio:
			a.cursor = event.job.end
		case attemptJobClose:
			a.closed = true
		}
		return false

	case attemptEventTerminal:
		if event.err == io.EOF && a.ended && a.closing {
			a.readEOF = true
			return false
		}
		return !a.handleFailure(event.err)

	case attemptEventResponse:
		return a.handleAttemptResponse(event.response, event.recvAt, now)

	default:
		a.s.terminal = errReplayProtocol
		return true
	}
}

func (a *failoverActor) handleAttemptResponse(r *asrv1.StreamingRecognizeResponse, recvAt, now time.Time) bool {
	if r == nil {
		a.s.terminal = errReplayProtocol
		return true
	}
	if r.Ready != nil {
		return a.handleReadyResponse(r)
	}
	if !a.ready {
		a.s.terminal = errReplayProtocol
		return true
	}
	// 仅在 Active（!migrating）期间上报耗时，避免追赶重放样本污染目标 EWMA。
	if !a.migrating && r.Timing != nil {
		if r.Timing.DecodeCount > 0 {
			a.s.runtime.pool.ObserveDecodeTiming(a.current.lease.Worker().ID, now, r.Timing.DecodeCount, r.Timing.DecodeSumTotalUs, r.Timing.DecodeMaxTotalUs)
		} else if r.FenceAck != nil {
			a.s.runtime.pool.ObserveFenceWait(a.current.lease.Worker().ID, now, r.Timing.FenceQueueWaitUs)
		}
	}
	if r.FenceAck != nil {
		return a.handleFenceAck(r, now)
	}
	if r.InputAnchor != nil && r.InputAnchor.Origin == asrv1.ResultInputAnchor_INPUT_END && !a.closing {
		a.s.terminal = errReplayProtocol
		return true
	}
	meta, err := a.h.validate(r)
	if err != nil {
		a.s.terminal = err
		return true
	}
	if meta.segment == a.seenSeg+1 && a.seenFinal {
		a.seenSeg++
		a.seenRevision = 0
		a.seenFinal = false
	}
	// 单条 attempt 内校验段号连续、revision 递增与偏移单调。
	if meta.segment != a.seenSeg || r.Revision != a.seenRevision+1 || a.seenFinal || meta.end < a.seenEnd {
		a.s.terminal = ErrReplayMismatch
		return true
	}
	a.seenRevision = r.Revision
	a.seenEnd = meta.end
	a.seenFinal = meta.isFinal
	suppress, err := a.h.shouldSuppress(meta)
	if err != nil {
		a.s.terminal = err
		return true
	}
	if suppress {
		return false
	}
	if a.pending != nil {
		a.s.terminal = errReplayProtocol
		return true
	}
	a.pending = r
	a.pendingRecvAt = recvAt
	a.offered = false
	return false
}

func (a *failoverActor) handleReadyResponse(r *asrv1.StreamingRecognizeResponse) bool {
	rd := r.Ready
	cfg := a.s.runtime.cfg
	if a.ready || rd.Profile != cfg.Profile || rd.BaseOffset != a.current.base || rd.SegmentBytes != cfg.SegmentBytes || rd.MaxAudioBytes != cfg.MaxAudioBytes || rd.MaxChunkBytes != replayMaxChunkBytes ||
		r.FenceAck != nil || r.Timing != nil || r.SegmentId != "" || r.Text != "" || r.IsFinal || r.Revision != 0 || r.InputAnchor != nil || r.Progress != nil {
		a.s.terminal = errReplayProtocol
		return true
	}
	streamtrace.Emit(a.current.ctx, streamtrace.Event{Kind: "replay.ready", WorkerID: a.current.lease.Worker().ID, Offset: a.current.base})
	a.ready = true
	a.readyDeadline = time.Time{}
	a.lastFence = time.Time{}
	return false
}

func (a *failoverActor) handleFenceAck(r *asrv1.StreamingRecognizeResponse, now time.Time) bool {
	f := r.FenceAck
	if a.awaiting == nil || f.Id != a.awaiting.Id || f.EndOffset != a.awaiting.EndOffset || r.SegmentId != "" || r.Text != "" || r.IsFinal || r.Progress != nil || r.InputAnchor != nil || r.Revision != 0 {
		a.s.terminal = errReplayProtocol
		return true
	}
	a.acked = f.EndOffset
	a.awaiting = nil
	a.fenceDeadline = time.Time{}
	a.lastFence = now
	if a.migrating {
		if a.h.caughtUp(a.acked) {
			a.migrating = false
			a.migrationDeadline = time.Time{}
			a.endCatchUp()
			if a.slowPermit != nil {
				a.releaseSlow("migration_caught_up")
				a.s.runtime.event("slow_caught_up")
			}
			streamtrace.Emit(a.current.ctx, streamtrace.Event{Kind: "replay.caught_up", WorkerID: a.current.lease.Worker().ID, Offset: a.acked})
			a.s.runtime.stats.caughtUp.Add(1)
			a.s.runtime.event("caught_up")
			if a.token {
				a.s.runtime.budget.releaseMigration()
				a.token = false
			}
		} else {
			a.target = a.h.queuedEnd
		}
		return false
	}
	if !a.backlogArmed {
		// 迁移恢复后收到首条 Active FenceAck，重新武装积压水位判定。
		a.backlogArmed = true
		return false
	}
	if !a.ended && !a.closing && a.pending == nil && a.s.runtime.cfg.SlowMigration.BacklogHardBytes > 0 && a.h.end > a.acked && a.h.end-a.acked > a.s.runtime.cfg.SlowMigration.BacklogHardBytes {
		// 硬熔断仅在收到新 FenceAck（证明 Worker 仍存活）时检查，绝不抢杀 SIGSTOP 会话。
		if a.s.runtime.slow != nil && a.s.runtime.cfg.SlowMigration.Enabled {
			if permit := a.s.runtime.slow.tryAcquirePermit(a.trackID, a.current.lease.Worker().ID, "slow_prefuse", a.slowAttempts, a.lastSlowAt, now); permit != nil {
				a.startSlowMigration(permit, now)
				return false
			}
		}
		if a.s.runtime.slow != nil {
			a.s.runtime.slow.recordEvent(SlowMigrationEvent{
				At:         now,
				Kind:       "backlog_hard_fuse",
				SessionID:  a.trackID,
				Reason:     "audio_backlog_exceeded",
				FromWorker: a.current.lease.Worker().ID,
			})
		}
		a.s.runtime.event("backlog_hard_fuse")
		a.s.terminal = ErrAudioBacklogExceeded
		return true
	}
	return false
}
