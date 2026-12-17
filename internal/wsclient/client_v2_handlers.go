package wsclient

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/coder/websocket"
	"github.com/secacy/tide-artisan/internal/audio"
	"github.com/secacy/tide-artisan/internal/wsprotocol"
)

// v2SourceCapture 管理本场独占的音频源与唯一采集 goroutine。
type v2SourceCapture struct {
	source  io.ReadCloser
	tasks   sync.WaitGroup
	started bool
	input   <-chan v2SourceEvent // EOF 后置 nil，不重新启动采集。
}

func (s *v2SourceCapture) start(ctx context.Context, client *V2Client) {
	if s.started {
		return
	}
	events := make(chan v2SourceEvent, 1)
	s.started = true
	s.input = events
	s.tasks.Go(func() { client.collectV2Audio(ctx, s.source, events) })
}

func (s *v2SourceCapture) close() error {
	if err := s.source.Close(); err != nil {
		return fmt.Errorf("close v2 source: %w", err)
	}
	return nil
}

func (s *v2SourceCapture) wait() {
	s.tasks.Wait()
}

// startCapture 在第一次合法 ready 后调用一次；重连不更改源或采集时间轴。
func (r *v2ClientRun) startCapture() {
	r.capture.start(r.ctx, r.client)
}

// checkBudget 在 select 前及事件提交前复核绝对期限，拒绝迟到 ready/completed。
func (r *v2ClientRun) checkBudget() error {
	if err := r.ctx.Err(); err != nil {
		return err
	}
	now := time.Now()
	if r.phase == v2Cancelling {
		if !now.Before(r.cancellation.deadline) {
			return context.DeadlineExceeded
		}
		return nil // 不再等待原完成/恢复期限。
	}
	if !r.deadlines.final.IsZero() && !now.Before(r.deadlines.final) {
		return fmt.Errorf("write v2 completed ack: %w", context.DeadlineExceeded)
	}
	if !r.state.completed && !r.deadlines.completion.IsZero() && !now.Before(r.deadlines.completion) {
		return fmt.Errorf("wait v2 completed: %w", context.DeadlineExceeded)
	}
	if !r.recovery.deadline.IsZero() && !now.Before(r.recovery.deadline) {
		return errors.Join(ErrV2RecoveryExhausted, context.DeadlineExceeded, r.recovery.lastErr)
	}
	return nil
}

// recover 在明确的连接/握手失败处调用；源、回调及状态错误直接终止。
func (r *v2ClientRun) recover(failure v2AttemptFailure) error {
	if err := r.checkBudget(); err != nil {
		return err
	}
	cfg := r.client.cfg.Resume
	if cfg == nil || r.state.generation == 0 || r.state.completed || !retryableV2Failure(failure) {
		return failure.err
	}
	r.recovery.lastErr = failure.err
	if !r.resumeAttemptAllowed(time.Now()) {
		return errors.Join(ErrV2RecoveryExhausted, failure.err)
	}
	if r.recovery.deadline.IsZero() {
		r.recovery.deadline = time.Now().Add(cfg.Window)
		r.recovery.failures = 0
	}
	if r.current != nil {
		r.state.detach(r.current.generation)
		r.current.beginClose()
		r.phase = v2Closing
	} else {
		r.recovery.failures++
		r.recovery.backoffUntil = time.Now().Add(r.resumeBackoffDelay(r.recovery.failures))
		r.phase = v2Backoff
	}
	return nil
}

// dispatch 只在活动连接空闲时产生一个授权/副本，保持 ACK 与音频交替。
func (r *v2ClientRun) dispatch() error {
	a, s := r.current, r.state
	if a == nil || a.writerBusy || (r.phase != v2Streaming && r.phase != v2Finishing && r.phase != v2Cancelling) {
		return nil
	}
	var job v2WriteJob
	if r.phase == v2Cancelling {
		if r.cancellation.dispatched {
			return nil
		}
		r.cancellation.dispatched = true
		job = v2WriteJob{kind: v2WriteCancel, deadline: r.cancellation.deadline}
	} else if s.completed {
		job = v2WriteJob{kind: v2WriteCompletedAck, offset: s.audio.nextOffset, seq: s.appliedSeq}
	} else if offset, ok, err := s.authorizeEnd(a.generation); err != nil {
		return err
	} else if ok {
		job = v2WriteJob{kind: v2WriteEnd, offset: offset}
		if r.deadlines.completion.IsZero() {
			r.deadlines.completion = time.Now().Add(r.client.cfg.CompletionTimeout)
		}
	} else if s.appliedSeq > a.lastResultAckWritten && (a.lastWriteKind != v2WriteResultAck || s.sendOffset == s.audio.nextOffset) {
		job = v2WriteJob{kind: v2WriteResultAck, seq: s.appliedSeq}
	} else if chunk, ok, err := s.authorizeAudio(a.generation); err != nil {
		return err
	} else if ok {
		job = v2WriteJob{kind: v2WriteAudio, offset: chunk.offset, data: chunk.data}
	}
	if job.kind != 0 {
		a.writerBusy = true
		a.lastWriteKind = job.kind
		a.writeJobs <- job
	}
	return nil
}

// acceptSource 全阶段持续接管新音频；预算满明确失败，EOF 只封口。
func (r *v2ClientRun) acceptSource(event v2SourceEvent) error {
	if event.err != nil {
		return fmt.Errorf("read v2 audio: %w", event.err)
	}
	if len(event.data)%audio.BytesDepth != 0 {
		return errors.New("v2 audio must align to PCM samples")
	}
	if len(event.data) > 0 {
		r.observer.observeSourceEpoch(event.plannedAt)
		if _, err := r.state.appendAudio(event.data); err != nil {
			return err
		}
	}
	if event.eof {
		r.state.sealInput()
		r.capture.input = nil
	}
	return nil
}

// acceptRead 绑定当前连接，成功应用后才提交；回调错误不进入恢复。
func (r *v2ClientRun) acceptRead(event v2ReadEvent) error {
	if event.err != nil {
		if r.phase == v2Cancelling {
			return event.err // 主动取消不自动恢复。
		}
		err := event.err
		if status := websocket.CloseStatus(err); status == websocket.StatusNormalClosure || status == websocket.StatusGoingAway {
			err = errors.Join(ErrV2Incomplete, err)
		}
		return r.recover(v2AttemptFailure{kind: v2AttemptTransport, err: fmt.Errorf("read v2 stream: %w", err)})
	}
	msg, err := wsprotocol.DecodeV2ServerMessage(event.data)
	if err != nil {
		return err
	}
	generation := r.current.generation
	if msg.Type == wsprotocol.MessageTypeFailed {
		if msg.Failed.Generation != generation || r.state.completed {
			return errV2ClientProtocol
		}
		return &V2SessionError{Code: msg.Failed.Code}
	}
	if r.phase == v2Cancelling {
		return r.acceptReadWhileCancelling(generation, msg)
	}
	switch msg.Type {
	case wsprotocol.MessageTypeAudioAck:
		_, err = r.state.acceptAudioAck(generation, msg.AudioAck)
		return err
	case wsprotocol.MessageTypeResult:
		return r.applyResult(generation, msg.Result, event.receivedAt)
	case wsprotocol.MessageTypeCompleted:
		if _, err := r.state.acceptCompleted(generation, msg.Completed); err != nil {
			return err
		}
		r.observer.observeCompleted(event.receivedAt, r.client.cfg.ObserveTimings)
		r.deadlines.final = time.Now().Add(r.client.cfg.WriteTimeout)
		r.phase = v2Finishing
		return nil
	default:
		return errV2ClientProtocol
	}
}

func (r *v2ClientRun) acceptReadWhileCancelling(generation uint64, msg wsprotocol.V2ServerMessage) error {
	switch msg.Type {
	case wsprotocol.MessageTypeCancelled:
		if !r.cancellation.dispatched || msg.Cancelled.Generation != generation {
			return errV2ClientProtocol
		}
		r.cancellation.confirmed = true
		return nil
	case wsprotocol.MessageTypeResult, wsprotocol.MessageTypeAudioAck, wsprotocol.MessageTypeCompleted:
		return nil // 取消前在途消息不再应用，也不改写成正常完成。
	default:
		return errV2ClientProtocol
	}
}

func (r *v2ClientRun) applyResult(generation uint64, res wsprotocol.SequencedResultMessage, receivedAt time.Time) error {
	apply, err := r.state.checkResult(generation, res)
	if err != nil || !apply {
		return err
	}
	// 先复制诊断值，业务回调可能修改传入消息的可选指针。
	r.observer.observeResult(res, receivedAt)
	deadline := earlierV2(time.Now().Add(r.client.cfg.ApplyTimeout), r.deadlines.completion)
	applyCtx, cancel := context.WithDeadline(r.ctx, deadline)
	if r.onResult != nil {
		err = r.onResult(applyCtx, res, receivedAt)
	}
	if cause := applyCtx.Err(); cause != nil {
		err = errors.Join(err, cause)
	}
	cancel()
	if err != nil {
		return fmt.Errorf("apply v2 result: %w", err)
	}
	if err := r.state.commitApplied(generation, res.Seq); err != nil {
		return err
	}
	r.observer.observeFirstText(res.Text, receivedAt, r.client.cfg.ObserveTimings)
	return nil
}
