package gateway

import (
	"context"
	"errors"
	"time"
)

// requireAttachedWorker 统一校验当前命令需要已附着的活跃连接代次与可用 Worker。
func (c *sessionCoordinator) requireAttachedWorker(generation uint64) error {
	if c.worker == nil {
		return errSessionWorkerUnavailable
	}
	if c.session.resume.phase != resumeAttached {
		return errSessionNotAttached
	}
	if generation != c.session.resume.generation {
		return errSessionGenerationMismatch
	}
	return nil
}

// handleCommand 分派一条已从 s.commands 取得的内部控制命令，确保每条命令都有唯一回复。
// done=true 表示协调循环应立即以 terminalErr 退出。
func (c *sessionCoordinator) handleCommand(cmd sessionControlCommand) (bool, error) {
	if err := c.stopCause(); err != nil {
		cmd.reply <- sessionControlResult{err: errResumeClosed}
		return true, err
	}
	if err := cmd.ctx.Err(); err != nil {
		cmd.reply <- sessionControlResult{err: err}
		return false, nil
	}

	switch cmd.kind {
	case controlResume:
		return c.handleResume(cmd)
	case controlResumeConnection:
		return c.handleResumeConnection(cmd)
	case controlConnectionReady:
		return c.handleConnectionReady(cmd)
	case controlDetach:
		detached := c.detachGeneration(cmd.generation, context.Canceled)
		cmd.reply <- sessionControlResult{detached: detached}
		return false, nil
	case controlClose:
		c.session.resume.close()
		cmd.reply <- sessionControlResult{}
		return true, nil
	case controlCancel:
		return c.handleCancel(cmd)
	case controlAudio:
		return c.handleAudio(cmd)
	case controlEnd:
		return c.handleEnd(cmd)
	case controlTakeResult:
		return c.handleTakeResult(cmd)
	case controlResultWritten:
		return c.handleResultWritten(cmd)
	case controlCompletion, controlCompletionAck:
		return c.handleCompletion(cmd)
	case controlResultAck:
		return c.handleResultAck(cmd)
	default:
		cmd.reply <- sessionControlResult{err: errInvalidSessionControlCommand}
		return false, nil
	}
}

func (c *sessionCoordinator) handleResume(cmd sessionControlCommand) (bool, error) {
	if c.connections != nil {
		cmd.reply <- sessionControlResult{err: errConnectionCandidateRequired}
		return false, nil
	}
	if c.worker == nil && cmd.resultSeq != 0 {
		cmd.reply <- sessionControlResult{err: errSessionWorkerUnavailable}
		return false, nil
	}
	if c.worker != nil && c.session.resume.phase == resumeDetached {
		if err := c.validateResumeSeq(cmd.resultSeq); err != nil {
			cmd.reply <- sessionControlResult{err: err}
			return false, nil
		}
	}

	generation, err := c.session.resume.resume(c.now())
	if err != nil {
		cmd.reply <- sessionControlResult{err: err}
		if c.session.resume.phase == resumeClosed {
			return true, err
		}
		return false, nil
	}

	if c.worker != nil {
		if _, err := c.worker.acknowledgeResult(cmd.resultSeq); err != nil {
			cmd.reply <- sessionControlResult{err: err}
			return true, err
		}
		c.worker.resetResultDelivery()
		c.worker.notifyOutputChange()
	}

	c.armWakeTimer()
	cmd.reply <- sessionControlResult{generation: generation}
	return false, nil
}

func (c *sessionCoordinator) handleResumeConnection(cmd sessionControlCommand) (bool, error) {
	if c.connections == nil {
		cmd.reply <- sessionControlResult{err: errConnectionManagementUnavailable}
		return false, nil
	}
	if c.worker == nil {
		cmd.reply <- sessionControlResult{err: errSessionWorkerUnavailable}
		return false, nil
	}
	if err := validateConnectionCandidate(cmd.candidate); err != nil {
		cmd.reply <- sessionControlResult{err: err}
		return false, nil
	}

	if c.session.resume.phase != resumeDetached {
		probe := *c.session.resume
		_, err := probe.resume(c.now())
		if err == nil {
			panic("gateway: non-detached resume unexpectedly succeeded")
		}
		cmd.reply <- sessionControlResult{err: err}
		if probe.phase == resumeClosed {
			return true, err
		}
		return false, nil
	}

	// 旧连接必须已经真正完成 CloseNow + reader/writer 退出，才允许接管新候选。
	if c.connections.current != nil {
		retiring, err := c.reapCurrentConnection()
		if err != nil {
			cmd.reply <- sessionControlResult{err: err}
			return true, err
		}
		if retiring {
			cmd.reply <- sessionControlResult{err: errConnectionRetiring}
			return false, nil
		}
	}

	if err := c.validateResumeSeq(cmd.resultSeq); err != nil {
		cmd.reply <- sessionControlResult{err: err}
		return false, nil
	}

	// 先在副本上完成期限、状态和 generation 溢出检查，正式 resumeState 尚未变更。
	probe := *c.session.resume
	generation, err := probe.resume(c.now())
	if err != nil {
		cmd.reply <- sessionControlResult{err: err}
		if probe.phase == resumeClosed {
			return true, err
		}
		return false, nil
	}

	attachment, err := newConnectionAttachment(c.session, c.ctx, generation, cmd.candidate)
	if err != nil {
		cmd.reply <- sessionControlResult{err: err}
		return false, nil
	}

	// 准备不接管 socket；最终状态提交与 Gateway 停服互斥。
	var terminalErr error
	commit := func() error {
		if cause := c.stopCause(); cause != nil {
			terminalErr = cause
			return errResumeClosed
		}
		if err := cmd.ctx.Err(); err != nil {
			return err
		}
		if _, err := c.worker.acknowledgeResult(cmd.resultSeq); err != nil {
			terminalErr = err
			return err
		}
		*c.session.resume = probe
		c.worker.resetResultDelivery()
		c.worker.notifyOutputChange()
		c.connections.current = attachment
		c.connections.outputComplete = false
		c.connections.lastSeq = 0
		if c.inputProgressActive() {
			c.inputDeadline = c.now().Add(c.worker.config.inputProgressTimeout)
		}
		return nil
	}
	if c.session.entryGate != nil {
		err = c.session.entryGate.withCommit(cmd.ctx, commit)
	} else {
		err = commit()
	}
	if err != nil {
		attachment.stop(err)
		cmd.reply <- sessionControlResult{err: err}
		if terminalErr != nil {
			return true, terminalErr
		}
		return false, nil
	}

	// 安装 current 是候选清理责任的转移点。
	go attachment.run()
	c.armWakeTimer()
	cmd.reply <- sessionControlResult{generation: generation}
	return false, nil
}

func (c *sessionCoordinator) validateResumeSeq(seq uint64) error {
	if seq < c.worker.results.ackedSeq {
		return errResultReplayGap
	}
	if seq > c.worker.delivery.offeredSeq {
		return errResultAckAhead
	}
	return nil
}

func (c *sessionCoordinator) handleConnectionReady(cmd sessionControlCommand) (bool, error) {
	if err := c.requireAttachedWorker(cmd.generation); err != nil {
		cmd.reply <- sessionControlResult{err: err}
		return false, nil
	}
	cmd.reply <- sessionControlResult{
		ready: connectionReady{
			sessionID:      c.session.identity.id,
			resumeToken:    c.session.identity.resumeToken,
			generation:     c.session.resume.generation,
			nextOffset:     c.worker.input.input.nextOffset,
			inputEnded:     c.worker.input.input.ended,
			ackedResultSeq: c.worker.results.ackedSeq,
		},
	}
	return false, nil
}

func (c *sessionCoordinator) handleCancel(cmd sessionControlCommand) (bool, error) {
	if cmd.generation != c.session.resume.generation {
		cmd.reply <- sessionControlResult{err: errSessionGenerationMismatch}
		return false, nil
	}
	if c.session.resume.phase != resumeAttached {
		cmd.reply <- sessionControlResult{err: errSessionNotAttached}
		return false, nil
	}
	c.session.resume.close()
	if c.worker != nil {
		c.worker.stopIO(ErrSessionCanceled)
		c.worker.notifyOutputChange()
	}
	cmd.reply <- sessionControlResult{accepted: true}
	return true, c.session.finishCancellation(c.ctx, c.connections)
}

func (c *sessionCoordinator) handleAudio(cmd sessionControlCommand) (bool, error) {
	if err := c.requireAttachedWorker(cmd.generation); err != nil {
		cmd.reply <- sessionControlResult{err: err}
		return false, nil
	}

	if c.uploadPhase == uploadAwaitingStatus {
		// 等待 Worker 最终状态期间只接受完整历史重发，避免覆盖真实 RPC 终态。
		kind, err := c.worker.input.input.classifyAudio(cmd.offset, uint64(len(cmd.payload)))
		if err == nil && kind == audioChunkDuplicate {
			cmd.reply <- sessionControlResult{
				accepted:   false,
				nextOffset: c.worker.input.input.nextOffset,
			}
			return false, nil
		}
		cmd.reply <- sessionControlResult{err: errWorkerInputStopped}
		return false, nil
	}

	inputStopped := c.worker.phase == workerRetaining || c.uploadPhase == uploadHalfClosed
	var (
		accepted bool
		err      error
	)
	if inputStopped {
		accepted, err = c.worker.offerHistoricalAudio(cmd.offset, cmd.payload)
	} else {
		accepted, err = c.worker.offerAudioAt(cmd.offset, cmd.payload, cmd.receivedAt)
	}
	if err != nil {
		cmd.reply <- sessionControlResult{err: err}
		if errors.Is(err, errWorkerInputStopped) {
			return false, nil
		}
		return true, err
	}

	if accepted {
		if c.inputProgressActive() {
			c.inputDeadline = c.now().Add(c.worker.config.inputProgressTimeout)
			c.armWakeTimer()
		}
		c.worker.notifyOutputChange()
	}

	cmd.reply <- sessionControlResult{
		accepted:   accepted,
		nextOffset: c.worker.input.input.nextOffset,
	}
	return false, nil
}

func (c *sessionCoordinator) handleEnd(cmd sessionControlCommand) (bool, error) {
	if err := c.requireAttachedWorker(cmd.generation); err != nil {
		cmd.reply <- sessionControlResult{err: err}
		return false, nil
	}

	if c.uploadPhase == uploadAwaitingStatus {
		if c.worker.input.input.ended {
			accepted, err := c.worker.input.acceptEnd(cmd.offset)
			if err == nil && !accepted {
				cmd.reply <- sessionControlResult{
					accepted:   false,
					nextOffset: c.worker.input.input.nextOffset,
				}
				return false, nil
			}
			if err == nil && accepted {
				panic("gateway: accepted end while awaiting worker status")
			}
		}
		cmd.reply <- sessionControlResult{err: errWorkerInputStopped}
		return false, nil
	}

	inputStopped := c.worker.phase == workerRetaining || c.uploadPhase == uploadHalfClosed
	if inputStopped {
		if !c.worker.input.input.ended {
			cmd.reply <- sessionControlResult{err: errWorkerInputStopped}
			return false, nil
		}
		accepted, err := c.worker.input.acceptEnd(cmd.offset)
		if err != nil {
			cmd.reply <- sessionControlResult{err: err}
			return true, err
		}
		if accepted {
			panic("gateway: accepted end after worker input stopped")
		}
		cmd.reply <- sessionControlResult{
			accepted:   false,
			nextOffset: c.worker.input.input.nextOffset,
		}
		return false, nil
	}

	accepted, err := c.worker.input.acceptEnd(cmd.offset)
	if err != nil {
		cmd.reply <- sessionControlResult{err: err}
		return true, err
	}

	if accepted {
		c.inputDeadline = time.Time{}
		// tail deadline 只由首次合法 end 建立一次。
		if c.tailDeadline.IsZero() {
			c.tailDeadline = c.now().Add(c.worker.config.tailTimeout)
			c.armWakeTimer()
		}
		c.worker.notifyOutputChange()
	}

	cmd.reply <- sessionControlResult{
		accepted:   accepted,
		nextOffset: c.worker.input.input.nextOffset,
	}
	return false, nil
}

func (c *sessionCoordinator) handleTakeResult(cmd sessionControlCommand) (bool, error) {
	if err := c.requireAttachedWorker(cmd.generation); err != nil {
		cmd.reply <- sessionControlResult{err: err}
		return false, nil
	}
	offer, err := c.worker.offerResult()
	if err != nil {
		cmd.reply <- sessionControlResult{err: err}
		return false, nil
	}
	cmd.reply <- sessionControlResult{offer: offer}
	return false, nil
}

func (c *sessionCoordinator) handleResultWritten(cmd sessionControlCommand) (bool, error) {
	if c.worker == nil {
		cmd.reply <- sessionControlResult{err: errSessionWorkerUnavailable}
		return false, nil
	}
	// 旧代或已 detach 的迟到回调直接忽略，不能碰当前代的 inFlightSeq。
	if c.session.resume.phase != resumeAttached || cmd.generation != c.session.resume.generation {
		cmd.reply <- sessionControlResult{handled: false}
		return false, nil
	}
	if err := c.worker.completeResultWrite(cmd.resultSeq); err != nil {
		cmd.reply <- sessionControlResult{err: err}
		return false, nil
	}
	c.worker.notifyOutputChange()
	cmd.reply <- sessionControlResult{handled: true}
	return false, nil
}

func (c *sessionCoordinator) handleCompletion(cmd sessionControlCommand) (bool, error) {
	if err := c.requireAttachedWorker(cmd.generation); err != nil {
		cmd.reply <- sessionControlResult{err: err}
		return false, nil
	}
	if cmd.kind == controlCompletion {
		snapshot, err := c.worker.offerCompletion(cmd.generation)
		cmd.reply <- sessionControlResult{completion: snapshot, err: err}
		return false, nil
	}
	err := c.worker.acknowledgeCompletion(cmd.generation, cmd.offset, cmd.resultSeq)
	cmd.reply <- sessionControlResult{err: err}
	if err == nil {
		return true, nil
	}
	return false, nil
}

func (c *sessionCoordinator) handleResultAck(cmd sessionControlCommand) (bool, error) {
	if err := c.requireAttachedWorker(cmd.generation); err != nil {
		cmd.reply <- sessionControlResult{err: err}
		return false, nil
	}
	advanced, err := c.worker.acknowledgeResult(cmd.resultSeq)
	if err != nil {
		cmd.reply <- sessionControlResult{err: err}
		return false, nil
	}
	if advanced {
		c.worker.notifyOutputChange()
	}
	cmd.reply <- sessionControlResult{advanced: advanced}
	return false, nil
}
