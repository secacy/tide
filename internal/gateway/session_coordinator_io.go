package gateway

import (
	"context"
	"errors"
	"io"
	"time"
)

// prepareUpload 在一个时刻最多准备一个上传操作。
func (c *sessionCoordinator) prepareUpload() {
	if c.worker == nil || c.worker.phase != workerRunning || c.uploadPhase != uploadIdle {
		return
	}
	if chunk, ok := c.worker.input.take(); ok {
		c.pending = workerUploadCommand{
			kind:  workerUploadAudio,
			chunk: chunk,
		}
		c.uploadPhase = uploadPending
	} else if c.worker.input.inputDrained() {
		// 所有已接纳音频都已经成功 Send 后，dispatchedBytes 应与最终接纳位置完全一致。
		if c.worker.dispatchedBytes != c.worker.input.input.nextOffset {
			panic("gateway: drained input has undispatched audio")
		}
		c.pending = workerUploadCommand{kind: workerUploadCloseSend}
		c.uploadPhase = uploadPending
	}
}

// onUploadDispatched 在 pending 命令已真实交给 uploader 后更新分发进度。
func (c *sessionCoordinator) onUploadDispatched() error {
	switch c.pending.kind {
	case workerUploadAudio:
		if c.pending.chunk.offset != c.worker.dispatchedBytes {
			return errWorkerUploadResultMismatch
		}
		end := c.pending.chunk.offset + uint64(len(c.pending.chunk.data))
		if end < c.pending.chunk.offset {
			panic("gateway: dispatched audio offset overflow")
		}
		// Worker 可能在 Send 返回之前就报告这段音频的进度。
		c.worker.dispatchedBytes = end

	case workerUploadCloseSend:

	default:
		return errWorkerUploadResultMismatch
	}

	c.uploadPhase = uploadWaiting
	// uploader 已取得命令中的 slice；audioInputBuffer 仍持有队首直到 Send 成功 complete。
	c.pending.chunk.data = nil
	return c.stopCause()
}

// onUploadResult 处理来自 workerUploader 的单次上传完成结果。
func (c *sessionCoordinator) onUploadResult(result workerUploadResult) error {
	if err := c.stopCause(); err != nil {
		return err
	}
	if result.kind != c.pending.kind || result.offset != c.pending.chunk.offset {
		return errWorkerUploadResultMismatch
	}
	if result.err != nil {
		if !errors.Is(result.err, io.EOF) {
			return result.err
		}
		// gRPC Send 返回 EOF 不能证明当前任务成功；等待 Recv 给出真正的 Worker RPC 终态。
		c.pending = workerUploadCommand{}
		c.uploadPhase = uploadAwaitingStatus
		c.inputDeadline = time.Time{}

		if c.recvEOF {
			return errWorkerEndedEarly
		}
		if c.statusDeadline.IsZero() {
			c.statusDeadline = c.now().Add(c.worker.config.statusTimeout)
		}
		c.armWakeTimer()
		return nil
	}

	switch result.kind {
	case workerUploadAudio:
		// 音频只有在 Send 明确成功以后才能释放 buffer。
		if err := c.worker.input.complete(result.offset); err != nil {
			return err
		}
		c.pending = workerUploadCommand{}
		c.uploadPhase = uploadIdle
		return nil

	case workerUploadCloseSend:
		c.pending = workerUploadCommand{}
		c.uploadPhase = uploadHalfClosed
		if c.recvEOF {
			c.enterRetaining()
		}
		return nil

	default:
		return errWorkerUploadResultMismatch
	}
}

// onReceiveEvent 处理来自 workerReceiver 的结果或进度事件。
func (c *sessionCoordinator) onReceiveEvent(event workerReceiveEvent) error {
	if err := c.stopCause(); err != nil {
		return err
	}
	switch event.kind {
	case workerReceiveResult:
		if _, err := c.worker.results.appendAnchoredAt(
			event.segmentID,
			event.text,
			event.isFinal,
			event.inputAnchor,
			event.hasInputAnchor,
			event.receivedAt,
		); err != nil {
			return err
		}
		if c.worker.failover != nil {
			if err := c.worker.failover.commit(event.segmentID, event.revision); err != nil {
				return err
			}
		}
		c.worker.notifyOutputChange()
		return nil

	case workerReceiveProgress:
		return c.worker.acknowledgeProgress(event.processedBytes)

	default:
		return errInvalidWorkerResponse
	}
}

// onReceiveDone 在 workerReceiver.done 关闭时处理正常 EOF 或下游终态错误。
func (c *sessionCoordinator) onReceiveDone() error {
	if err := c.stopCause(); err != nil {
		return err
	}
	c.recvDone = nil
	c.recvEvents = nil

	// receiver 保证先写 err，再关闭 done。
	if c.worker.receiver.err != nil {
		return c.worker.receiver.err
	}

	c.recvEOF = true
	switch c.uploadPhase {
	case uploadHalfClosed:
		c.enterRetaining()
		return nil
	case uploadWaiting:
		// 只有已经真实交付出去的 CloseSend 可以允许 Recv EOF 先于它的成功结果被协调者观察。
		if c.pending.kind != workerUploadCloseSend {
			return errWorkerEndedEarly
		}
		return nil
	default:
		return errWorkerEndedEarly
	}
}

// detachGenerationAt 提交断开，at 决定恢复窗口起点。
// 不重排 Timer、不关闭 socket、不等待任务；重复/旧代断开不续期。
func (c *sessionCoordinator) detachGenerationAt(generation uint64, cause error, at time.Time) bool {
	detached := c.session.resume.detach(generation, at)
	if detached {
		c.inputDeadline = time.Time{}
		if c.worker != nil {
			c.worker.resetResultDelivery()
			c.worker.notifyOutputChange()
		}
	}
	if c.connections != nil && c.connections.current != nil &&
		c.connections.current.generation == generation &&
		(detached || c.session.resume.phase == resumeDetached) {
		c.connections.current.stop(cause)
	}
	return detached
}

// detachGeneration 用当前观察时刻处理普通断开，并安排固定恢复期限。
func (c *sessionCoordinator) detachGeneration(generation uint64, cause error) bool {
	detached := c.detachGenerationAt(generation, cause, c.now())
	if detached {
		c.armWakeTimer()
	}
	return detached
}

// handleConnectionEvent 在本协调循环中裁决固定代次的退出事实。
// 已报告的不可恢复错误在同代 detached 后仍有效，旧代事件忽略。
func (c *sessionCoordinator) handleConnectionEvent(event connectionEvent) error {
	if c.connections == nil || c.connections.current == nil {
		return nil
	}
	current := c.connections.current
	if event.generation != current.generation || event.generation != c.session.resume.generation {
		return nil
	}

	handleTransportFailure := func(err error) error {
		if err == nil {
			return errInvalidConnectionEvent
		}
		if !recoverableConnectionFailure(err) {
			return err
		}
		c.detachGeneration(event.generation, err)
		return nil
	}
	taskStopExpected := func() bool {
		return context.Cause(current.ctx) != nil || c.session.resume.phase != resumeAttached
	}

	switch event.task {
	case connectionReaderTask:
		switch event.reader.kind {
		case readerReadFailed:
			return handleTransportFailure(event.reader.err)
		case readerProtocolFailed, readerCommandFailed:
			if event.reader.err == nil {
				return errInvalidConnectionEvent
			}
			return event.reader.err
		case readerStopped:
			if taskStopExpected() {
				return nil
			}
			return errors.Join(errUnexpectedConnectionStop, event.reader.err)
		default:
			return errInvalidConnectionEvent
		}

	case connectionWriterTask:
		switch event.writer.kind {
		case writerResultsComplete, writerCompletionSent:
			c.connections.outputComplete = true
			c.connections.lastSeq = event.writer.lastSeq
			return nil
		case writerWriteFailed:
			return handleTransportFailure(event.writer.err)
		case writerControlFailed:
			if event.writer.err == nil {
				return errInvalidConnectionEvent
			}
			return event.writer.err
		case writerStopped:
			if taskStopExpected() {
				return nil
			}
			return errors.Join(errUnexpectedConnectionStop, event.writer.err)
		default:
			return errInvalidConnectionEvent
		}

	default:
		return errInvalidConnectionEvent
	}
}

// drainCompletedConnection 仅在 current.done 已关闭后调用。
// 两个事件生产者均已退出；先排空残留错误，再检查关闭结果并解除 current。
func (c *sessionCoordinator) drainCompletedConnection(current *connectionAttachment) error {
	for {
		select {
		case event := <-current.events:
			if err := c.handleConnectionEvent(event); err != nil {
				return err
			}
		default:
			goto drained
		}
	}

drained:
	if current.closeErr != nil {
		return current.closeErr
	}
	if c.connections.current == current {
		c.connections.current = nil
		c.connections.outputComplete = false
		c.connections.lastSeq = 0
	}
	return nil
}

// reapCurrentConnection 非阻塞检查当前连接是否已经退休完毕。
// retiring=true 表示仍在关闭/等待，协调者绝不能阻塞等待。
func (c *sessionCoordinator) reapCurrentConnection() (bool, error) {
	if c.connections == nil || c.connections.current == nil {
		return false, nil
	}
	current := c.connections.current
	select {
	case <-current.done:
		if err := c.drainCompletedConnection(current); err != nil {
			return false, err
		}
		return false, nil
	default:
		return true, nil
	}
}

func (c *sessionCoordinator) onConnectionDone() error {
	current := c.connections.current
	if current == nil {
		return nil
	}
	return c.drainCompletedConnection(current)
}
