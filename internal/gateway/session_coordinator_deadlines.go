package gateway

import (
	"context"
	"time"
)

// deadlineKind 描述到期后需要执行的迁移；输入进展只 detach，其余终止整场。
type deadlineKind uint8

const (
	deadlineResume deadlineKind = iota
	deadlineTail
	deadlineStatus
	deadlineRetention
	deadlineInputProgress
)

type deadlineCandidate struct {
	at   time.Time    // 绝对截止时间，零值不参与选择。
	kind deadlineKind // 到期迁移类别。
	err  error        // 终态原因或本代停止原因。
}

// stopWakeTimer 停止唤醒计时器并禁用其 select 分支，可以重复调用。
func (c *sessionCoordinator) stopWakeTimer() {
	if c.wakeTimer != nil {
		c.wakeTimer.Stop()
	}
	c.wakeTimer = nil
	c.wakeC = nil
}

// inputProgressActive 排除纯部件、输入已结束以及等待 Worker 状态的阶段。
func (c *sessionCoordinator) inputProgressActive() bool {
	return c.connections != nil && c.worker != nil &&
		c.worker.phase == workerRunning && c.session.resume.phase == resumeAttached &&
		!c.worker.input.input.ended && c.statusDeadline.IsZero()
}

// nextDeadline 统一为唤醒和期限处理选择最早适用期限。
// 同时到期保留既有终态优先级，输入进展排在最后。
func (c *sessionCoordinator) nextDeadline() (deadlineCandidate, bool) {
	var selected deadlineCandidate
	var have bool
	consider := func(candidate deadlineCandidate) {
		if !candidate.at.IsZero() && (!have || candidate.at.Before(selected.at)) {
			selected, have = candidate, true
		}
	}
	if c.session.resume.phase == resumeDetached {
		consider(deadlineCandidate{c.session.resume.expiresAt, deadlineResume, errResumeExpired})
	}
	if c.worker != nil {
		switch c.worker.phase {
		case workerRunning:
			consider(deadlineCandidate{c.tailDeadline, deadlineTail, ErrTailTimeout})
			consider(deadlineCandidate{c.statusDeadline, deadlineStatus, errWorkerStatusTimeout})
		case workerRetaining:
			consider(deadlineCandidate{c.retentionDeadline, deadlineRetention, errResultRetentionExpired})
		}
	}
	if c.inputProgressActive() {
		consider(deadlineCandidate{c.inputDeadline, deadlineInputProgress, ErrInputProgressTimeout})
	}
	return selected, have
}

// armWakeTimer 只安排唤醒，不重建业务预算。
func (c *sessionCoordinator) armWakeTimer() {
	c.stopWakeTimer()
	deadline, ok := c.nextDeadline()
	if !ok {
		return
	}
	delay := deadline.at.Sub(c.now())
	if delay < 0 {
		delay = 0
	}
	c.wakeTimer = time.NewTimer(delay)
	c.wakeC = c.wakeTimer.C
}

// checkExpired 用同一个观察时刻处理到期迁移。
// 输入超时以原期限建立恢复窗口，迟到观察可能同时耗尽该窗口。
func (c *sessionCoordinator) checkExpired(at time.Time) error {
	for {
		selected, have := c.nextDeadline()
		if !have || at.Before(selected.at) {
			return nil
		}
		if selected.kind == deadlineInputProgress {
			if !c.detachGenerationAt(c.session.resume.generation, selected.err, selected.at) {
				panic("gateway: active input deadline could not detach")
			}
			c.armWakeTimer()
			continue
		}
		if selected.kind == deadlineResume && !c.session.resume.expire(at) {
			return nil
		}
		return selected.err
	}
}

// stopCause 是所有推进协调状态事件前的统一停止检查。
// retaining 阶段忽略为释放已完成 RPC 而产生的内部取消。
func (c *sessionCoordinator) stopCause() error {
	at := c.now()

	if cause := context.Cause(c.ctx); cause != nil {
		return cause
	}
	if c.worker != nil && c.worker.phase == workerRunning {
		if cause := context.Cause(c.worker.config.rpcCtx); cause != nil {
			return cause
		}
	}
	return c.checkExpired(at)
}

// enterRetaining 在正常接收 EOF 和成功半关闭均成立后调用。
// 固定一次结果保留期限，释放原 RPC；协调者继续处理连接恢复。
func (c *sessionCoordinator) enterRetaining() {
	if c.worker.phase == workerRetaining {
		return
	}

	c.worker.phase = workerRetaining
	c.inputDeadline = time.Time{}
	c.tailDeadline = time.Time{}
	c.statusDeadline = time.Time{}

	// 从 Worker 双向正常完成时建立固定期限，detach/resume 不续期。
	c.retentionDeadline = c.now().Add(c.worker.config.resultRetentionTimeout)
	c.recvDone = nil
	c.recvEvents = nil

	// 释放已正常完成的 RPC；retaining 不再把这次取消判为业务失败。
	c.worker.config.cancelRPC(nil)

	// 即使没有新结果，写任务也必须知道 Worker 已经完成，从而进入后续终态投递流程。
	c.worker.notifyOutputChange()
	c.armWakeTimer()
}
