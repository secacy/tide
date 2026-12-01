package realasr

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"
	"unicode/utf8"
)

type executorCommandKind string

const (
	executorAccept      executorCommandKind = "accept"
	executorAcceptReady executorCommandKind = "accept_ready"
	executorFence       executorCommandKind = "execution_fence"
	executorReady       executorCommandKind = "ready"
	executorDecode      executorCommandKind = "decode_snapshot"
	executorResult      executorCommandKind = "result"
	executorFinish      executorCommandKind = "finish"
	executorRelease     executorCommandKind = "release_segment"
	executorStart       executorCommandKind = "start_segment"
)

// executorCommand 占据一个场的唯一普通命令槽，排队/执行期间均保留载荷预算。
// 发布后 samples 由 owner 独占；reply 恰好发送一次，消费者不影响 owner 前进。
type executorCommand struct {
	kind                  executorCommandKind
	id                    uint64
	samples               []float32
	payloadBytes          uint64
	reply                 chan executorReply
	running               bool  // mu 保护；其余字段发布后只由 owner 修改。
	retireErr             error // 换段建流失败/取消时，等实际回滚后发布的原因。
	enqueuedAt, startedAt time.Time
	observe               func(ExecutorObservation) // Captured at acceptance; survives session context cleanup.
}

// executorReply 是命令的唯一完成值，文本为有界、独立的 Go 字符串。
type executorReply struct {
	ready bool
	text  string
	err   error
}

// Snapshot 只复制本地控制状态，不查询模型，不调用外部观察器。
func (e *Executor) Snapshot() ExecutorSnapshot {
	e.mu.Lock()
	defer e.mu.Unlock()
	out := ExecutorSnapshot{RetainedSampleBytes: e.retainedSampleBytes}
	for _, s := range e.slots {
		if s == nil {
			continue
		}
		out.Sessions++
		if s.command != nil {
			if s.command.running {
				out.RunningCommands++
			} else {
				out.QueuedCommands++
			}
		}
	}
	return out
}

// sessionErrorLocked 在使用上下文前检查退休状态；released 后 ctx 已清空。
// 仅检查本场，已成功退休的旧场不追溯改写成后来发生的模型故障。
func (e *Executor) sessionErrorLocked(s *executorSlot) error {
	if s.state != executorSessionReleased {
		if err := executorContextError(s.ctx); err != nil {
			e.markRetiringLocked(s, err)
		}
	}
	if s.retiring || s.state == executorSessionReleased {
		if s.cause != nil {
			return s.cause
		}
		return errExecutorSessionClosed
	}
	if s.state != executorSessionActive {
		return ErrExecutorState
	}
	return nil
}

func (e *Executor) sessionError(s *executorSlot) error {
	e.mu.Lock()
	err := e.sessionErrorLocked(s)
	e.mu.Unlock()
	if err != nil {
		e.notify()
	}
	return err
}

// submit 要么在锁内完整受理，要么不持有调用者的数据。
// 受理后始终等唯一回执，不因 ctx 取消提前返回或提前复用载荷。
func (e *Executor) submit(s *executorSlot, kind executorCommandKind, samples []float32) executorReply {
	e.mu.Lock()
	if err := e.sessionErrorLocked(s); err != nil {
		e.mu.Unlock()
		e.notify()
		return executorReply{err: err}
	}
	if s.command != nil {
		e.mu.Unlock()
		return executorReply{err: ErrExecutorCommandBusy}
	}
	if (kind == executorAccept || kind == executorAcceptReady) && (len(samples) == 0 || len(samples) > e.cfg.MaxChunkSamples) {
		e.mu.Unlock()
		return executorReply{err: ErrExecutorInput}
	}
	bytes := uint64(len(samples)) * 4 // 单块长度先校验；仅两种接纳命令携带样本。
	if bytes > e.cfg.MaxRetainedSampleBytes-e.retainedSampleBytes {
		e.mu.Unlock()
		return executorReply{err: ErrExecutorBudget}
	}
	if e.nextCommandID == math.MaxUint64 {
		e.mu.Unlock()
		return executorReply{err: ErrExecutorSequence}
	}
	e.nextCommandID++
	c := &executorCommand{kind: kind, id: e.nextCommandID, payloadBytes: bytes, reply: make(chan executorReply, 1)}
	c.observe = commandObserver(s.ctx)
	if e.cfg.Observe != nil || c.observe != nil {
		c.enqueuedAt = time.Now()
	}
	if len(samples) > 0 {
		c.samples = make([]float32, len(samples))
		copy(c.samples, samples)
	}
	e.retainedSampleBytes += bytes
	s.command = c
	e.mu.Unlock()
	e.notify()
	return <-c.reply
}

// releaseCommandLocked 仅在尚未执行的任务撤销，或实际后端调用返回后调用。
func (e *Executor) releaseCommandLocked(s *executorSlot, c *executorCommand) {
	e.retainedSampleBytes -= c.payloadBytes
	c.samples = nil
	s.command = nil
}

// observeCommand 只由 owner 在锁外调用，观察器不能阻塞命令的后续交接。
func (e *Executor) observeCommand(s *executorSlot, c *executorCommand, result executorReply, skipped bool) {
	if e.cfg.Observe != nil || c.observe != nil {
		o := ExecutorObservation{SessionID: s.id, CommandID: c.id, Kind: string(c.kind), EnqueuedAt: c.enqueuedAt,
			StartedAt: c.startedAt, FinishedAt: time.Now(), Failed: result.err != nil, Skipped: skipped}
		if e.cfg.Observe != nil {
			e.cfg.Observe(o)
		}
		if c.observe != nil {
			c.observe(o)
		}
	}
}

// backendFailure 只将与本场实际取消匹配的错误视为局部取消。
// 显式共享故障及未知后端错误总会通知 Failed，即使取消同时发生。
func (e *Executor) backendFailure(s *executorSlot, err error) {
	if err == nil {
		return
	}
	ctxErr := executorContextError(s.ctx)
	knownCancel := ctxErr != nil && !errors.Is(err, ErrExecutorFault) &&
		(errors.Is(err, s.ctx.Err()) || errors.Is(err, context.Cause(s.ctx)))
	if !knownCancel {
		e.failModel(err)
	}
}

// runCommand 执行一次轮转，后端错误先定故障范围，再回收载荷并回复。
func (e *Executor) runCommand(model SharedModel, s *executorSlot, c *executorCommand) {
	if e.cfg.Observe != nil || c.observe != nil {
		c.startedAt = time.Now()
	}
	// 选择后、进入 C 前再次检查，取消不会追加到普通命令队列后面。
	if err := e.sessionError(s); err != nil {
		c.startedAt = time.Time{}
		e.completeCommand(s, c, executorReply{err: err}, true)
		return
	}
	result, backendErr := e.executeCommand(model, s, c)
	if backendErr {
		e.backendFailure(s, result.err)
	}
	e.completeCommand(s, c, result, false)
}

// completeCommand 清引用/预算后再交回结果；建新段取消必须先完成晚到流回滚。
func (e *Executor) completeCommand(s *executorSlot, c *executorCommand, result executorReply, skipped bool) {
	e.mu.Lock()
	if cause := e.sessionErrorLocked(s); cause != nil {
		result = executorReply{err: errors.Join(result.err, cause)}
		if c.kind == executorStart && !skipped {
			c.retireErr = result.err
			e.mu.Unlock()
			e.releaseSession(s)
			return
		}
	}
	e.releaseCommandLocked(s, c)
	e.mu.Unlock()
	e.observeCommand(s, c, result, skipped)
	c.reply <- result
}

// executeCommand 只由 owner 调用。bool 仅表示错误来自后端接口，
// 本地状态/文本预算错误不自动污染整个模型。
func (e *Executor) executeCommand(model SharedModel, s *executorSlot, c *executorCommand) (executorReply, bool) {
	if c.kind != executorStart && c.kind != executorRelease && c.kind != executorFence && s.stream == nil {
		return executorReply{err: ErrExecutorState}, false
	}
	switch c.kind {
	case executorFence:
		return executorReply{}, false
	case executorAccept, executorAcceptReady:
		if s.inputFinished {
			return executorReply{err: ErrExecutorState}, false
		}
		s.readyKnown = false
		err := s.stream.Accept(c.samples)
		if err == nil {
			s.hasAudio = true
		}
		if err != nil || c.kind == executorAccept {
			return executorReply{err: err}, err != nil
		}
		// Accept may be uninterruptible. Do not start a second native call if
		// this session retired while it ran; retain the payload until completion.
		if err := e.sessionError(s); err != nil {
			return executorReply{err: err}, false
		}
		ready, err := s.stream.Ready()
		s.readyKnown, s.ready = err == nil, ready
		return executorReply{ready: ready, err: err}, err != nil
	case executorReady:
		ready, err := s.stream.Ready()
		s.readyKnown, s.ready = err == nil, ready
		return executorReply{ready: ready, err: err}, err != nil
	case executorDecode:
		if !s.readyKnown || !s.ready {
			return executorReply{err: ErrExecutorState}, false
		}
		s.readyKnown = false
		var decodeStart time.Time
		if e.cfg.SlowInjector != nil {
			decodeStart = time.Now()
		}
		if err := s.stream.Decode(); err != nil {
			return executorReply{err: err}, true
		}
		if e.cfg.SlowInjector != nil {
			if extra := e.cfg.SlowInjector.DelayFor(time.Since(decodeStart)); extra > 0 {
				if err := e.sleepInterruptible(s, extra); err != nil {
					return executorReply{err: err}, false
				}
				e.cfg.SlowInjector.injectedCount.Add(1)
			}
		}
		// 事务中途已退休，不再开始新原生调用。
		if err := e.sessionError(s); err != nil {
			return executorReply{err: err}, false
		}
		return e.readSnapshot(s)
	case executorResult:
		return e.readSnapshot(s)
	case executorFinish:
		if s.inputFinished || !s.hasAudio {
			return executorReply{err: ErrExecutorState}, false
		}
		s.readyKnown = false
		err := s.stream.Finish()
		if err == nil {
			s.inputFinished = true
		}
		return executorReply{err: err}, err != nil
	case executorRelease:
		if s.stream != nil {
			s.stream.Close()
			s.stream = nil
		}
		s.hasAudio, s.inputFinished, s.readyKnown, s.ready = false, false, false, false
		return executorReply{}, false
	case executorStart:
		if s.stream != nil {
			return executorReply{err: ErrExecutorState}, false
		}
		stream, err := model.OpenStream(s.ctx)
		if !executorIsNil(stream) {
			s.stream = stream
		} else if err == nil {
			err = errors.New("shared model returned nil stream")
		}
		return executorReply{err: err}, err != nil
	default:
		return executorReply{err: fmt.Errorf("%w: unknown command", ErrExecutorState)}, false
	}
}

func (e *Executor) sleepInterruptible(s *executorSlot, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-s.retireCh:
		if err := e.sessionError(s); err != nil {
			return err
		}
		return errExecutorSessionClosed
	case <-s.ctx.Done():
		if err := e.sessionError(s); err != nil {
			return err
		}
		return executorContextError(s.ctx)
	}
}

func (e *Executor) readSnapshot(s *executorSlot) (executorReply, bool) {
	text, err := s.stream.Result()
	if err != nil {
		return executorReply{err: err}, true
	}
	if len(text) > e.cfg.MaxTextBytes || !utf8.ValidString(text) {
		return executorReply{err: ErrExecutorText}, false
	}
	return executorReply{text: strings.Clone(text)}, false
}
