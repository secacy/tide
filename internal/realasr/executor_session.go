package realasr

import (
	"context"
	"errors"
	"fmt"
	"math"
)

// executorSessionState 描述逻辑槽寿命；活动槽可以暂时没有片段。
type executorSessionState uint8

const (
	executorSessionQueued   executorSessionState = iota // 已预留，等待创建首流。
	executorSessionOpening                              // 正在创建首流，仍占名额。
	executorSessionActive                               // 可以提交命令，段间也保留逻辑槽。
	executorSessionClosing                              // 等待实际释放返回，不能复用。
	executorSessionReleased                             // 终态冻结，持有引用已清除。
)

// executorSlot 不暴露原生对象。控制/命令字段由 owner.mu 保护，
// stream 及其输入/Ready 状态只由 owner goroutine 操作。
type executorSlot struct {
	owner                                      *Executor
	index                                      int
	ctx                                        context.Context
	state                                      executorSessionState
	retiring                                   bool
	cause                                      error
	opened                                     chan error // 容量 1；初次建流或撤销结果，恰好发布一次。
	released                                   chan struct{}
	retireCh                                   chan struct{} // 首次进入 retiring 时关闭，用于中断可控慢注入等待。
	stopWatch                                  func() bool
	stream                                     Engine
	id                                         uint64
	command                                    *executorCommand
	hasAudio, inputFinished, readyKnown, ready bool
}

// openSession 不等待空位。预留后等待实际建流或撤销，失败不返回晚到句柄。
func (e *Executor) openSession(ctx context.Context) (*executorSlot, error) {
	if ctx == nil {
		return nil, errors.New("executor session context is nil")
	}
	if err := executorContextError(ctx); err != nil {
		return nil, err
	}
	opened := make(chan error, 1)
	s := &executorSlot{owner: e, ctx: ctx, opened: opened, released: make(chan struct{}), retireCh: make(chan struct{})}
	e.mu.Lock()
	if err := e.admissionErrorLocked(); err != nil {
		e.mu.Unlock()
		return nil, err
	}
	index := -1
	for i, slot := range e.slots {
		if slot == nil {
			index = i
			break
		}
	}
	if index < 0 {
		e.mu.Unlock()
		return nil, ErrExecutorCapacity
	}
	if e.nextSessionID == math.MaxUint64 {
		e.mu.Unlock()
		return nil, ErrExecutorSequence
	}
	e.nextSessionID++
	s.id = e.nextSessionID
	s.index = index
	e.slots[index] = s
	// 回调只标记原槽，不持有或删除任何原生对象。捕获 ctx，退休后可清 s.ctx。
	s.stopWatch = context.AfterFunc(ctx, func() { e.requestRetire(s, executorContextError(ctx)) })
	e.mu.Unlock()
	e.notify()
	if err := <-opened; err != nil {
		return nil, err
	}

	// 成功发布与调用者取得结果之间也可能被取消/中止，统一等实际退休。
	e.mu.Lock()
	if ctxErr := executorContextError(ctx); ctxErr != nil {
		e.markRetiringLocked(s, ctxErr)
	}
	retiring := s.retiring
	e.mu.Unlock()
	if retiring {
		e.notify()
		cause := s.terminalError()
		if cause == nil {
			cause = errExecutorSessionClosed
		}
		return nil, cause
	}
	return s, nil
}

func (e *Executor) admissionErrorLocked() error {
	if e.failureErr != nil {
		return e.failureErr
	}
	if !e.accepting {
		return errors.Join(ErrExecutorStopping, e.abortCause)
	}
	return nil
}

// markRetiringLocked 保留第一个非 nil 原因；released 后原因冻结。
func (e *Executor) markRetiringLocked(s *executorSlot, cause error) {
	if s.state == executorSessionReleased {
		return
	}
	if !s.retiring {
		s.retiring = true
		if s.retireCh != nil {
			close(s.retireCh)
		}
	}
	if s.cause == nil {
		s.cause = cause
	}
}

func (e *Executor) requestRetire(s *executorSlot, cause error) {
	e.mu.Lock()
	e.markRetiringLocked(s, cause)
	e.mu.Unlock()
	e.notify()
}

// closeSession 不使用已取消的 RPC ctx 跳过清理，可重复/并发调用。
func (e *Executor) closeSession(s *executorSlot) {
	if s.owner != e {
		panic("realasr: session belongs to another executor")
	}
	e.requestRetire(s, nil)
	<-s.released
}

func (s *executorSlot) terminalError() error {
	<-s.released
	s.owner.mu.Lock()
	defer s.owner.mu.Unlock()
	return s.cause
}

// nextSession 只扫描/修改控制状态；不在锁内等待或调用后端。
func (e *Executor) nextSession(next *int) (*executorSlot, *executorCommand, bool, bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	occupied := false
	for step := range len(e.slots) {
		index := (*next + step) % len(e.slots)
		s := e.slots[index]
		if s == nil {
			continue
		}
		occupied = true
		if ctxErr := executorContextError(s.ctx); ctxErr != nil {
			e.markRetiringLocked(s, ctxErr)
		}
		if s.retiring {
			s.state = executorSessionClosing
			*next = (index + 1) % len(e.slots)
			return s, nil, true, false
		}
		if s.state == executorSessionQueued {
			s.state = executorSessionOpening
			*next = (index + 1) % len(e.slots)
			return s, nil, false, false
		}
		if s.command != nil && !s.command.running {
			s.command.running = true
			*next = (index + 1) % len(e.slots)
			return s, s.command, false, false
		}
	}
	return nil, nil, false, !e.accepting && !occupied
}

func (e *Executor) createSessionStream(model SharedModel, s *executorSlot) {
	stream, err := model.OpenStream(s.ctx)
	if !executorIsNil(stream) {
		s.stream = stream // 包括违规后端返回 stream+error，仍由 owner 清理。
	} else if err == nil {
		err = errors.New("shared model returned nil stream")
	}
	ctxErr := executorContextError(s.ctx)
	// 不能因 ctx 恰好取消就掩盖不相关的模型故障。
	knownCancellation := ctxErr != nil && err != nil && !errors.Is(err, ErrExecutorFault) &&
		(errors.Is(err, s.ctx.Err()) || errors.Is(err, context.Cause(s.ctx)))
	if err != nil && !knownCancellation {
		e.failModel(fmt.Errorf("open stream: %w", err))
	}
	e.mu.Lock()
	if ctxErr = executorContextError(s.ctx); ctxErr != nil {
		e.markRetiringLocked(s, ctxErr)
	}
	if err != nil {
		e.markRetiringLocked(s, err)
	}
	if s.retiring {
		s.state = executorSessionClosing
		e.mu.Unlock()
		e.releaseSession(s)
		return
	}
	s.state = executorSessionActive
	opened := s.opened
	s.opened = nil
	e.mu.Unlock()
	opened <- nil
}

func (e *Executor) releaseSession(s *executorSlot) {
	if s.stream != nil {
		s.stream.Close() // 可能阻塞；名额、观察和 released 在实际返回前保留。
		s.stream = nil
	}
	e.mu.Lock()
	if ctxErr := executorContextError(s.ctx); ctxErr != nil {
		e.markRetiringLocked(s, ctxErr)
	}
	s.state = executorSessionReleased
	command := s.command
	if command != nil {
		e.releaseCommandLocked(s, command)
	}
	e.slots[s.index] = nil
	stop, opened, cause := s.stopWatch, s.opened, s.cause
	s.stopWatch, s.opened, s.ctx = nil, nil, nil
	e.mu.Unlock()
	if stop != nil {
		stop() // 不等待已开始的回调；原槽已冻结，迟到回调不会影响新场。
	}
	close(s.released)
	if command != nil {
		cause = errors.Join(command.retireErr, cause)
		if cause == nil {
			cause = errExecutorSessionClosed
		}
		e.observeCommand(s, command, executorReply{err: cause}, !command.running)
		command.reply <- executorReply{err: cause}
	}
	if opened != nil {
		if cause == nil {
			cause = errExecutorSessionClosed
		}
		opened <- cause
	}
}
