package realasr

import (
	"context"
	"errors"
	"fmt"
	"sync"
)

// Executor 管理常驻模型与内部会话的生命周期，通过 StartExecutor 创建。
// 原生后端通过同步 Engine 代理调用；不承担 Worker/RPC 接入。
// 使用后不能复制；模型与流的所有后端调用只在 run goroutine 中执行。
type Executor struct {
	mu                  sync.Mutex // 登记、控制标志及终态；不覆盖后端调用或等待。
	cfg                 ExecutorConfig
	accepting           bool
	closed              bool
	abortCause          error
	failureErr          error
	exitErr             error // done 关闭前冻结，之后不再修改。
	slots               []*executorSlot
	wake                chan struct{} // 容量 1，只提示重新扫描。
	done                chan struct{}
	failed              chan struct{}
	retainedSampleBytes uint64 // mu 保护，包含正在执行的 Accept 副本。
	nextSessionID       uint64
	nextCommandID       uint64
}

// StartExecutor 校验后由唯一执行者创建模型，Ready 后才交给调用者。
// 初始化调用无法硬中断；取消/失败时等实际回滚后再返回 nil 和错误。
// 成功返回后 ctx 不再控制执行器寿命；调用者负责 StopAccepting/Abort 与 Wait。
func StartExecutor(ctx context.Context, cfg ExecutorConfig, factory SharedModelFactory) (*Executor, error) {
	if ctx == nil {
		return nil, errors.New("executor startup context is nil")
	}
	if factory == nil {
		return nil, errors.New("shared model factory is nil")
	}
	if err := validateExecutorConfig(cfg); err != nil {
		return nil, err
	}
	if err := executorContextError(ctx); err != nil {
		return nil, err
	}
	e := &Executor{
		cfg: cfg, slots: make([]*executorSlot, cfg.MaxSessions),
		wake: make(chan struct{}, 1), done: make(chan struct{}), failed: make(chan struct{}),
	}
	started := make(chan error, 1)
	go e.run(ctx, factory, started)
	if err := <-started; err != nil {
		<-e.done
		return nil, err
	}
	return e, nil
}

// StopAccepting 与会话登记互斥；不取消已接纳场。
// 最后一场实际退出后，owner 自动关闭模型。
func (e *Executor) StopAccepting() {
	e.mu.Lock()
	e.accepting = false
	e.mu.Unlock()
	e.notify()
}

// Abort 标记所有存活场退出，不调用后端、不等待模型或流。
// nil 使用 ErrExecutorAborted；重复调用保留第一个显式中止原因。
func (e *Executor) Abort(cause error) {
	if cause == nil {
		cause = ErrExecutorAborted
	}
	e.mu.Lock()
	if !e.closed {
		e.accepting = false
		if e.abortCause == nil {
			e.abortCause = cause
		}
		for _, s := range e.slots {
			if s != nil {
				e.markRetiringLocked(s, e.abortCause)
			}
		}
	}
	e.mu.Unlock()
	e.notify()
}

// Failed 在共享模型故障决定形成时关闭，早于可能阻塞的实际清理。
// 普通停止、RPC 取消和显式 Abort 不会关闭它；服务层须独立处理网络取消。
func (e *Executor) Failed() <-chan struct{} { return e.failed }

// Wait 只观察实际退出。等待超时不会 Abort，也不会提前释放任何资源。
// 已观察到 done 时优先返回冻结结果，即使传入 ctx 同时已经取消。
func (e *Executor) Wait(ctx context.Context) error {
	if ctx == nil {
		return errors.New("executor wait context is nil")
	}
	select {
	case <-e.done:
		return e.exitError()
	default:
	}
	select {
	case <-e.done:
		return e.exitError()
	case <-ctx.Done():
		select {
		case <-e.done:
			return e.exitError()
		default:
			return executorContextError(ctx)
		}
	}
}

func (e *Executor) exitError() error {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.exitErr
}

func (e *Executor) notify() {
	select {
	case e.wake <- struct{}{}:
	default:
	}
}

func (e *Executor) run(ctx context.Context, factory SharedModelFactory, started chan<- error) {
	model, err := factory(ctx)
	if err == nil && executorIsNil(model) {
		err = fmt.Errorf("%w: factory returned nil model", ErrExecutorFault)
	}
	if ctxErr := executorContextError(ctx); ctxErr != nil {
		err = errors.Join(ctxErr, err)
	}
	if err != nil {
		// 防御违规工厂返回的非 nil 模型；合法工厂失败应已清理部分资源。
		if !executorIsNil(model) {
			model.Close()
		}
		e.finish(err)
		started <- err
		return
	}
	e.mu.Lock()
	e.accepting = true
	e.mu.Unlock()
	started <- nil

	next := 0 // owner 独占；每次选择后移动，不连续排空同一个场。
	for {
		s, command, retire, drained := e.nextSession(&next)
		if drained {
			model.Close()
			e.mu.Lock()
			err = errors.Join(e.abortCause, e.failureErr)
			e.finishLocked(err)
			e.mu.Unlock()
			return
		}
		if s == nil {
			<-e.wake
			continue
		}
		if retire {
			e.releaseSession(s)
		} else if command != nil {
			e.runCommand(model, s, command)
		} else {
			e.createSessionStream(model, s)
		}
	}
}

func (e *Executor) finish(err error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.finishLocked(err)
}

func (e *Executor) finishLocked(err error) {
	e.accepting = false
	e.closed = true
	e.exitErr = err
	close(e.done)
}

// failModel 先发布故障，再让 owner 串行执行可能阻塞的流/模型关闭。
func (e *Executor) failModel(err error) {
	e.mu.Lock()
	if e.failureErr == nil {
		e.failureErr = fmt.Errorf("%w: %w", ErrExecutorFault, err)
		close(e.failed)
	}
	e.accepting = false
	for _, s := range e.slots {
		if s != nil {
			e.markRetiringLocked(s, e.failureErr)
		}
	}
	e.mu.Unlock()
	e.notify()
}
