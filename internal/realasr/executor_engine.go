package realasr

import (
	"context"
	"sync"
)

// executorEngine 不暴露原生句柄。普通方法要求串行调用，意外重入明确失败；
// Close 可重复/并发，设置退休并等待实际关闭，不与原生调用并发销毁。
type executorEngine struct {
	executor             *Executor
	slot                 *executorSlot
	mu                   sync.Mutex // 保护重入/关闭、文本/Ready缓存及Decode许可，不覆盖等待或后端调用。
	busy, closed, cached bool
	text                 string
	prefetchedReadyValid bool // h.mu: one unconsumed value; false is a valid value.
	prefetchedReady      bool // h.mu: meaningful only while prefetchedReadyValid.
	decodeAllowed        bool // h.mu: explicit Ready returned true since last mutation attempt.
}

var _ SegmentedEngine = (*executorEngine)(nil)

// Open 不等待别人归还名额，只等待已预留的本场建流及必要回滚。
// 返回的 Engine 只拥有本场状态，调用方最终须 Close。
func (e *Executor) Open(ctx context.Context) (SegmentedEngine, error) {
	s, err := e.openSession(ctx)
	if err != nil {
		return nil, err
	}
	return &executorEngine{executor: e, slot: s}, nil
}

func (h *executorEngine) begin() error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return errExecutorSessionClosed
	}
	if h.busy {
		return ErrExecutorCommandBusy
	}
	h.busy = true
	return nil
}

func (h *executorEngine) end() { h.mu.Lock(); h.busy = false; h.mu.Unlock() }

func (h *executorEngine) invoke(kind executorCommandKind, samples []float32) executorReply {
	if err := h.begin(); err != nil {
		return executorReply{err: err}
	}
	defer h.end()
	if kind == executorResult {
		if err := h.executor.sessionError(h.slot); err != nil {
			h.clearCache()
			if h.executor.cfg.FuseAcceptReady {
				h.mu.Lock()
				h.clearReadyLocked()
				h.mu.Unlock()
			}
			return executorReply{err: err}
		}
		h.mu.Lock()
		cached, text := h.cached, h.text
		h.cached, h.text = false, ""
		h.mu.Unlock()
		if cached {
			return executorReply{text: text}
		}
	} else if kind != executorReady {
		h.clearCache()
	}
	if h.executor.cfg.FuseAcceptReady {
		if result, handled := h.prepareFusedCommand(kind); handled {
			return result
		}
		if kind == executorAccept {
			kind = executorAcceptReady
		}
	}
	result := h.executor.submit(h.slot, kind, samples)
	if h.executor.cfg.FuseAcceptReady {
		h.mu.Lock()
		if result.err != nil || h.closed {
			h.clearReadyLocked()
		} else {
			switch kind {
			case executorAcceptReady:
				h.prefetchedReadyValid, h.prefetchedReady = true, result.ready
			case executorReady:
				h.decodeAllowed = result.ready
			}
		}
		h.mu.Unlock()
	}
	if kind == executorStart && result.err == nil {
		// 回复与调用方收到之间也可能取消，失败时等晚到流实际关闭。
		if err := h.executor.sessionError(h.slot); err != nil {
			<-h.slot.released
			return executorReply{err: err}
		}
	}
	if kind == executorDecode && result.err == nil {
		h.mu.Lock()
		if !h.closed {
			h.cached, h.text = true, result.text
		}
		h.mu.Unlock()
	}
	return result
}

func (h *executorEngine) clearCache() {
	h.mu.Lock()
	h.cached, h.text = false, ""
	h.mu.Unlock()
}

// clearReadyLocked invalidates readiness and explicit Decode permission.
// h.mu must be held; this never touches owner state or the text snapshot.
func (h *executorEngine) clearReadyLocked() {
	h.prefetchedReadyValid, h.prefetchedReady, h.decodeAllowed = false, false, false
}

// takePrefetchedReady consumes at most one value after the caller has checked
// sessionError. A miss clears any previous Decode permission before querying.
func (h *executorEngine) takePrefetchedReady() (hit, ready bool, err error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		h.clearReadyLocked()
		return false, false, errExecutorSessionClosed
	}
	hit, ready = h.prefetchedReadyValid, h.prefetchedReady
	h.clearReadyLocked()
	if hit {
		h.decodeAllowed = ready
	}
	return hit, ready, nil
}

// prepareFusedCommand runs only after begin and without holding h.mu. A local
// result has the same busy/end protection as a queued operation. In particular,
// eager owner readiness cannot authorize Decode before an explicit Ready call.
func (h *executorEngine) prepareFusedCommand(kind executorCommandKind) (executorReply, bool) {
	if kind == executorReady || kind == executorDecode {
		if err := h.executor.sessionError(h.slot); err != nil {
			h.mu.Lock()
			h.clearReadyLocked()
			h.mu.Unlock()
			return executorReply{err: err}, true
		}
	}
	if kind == executorReady {
		hit, ready, err := h.takePrefetchedReady()
		return executorReply{ready: ready, err: err}, hit || err != nil
	}
	switch kind {
	case executorAccept, executorDecode, executorFinish, executorRelease, executorStart:
		h.mu.Lock()
		allowed, closed := h.decodeAllowed, h.closed
		h.clearReadyLocked()
		h.mu.Unlock()
		if closed {
			return executorReply{err: errExecutorSessionClosed}, true
		}
		if kind == executorDecode && !allowed {
			return executorReply{err: ErrExecutorState}, true
		}
	}
	return executorReply{}, false
}

// Accept 复制并提交一个有界样本块；实际命令返回后才归还预算。
// FuseAcceptReady开启时命令包括预取Ready，任一步失败均在此返回。
func (h *executorEngine) Accept(samples []float32) error {
	return h.invoke(executorAccept, samples).err
}

// Ready 查询本流下一步是否可执行，结果供随后 Decode 验证。
func (h *executorEngine) Ready() (bool, error) {
	r := h.invoke(executorReady, nil)
	return r.ready, r.err
}

// Decode 在同一次轮转中解码一步并捕获快照，不包含网络发送。
func (h *executorEngine) Decode() error { return h.invoke(executorDecode, nil).err }

// Result 优先消费一次性快照，缺失/失效时向 owner 申请当前状态。
func (h *executorEngine) Result() (string, error) {
	r := h.invoke(executorResult, nil)
	return r.text, r.err
}

// Finish 正常封口，仍允许后续 Ready/Decode 排空。
func (h *executorEngine) Finish() error { return h.invoke(executorFinish, nil).err }

// ReleaseSegment 同步关闭当前原生流，保留逻辑槽和共享模型。
// 无错误返回接口，失败通过退休后的 terminalError 冻结。
func (h *executorEngine) ReleaseSegment() {
	if err := h.invoke(executorRelease, nil).err; err != nil {
		h.executor.requestRetire(h.slot, err)
		<-h.slot.released
	}
}

// StartSegment 在空段状态建新流，取消/失败时先完成实际回滚。
func (h *executorEngine) StartSegment() error { return h.invoke(executorStart, nil).err }

// Close 立即使本地缓存失效，再等 owner 释放本场资源；可重复/并发调用。
func (h *executorEngine) Close() {
	h.mu.Lock()
	h.closed, h.cached, h.text = true, false, ""
	h.clearReadyLocked()
	h.mu.Unlock()
	h.executor.closeSession(h.slot)
}

// terminalError 只在 Close/released 后使用，为 Worker 接入保留清理终态。
func (h *executorEngine) terminalError() error { return h.slot.terminalError() }

// Fence passes through the unique owner even when no segment is open. It does
// not inspect or discard model caches and never uses the prefetched Ready cache.
func (h *executorEngine) Fence() error { return h.invoke(executorFence, nil).err }
