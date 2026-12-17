package realasr

import (
	"context"
	"errors"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// modelFailure 保留可操作的分类，提示固定，不回显后端错误或识别文本。
func modelFailure(err error, message string) error {
	code := codes.Internal
	switch {
	case errors.Is(err, ErrExecutorFault), errors.Is(err, ErrExecutorStopping), errors.Is(err, ErrExecutorAborted), errors.Is(err, ErrExecutorSequence):
		code = codes.Unavailable
	case errors.Is(err, ErrExecutorCapacity), errors.Is(err, ErrExecutorBudget):
		code = codes.ResourceExhausted
	case errors.Is(err, context.Canceled):
		code = codes.Canceled
	case errors.Is(err, context.DeadlineExceeded):
		code = codes.DeadlineExceeded
	case errors.Is(err, ErrExecutorInput):
		code = codes.InvalidArgument
	}
	return status.Error(code, message)
}

// terminalErrorReporter 是支持在 Close 后上报异步清理终态的 Engine 可选接口。
type terminalErrorReporter interface {
	terminalError() error
}

// fenceEngine 是支持有序执行栅栏的 SegmentedEngine 可选接口（Replay 模式必需）。
type fenceEngine interface {
	Fence() error
}

// finishEngine 始终等待实际 Close，只有原流程成功时才补充清理终态。
// 共享代理直接交给 Worker，避免外部包装丢失包内 terminalError 方法。
func finishEngine(engine Engine, runErr *error) {
	engine.Close()
	if *runErr != nil {
		return
	}
	if reporter, ok := engine.(terminalErrorReporter); ok {
		if err := reporter.terminalError(); err != nil {
			*runErr = modelFailure(err, "model session cleanup failed")
			return
		}
	}
}
