package realasr

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/bits"
	"reflect"
	"time"
)

// SharedModel 由执行器的唯一 goroutine 调用，不承诺任意并发调用安全。
// 模型的寿命独立于每场 stream；全部 stream 实际关闭后才能 Close 模型。
type SharedModel interface {
	// OpenStream 创建本场首段的独立状态。返回的 Engine.Close 只释放流。
	// ctx 属于该场；调用可能无法中断。失败自行清理部分资源并返回 nil。
	// 错误若含 ErrExecutorFault，总是按共享故障处理，不能被同时取消掩盖。
	OpenStream(ctx context.Context) (Engine, error)
	Close()
}

// SharedModelFactory 在唯一执行者中创建模型，失败自行清理部分资源。
// ctx 只用于初始化期间的合作取消；Ready 后不隐式控制执行器寿命。
type SharedModelFactory func(ctx context.Context) (SharedModel, error)

// ExecutorConfig 的全部限额必须显式设置；没有开发容量默认值。
type ExecutorConfig struct {
	MaxSessions            int    // 包括建流、存活及实际关闭中的会话。
	MaxChunkSamples        int    // 单次 Accept 的 float32 样本数上限。
	MaxRetainedSampleBytes uint64 // 命令副本有效载荷预算，包含在途块。
	MaxTextBytes           int    // 每条文本快照预算；缓存与回复不含原生指针。
	// FuseAcceptReady使Accept等待Accept+Ready整笔事务，默认false保持分离。
	// 仅为Ready/Result不推进就绪状态、且查询值在本流修改前稳定的后端开启。
	// 预取Ready失败立即由Accept返回，不将错误延迟到下次Ready。
	FuseAcceptReady bool
	Observe         func(ExecutorObservation) // 可选，owner 锁外调用；须快速有界，不得阻塞或重入 Open/Close/Wait/Engine 方法。
	SlowInjector    *SlowInjector             // 可选，默认 nil 零开销；仅测试/实验动态注入 Decode 降速。
}

// ExecutorObservation 记录一次命令的排队与执行边界，不含音频或文本。
// Skipped=true 表示退休撤销未执行命令，StartedAt 为零；均保留唯一终态。
// SessionID/CommandID 仅用于有界诊断，不应作为 Prometheus 标签。
type ExecutorObservation struct {
	SessionID, CommandID              uint64
	Kind                              string
	EnqueuedAt, StartedAt, FinishedAt time.Time
	Failed, Skipped                   bool
}

// ExecutorSnapshot 是调用瞬间的本地占用，不表示远端处理前缀或 RSS。
type ExecutorSnapshot struct {
	Sessions            int    // 包括建流、活动和实际关闭中的逻辑槽。
	QueuedCommands      int    // 尚未选中的普通命令，不含建流请求。
	RunningCommands     int    // 已选中而尚未交回的普通命令，至多一个。
	RetainedSampleBytes uint64 // 命令持有的 float32 有效载荷，不含模型内部状态。
}

var (
	ErrExecutorConfig        = errors.New("invalid executor configuration")
	ErrExecutorCapacity      = errors.New("executor session limit reached")
	ErrExecutorStopping      = errors.New("executor is stopping")
	ErrExecutorAborted       = errors.New("executor aborted")
	ErrExecutorFault         = errors.New("shared model fault")
	ErrExecutorInput         = errors.New("invalid executor audio input")
	ErrExecutorBudget        = errors.New("executor sample budget exhausted")
	ErrExecutorState         = errors.New("invalid executor stream state")
	ErrExecutorCommandBusy   = errors.New("executor command already in flight")
	ErrExecutorText          = errors.New("invalid executor text snapshot")
	ErrExecutorSequence      = errors.New("executor diagnostic sequence exhausted")
	errExecutorSessionClosed = errors.New("executor session is closed")
)

func validateExecutorConfig(cfg ExecutorConfig) error {
	if cfg.MaxSessions <= 0 || cfg.MaxChunkSamples <= 0 || cfg.MaxTextBytes <= 0 {
		return fmt.Errorf("%w: session, chunk and text limits must be positive", ErrExecutorConfig)
	}
	// 同时检查样本字节、所有会话的理论载荷以及槽数组的 int 算术。
	if cfg.MaxChunkSamples > math.MaxInt/4 || cfg.MaxSessions > math.MaxInt/(bits.UintSize/8) {
		return fmt.Errorf("%w: limit arithmetic overflow", ErrExecutorConfig)
	}
	chunkBytes := cfg.MaxChunkSamples * 4
	if cfg.MaxSessions > math.MaxInt/chunkBytes {
		return fmt.Errorf("%w: aggregate sample limit overflow", ErrExecutorConfig)
	}
	if cfg.MaxRetainedSampleBytes < uint64(chunkBytes) {
		return fmt.Errorf("%w: sample budget cannot hold one maximum chunk", ErrExecutorConfig)
	}
	return nil
}

// executorIsNil 也拒绝接口中带类型的 nil；不能对这些对象调用原生方法。
func executorIsNil(v any) bool {
	if v == nil {
		return true
	}
	r := reflect.ValueOf(v)
	switch r.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return r.IsNil()
	default:
		return false
	}
}

// executorContextError 保留标准取消身份和可选的应用取消原因。
func executorContextError(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		cause := context.Cause(ctx)
		if cause != nil && cause != err {
			return errors.Join(err, cause)
		}
		return err
	}
	return nil
}
