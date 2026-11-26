package realasr

import "context"

// Engine 持有一次识别状态的同步操作与释放责任，由使用它的执行流程串行调用。
// 独占实现可以拥有模型；SharedModel 返回的实现只拥有本场 stream。
// 方法同步返回；不承诺正在执行的原生调用可以被强制取消。
type Engine interface {
	// Accept 接收非空的 16kHz 单声道样本。
	// 返回后不持有调用方的切片；必要的前置 padding 由实现负责。
	Accept(samples []float32) error

	// Ready 表示现在是否可以执行一步解码。
	// false 不等于所有原始音频已完成处理。
	Ready() (bool, error)

	// Decode 在 Ready=true 时同步执行一步解码。
	Decode() error

	// Result 返回当前片段的完整文本快照，可以为空。
	Result() (string, error)

	// Finish 正常结束当前模型流输入，提交尾部 padding 和结束标记。
	// 返回后仍需要执行剩余解码。
	Finish() error

	// Close 释放资源；只能在其他调用结束后执行，恰好调用一次。
	// 不补做正常输入刷新；调用者等实际返回后才能归还对应资源名额。
	Close()
}

// EngineFactory 成功时返回一个独立 Engine，并移交所有权。
// 成功时不得返回 nil 或带类型的 nil。
// 失败时自行清理部分资源，返回 nil 和错误。
// ctx 用于协作取消，不保证中断同步原生创建。
type EngineFactory func(ctx context.Context) (Engine, error)

// SegmentedEngine 在单场 RPC 内串行复用模型，逐段拥有不同模型流。
// 工厂成功返回时首段流已存在；不隐式创建后续流。
type SegmentedEngine interface {
	Engine

	// ReleaseSegment 同步释放当前流，保留模型；空流重复释放无操作。
	// 即使 ctx 已取消仍执行，不刷新、不发送 final、不创建下一流。
	// 正常路径由调用者保证已完成 Finish、尾部解码和 final 发送。
	ReleaseSegment()

	// StartSegment 要求旧流已释放、整场未关闭且 ctx 有效。
	// 成功后可提交新段音频；失败清理部分创建的流，调用者结束整场。
	// 原生创建不能硬取消，返回后仍须检查取消并清理。
	StartSegment() error
}

// SegmentedEngineFactory 成功移交独立模型和首段流，不返回动态 nil。
// 失败自行释放部分资源；ctx 不承诺中断同步原生创建。
type SegmentedEngineFactory func(ctx context.Context) (SegmentedEngine, error)
