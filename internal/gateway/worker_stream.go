package gateway

import (
	"errors"

	asrv1 "github.com/secacy/tide-artisan/proto/tide/asr/v1"
)

// workerStream 是 Gateway 对生成的 gRPC Stream 的最小依赖。
//
// 这样测试可以构造受控的发送/接收行为，不需要每个测试都依赖真实进程。
type workerStream interface {
	Send(*asrv1.StreamingRecognizeRequest) error
	Recv() (*asrv1.StreamingRecognizeResponse, error)
	CloseSend() error
}

// ErrAudioBacklogExceeded 表示当前未确认处理音频量超过配置预算。
var ErrAudioBacklogExceeded = errors.New("audio backlog exceeded")

// ErrTailTimeout 表示合法输入结束后，未能在尾部预算内完成当前路径的等待。
var ErrTailTimeout = errors.New("tail timeout")

// ErrResultWriteTimeout 表示单条结果写回客户端超时。
var ErrResultWriteTimeout = errors.New("result write timeout")
