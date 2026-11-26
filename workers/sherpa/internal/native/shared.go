package native

import (
	"context"

	"github.com/secacy/tide-artisan/internal/realasr"
)

// sharedModel 仅由 Executor owner 使用，不含 resident 的单会话守卫。
// 所有流必须实际 Close 后再 Close 模型，不承诺并发调用安全。
type sharedModel struct{ model *engine }

// NewSharedFactory 校验资源但不加载模型；工厂只在 owner 中初始化一次。
func NewSharedFactory(cfg Config) (realasr.SharedModelFactory, error) {
	cfg, err := validateConfig(cfg)
	if err != nil {
		return nil, err
	}
	return func(ctx context.Context) (realasr.SharedModel, error) {
		model, err := newRecognizer(ctx, cfg)
		if err != nil {
			return nil, err
		}
		return &sharedModel{model: model}, nil
	}, nil
}

func (m *sharedModel) OpenStream(ctx context.Context) (realasr.Engine, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if m.model.closed || m.model.recognizer == nil {
		return nil, errClosed
	}
	stream := &engine{ctx: ctx, recognizer: m.model.recognizer, retainRecognizer: true}
	if err := stream.StartSegment(); err != nil {
		stream.Close()
		return nil, err
	}
	return stream, nil
}

func (m *sharedModel) Close() { m.model.Close() }
