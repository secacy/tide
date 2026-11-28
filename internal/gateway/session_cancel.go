package gateway

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// ErrSessionCanceled 表示服务器已接纳业务取消，保留标准取消身份。
// 不表示客户端收到确认，也不表示远端模型名额已实际归还。
var ErrSessionCanceled = fmt.Errorf("session explicitly canceled: %w", context.Canceled)

// requestCancel 仅允许当前附着代取消；成功后恢复资格已撤销。
// 请求交付后的唯一回复不因请求ctx随后取消而回滚；不等待native释放。
func (s *resumableSession) requestCancel(ctx context.Context, generation uint64) error {
	return s.submitControl(ctx, controlCancel, generation).err
}

// finishCancellation 在原RPC已取消、恢复资格已关闭后等待唯一writer的确认。
// 总预算包括原在途写；期间拒绝所有业务操作，避免阻塞晚到的命令提交者。
// 超时/确认失败仍结束会话，外层继续取消并等待实际I/O及缓冲清理。
func (s *resumableSession) finishCancellation(ctx context.Context, connections *sessionConnections) error {
	if connections == nil || connections.current == nil {
		return ErrSessionCanceled
	}
	a := connections.current
	close(a.cancelRequested)
	deadline := time.Now().Add(a.writer.config.writeTimeout)
	timer := time.NewTimer(time.Until(deadline))
	defer timer.Stop()
	stopCause := func() error {
		if err := context.Cause(ctx); err != nil {
			return err
		}
		if err := context.Cause(a.ctx); err != nil {
			return err
		}
		if !time.Now().Before(deadline) {
			return ErrResultWriteTimeout
		}
		return nil
	}
	for {
		if err := stopCause(); err != nil {
			return errors.Join(ErrSessionCanceled, err)
		}
		select {
		case err := <-a.cancelReceipt:
			return errors.Join(ErrSessionCanceled, err, stopCause())
		case <-ctx.Done():
			return errors.Join(ErrSessionCanceled, context.Cause(ctx))
		case <-a.ctx.Done():
			return errors.Join(ErrSessionCanceled, context.Cause(a.ctx))
		case <-timer.C:
			return errors.Join(ErrSessionCanceled, ErrResultWriteTimeout)
		case cmd := <-s.commands:
			if err := stopCause(); err != nil {
				cmd.reply <- sessionControlResult{err: ErrSessionCanceled}
				return errors.Join(ErrSessionCanceled, err)
			}
			// 同代重复取消仅确认已有事实；旧代不能借此获得取消授权。
			err := ErrSessionCanceled
			if cmd.kind == controlCancel {
				if cmd.generation == a.generation {
					err = nil
				} else {
					err = errSessionGenerationMismatch
				}
			}
			cmd.reply <- sessionControlResult{err: err}
		}
	}
}
