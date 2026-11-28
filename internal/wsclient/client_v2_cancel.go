package wsclient

import (
	"errors"
	"time"
)

// pollCancellation 在派发前检查意图，防止已有信号被持续输入饿死。
func (r *v2ClientRun) pollCancellation() error {
	select {
	case <-r.cancelSignal:
		return r.beginCancellation()
	default:
		return nil
	}
}

// beginCancellation 仅协调者调用；无附着连接时本地退出，不为取消拨号。
// 置nil防止重复信号忙循环；已核实completed继续正常确认。
func (r *v2ClientRun) beginCancellation() error {
	r.cancelSignal = nil
	if r.state.completed {
		return nil
	}
	if r.phase != v2Streaming || r.current == nil || r.current.closing {
		return errors.Join(ErrV2Canceled, ErrV2CancelUnconfirmed)
	}
	r.phase = v2Cancelling
	r.cancelDeadline = time.Now().Add(r.client.cfg.WriteTimeout)
	return nil
}
