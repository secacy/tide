package wsclient

import (
	"errors"
	"time"
)

// v2CancelState 聚合单次 Run 独占的主动取消状态，仅由协调者读写。
type v2CancelState struct {
	signal     <-chan struct{} // 本次 Run 独占；观察一次后置 nil。
	deadline   time.Time       // 包含在途写和确认的固定期限。
	dispatched bool            // 已交给唯一 writer，不得重复派发。
	written    bool            // 仅实际写回执推进。
	confirmed  bool            // 仅同代 cancelled 推进。
}

// pollCancellation 在派发前检查意图，防止已有信号被持续输入饿死。
func (r *v2ClientRun) pollCancellation() error {
	select {
	case <-r.cancellation.signal:
		return r.beginCancellation()
	default:
		return nil
	}
}

// beginCancellation 仅协调者调用；无附着连接时本地退出，不为取消拨号。
// 置nil防止重复信号忙循环；已核实completed继续正常确认。
func (r *v2ClientRun) beginCancellation() error {
	r.cancellation.signal = nil
	if r.state.completed {
		return nil
	}
	if r.phase != v2Streaming || r.current == nil || r.current.closing {
		return errors.Join(ErrV2Canceled, ErrV2CancelUnconfirmed)
	}
	r.phase = v2Cancelling
	r.cancellation.deadline = time.Now().Add(r.client.cfg.WriteTimeout)
	return nil
}
