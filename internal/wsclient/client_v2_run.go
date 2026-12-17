package wsclient

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/coder/websocket"
	"github.com/secacy/tide-artisan/internal/wsprotocol"
)

// v2RunPhase 不代替实际清理完成；所有阶段均由整场协调者独占。
type v2RunPhase uint8

const (
	v2Handshaking v2RunPhase = iota // 初始 start 或后续 resume。
	v2Streaming                     // 当前连接可处理业务。
	v2Closing                       // 旧连接退出中；继续采集，不开启新 Dial。
	v2Backoff                       // 有限等待期间继续采集。
	v2Finishing                     // 已核实完成，仅等待最终确认。
	v2Cancelling                    // 仅发送cancel并等确认，不再应用结果或自动恢复。
)

// v2RunDeadlines 保存整场级别的完成与最终确认绝对期限。
type v2RunDeadlines struct {
	completion time.Time // 第一次 end 授权设置，跨连接固定。
	final      time.Time // Completed 后最终确认的固定总窗口。
}

// v2ClientRun 拥有整场资源；只由调用 Run 的 goroutine 读写。
// 子任务只读取固定 I/O 依赖，通过有界事件或 done 发布结果，不访问运行状态。
type v2ClientRun struct {
	client       *V2Client
	ctx          context.Context
	cancel       context.CancelFunc
	dial         v2Dialer
	onResult     V2ResultHandler
	state        *v2ClientState
	phase        v2RunPhase
	attempt      *v2HandshakeAttempt // 至多一个候选，交接前始终有可追踪的拥有者。
	current      *v2ClientConnection // 包含尚未退出的旧连接。
	capture      v2SourceCapture
	recovery     v2RecoveryState
	deadlines    v2RunDeadlines
	cancellation v2CancelState
	observer     v2RunObserver
	resumed      int
	ackWritten   bool // 实际 completed_ack Write 成功，不证明远端已处理。
}

// newV2Run 创建独占状态；调用方从此负责 cleanup，包含握手失败。
func (c *V2Client) newV2Run(ctx context.Context, source io.ReadCloser) (*v2ClientRun, error) {
	state, err := newV2ClientState(c.cfg.MaxReplayBytes, c.cfg.MaxReplayChunks)
	if err != nil {
		return nil, err
	}
	runCtx, cancel := context.WithCancel(ctx)
	return &v2ClientRun{
		client:   c,
		ctx:      runCtx,
		cancel:   cancel,
		onResult: c.cfg.OnResult,
		state:    state,
		capture:  v2SourceCapture{source: source},
		recovery: newV2RecoveryState(c.cfg.Resume),
		observer: newV2RunObserver(c.cfg),
		dial: func(ctx context.Context, url string) (v2ManagedConnection, *http.Response, error) {
			conn, response, err := websocket.Dial(ctx, url, nil)
			if conn == nil {
				return nil, response, err
			}
			return conn, response, err
		},
	}, nil
}

// startHandshake 构造独立身份快照；resume 的预算包含此前清理与退避。
func (r *v2ClientRun) startHandshake(resume bool) {
	now := time.Now()
	var request any = wsprotocol.StartMessage{Type: wsprotocol.MessageTypeStart, Version: "v2"}
	if resume {
		r.recordResumeAttempt(now)
		request = wsprotocol.ResumeMessage{
			Type:        wsprotocol.MessageTypeResume,
			Version:     "v2",
			SessionID:   r.state.sessionID,
			ResumeToken: r.state.resumeToken,
			AppliedSeq:  r.state.appliedSeq,
		}
	}
	deadline := earlierV2(now.Add(r.client.cfg.HandshakeTimeout), r.recovery.deadline, r.deadlines.completion)
	r.attempt = r.client.startV2Handshake(r.ctx, request, deadline, r.dial)
	r.phase = v2Handshaking
	r.recovery.backoffUntil = time.Time{}
}

// coordinate 始终留在 Run 调用者 goroutine；握手和清理等待不阻塞源事件处理。
func (r *v2ClientRun) coordinate() (runErr error) {
	defer func() {
		if r.phase == v2Cancelling {
			if !errors.Is(runErr, ErrV2Canceled) {
				runErr = errors.Join(ErrV2Canceled, runErr)
			}
			if !r.cancellation.confirmed {
				runErr = errors.Join(ErrV2CancelUnconfirmed, runErr)
			}
		}
	}()
	timer := time.NewTimer(time.Hour)
	timer.Stop()
	defer timer.Stop()
	for {
		if err := r.pollCancellation(); err != nil {
			return err
		}
		if r.cancellation.confirmed && r.cancellation.written {
			return ErrV2Canceled
		}
		if err := r.checkBudget(); err != nil {
			return err
		}
		if r.phase == v2Backoff && !time.Now().Before(r.recovery.backoffUntil) {
			if !r.resumeAttemptAllowed(time.Now()) {
				return errors.Join(ErrV2RecoveryExhausted, r.recovery.lastErr)
			}
			r.startHandshake(true)
		}
		if err := r.dispatch(); err != nil {
			return err
		}
		inputs, reads, receipts, closed, handshakeDone := r.activeChannels()
		var wake <-chan time.Time
		timer.Stop()
		if next := r.nextDeadline(); !next.IsZero() {
			timer.Reset(time.Until(next))
			wake = timer.C
		}
		select {
		case <-r.ctx.Done():
			return r.ctx.Err()
		case <-r.cancellation.signal:
			if err := r.beginCancellation(); err != nil {
				return err
			}
		case <-wake:
		case event := <-inputs:
			if err := r.checkBudget(); err != nil {
				return err
			}
			if err := r.acceptSource(event); err != nil {
				return err
			}
		case event := <-reads:
			if err := r.checkBudget(); err != nil {
				return err
			}
			if err := r.acceptRead(event); err != nil {
				return err
			}
		case receipt := <-receipts:
			done, err := r.handleWriteReceipt(receipt)
			if err != nil {
				return err
			}
			if done {
				return nil
			}
		case <-closed:
			if err := r.handleConnectionClosed(); err != nil {
				return err
			}
		case <-handshakeDone:
			if err := r.handleHandshakeDone(); err != nil {
				return err
			}
		}
	}
}

func (r *v2ClientRun) activeChannels() (
	inputs <-chan v2SourceEvent,
	reads <-chan v2ReadEvent,
	receipts <-chan v2WriteReceipt,
	closed <-chan struct{},
	handshakeDone <-chan struct{},
) {
	inputs = r.capture.input
	switch r.phase {
	case v2Streaming:
		reads = r.current.readEvents
		receipts = r.current.writeReceipts
	case v2Finishing:
		receipts = r.current.writeReceipts
		inputs = nil
	case v2Cancelling:
		reads, receipts = r.current.readEvents, r.current.writeReceipts
		inputs = nil
	case v2Closing:
		closed = r.current.done
	}
	if r.attempt != nil {
		handshakeDone = r.attempt.done
	}
	return inputs, reads, receipts, closed, handshakeDone
}

func (r *v2ClientRun) nextDeadline() time.Time {
	if r.phase == v2Cancelling {
		return r.cancellation.deadline
	}
	completion := r.deadlines.completion
	if r.state.completed {
		completion = time.Time{}
	}
	return earlierV2(completion, r.deadlines.final, r.recovery.deadline, r.recovery.backoffUntil)
}

func (r *v2ClientRun) handleWriteReceipt(receipt v2WriteReceipt) (completed bool, err error) {
	r.observeWrite(receipt)
	if receipt.kind == v2WriteCompletedAck && receipt.err == nil {
		r.ackWritten = true
	}
	if err := r.checkBudget(); err != nil {
		return false, err
	}
	r.current.writerBusy = false
	if receipt.err != nil {
		if r.phase == v2Cancelling {
			return false, receipt.err
		}
		return false, r.recover(v2AttemptFailure{
			kind: v2AttemptTransport,
			err:  fmt.Errorf("write v2 stream: %w", receipt.err),
		})
	}
	if receipt.kind == v2WriteResultAck {
		r.current.lastResultAckWritten = receipt.seq
	}
	if receipt.kind == v2WriteCompletedAck {
		return true, nil
	}
	return false, nil
}

func (r *v2ClientRun) handleConnectionClosed() error {
	if err := r.checkBudget(); err != nil {
		return err
	}
	closedConnection := r.current
	select {
	case receipt := <-closedConnection.writeReceipts:
		r.observeWrite(receipt)
	default:
	}
	r.current = nil
	if closedConnection.closeErr != nil {
		return closedConnection.closeErr
	}
	r.phase = v2Backoff
	r.recovery.backoffUntil = time.Now() // 首次恢复无需退避。
	return nil
}

func (r *v2ClientRun) handleHandshakeDone() error {
	if err := r.checkBudget(); err != nil {
		return err
	} // attempt 仍持有候选，最终 cleanup 不会遗失。
	attempt := r.attempt
	if attempt.result.failure.err != nil {
		r.attempt = nil
		return r.recover(attempt.result.failure)
	}
	ready := attempt.result.ready
	resumed := r.state.generation != 0
	if err := r.state.acceptReady(ready); err != nil {
		return err
	}
	r.current = r.client.startV2Connection(r.ctx, attempt.result.conn, ready)
	attempt.result.conn = nil
	r.attempt = nil // socket 所有权转入 current。
	if resumed {
		r.resumed++
	}
	r.recovery.resetOnReady()
	r.phase = v2Streaming
	r.startCapture()
	return nil
}

// cleanup 只在整场退出调用一次；取消、关闭并等待全部拥有的资源。
func (r *v2ClientRun) cleanup() error {
	r.cancel()
	if r.attempt != nil {
		r.attempt.cancel()
	}
	if r.current != nil {
		r.current.beginClose()
	}
	cleanupErr := r.capture.close()
	if r.attempt != nil {
		<-r.attempt.done
		if r.attempt.result.conn != nil {
			cleanupErr = errors.Join(cleanupErr, closeV2Socket(r.attempt.result.conn))
		}
		// 失败清理中的错误同样不能因预算先到期而被丢弃。
		if r.attempt.result.failure.kind == v2AttemptTerminal {
			cleanupErr = errors.Join(cleanupErr, r.attempt.result.failure.err)
		}
	}
	if r.current != nil {
		<-r.current.done
		cleanupErr = errors.Join(cleanupErr, r.current.closeErr)
		select {
		case receipt := <-r.current.writeReceipts:
			r.observeWrite(receipt)
			if receipt.kind == v2WriteCompletedAck && receipt.err == nil {
				r.ackWritten = true
			}
		default:
		}
	}
	r.capture.wait()
	r.state.detach(r.state.generation)
	return cleanupErr
}

// observeWrite 统一处理取消回执状态与观测器写时间戳记录。
func (r *v2ClientRun) observeWrite(receipt v2WriteReceipt) {
	if receipt.kind == v2WriteCancel && receipt.err == nil {
		r.cancellation.written = true
	}
	r.observer.observeWrite(receipt)
}

// result 仅在协调及清理完成后读取，保留已知业务完成和实际写出事实。
func (r *v2ClientRun) result() V2RunResult {
	result := V2RunResult{
		Timings:              r.observer.timings,
		Completed:            r.state.completed,
		AppliedSeq:           r.state.appliedSeq,
		CompletionAckWritten: r.ackWritten,
		ResumeAttempts:       r.recovery.attempts,
		ResumedConnections:   r.resumed,
		CancelWritten:        r.cancellation.written,
		CancelConfirmed:      r.cancellation.confirmed,
		ResultLatencies:      r.observer.finishLatencies(),
	}
	if result.Completed {
		result.FinalOffset = r.state.audio.nextOffset
	}
	return result
}

// earlierV2 选出非零时间中的最早截止点，全部为零时返回零。
func earlierV2(times ...time.Time) time.Time {
	var result time.Time
	for _, at := range times {
		if !at.IsZero() && (result.IsZero() || at.Before(result)) {
			result = at
		}
	}
	return result
}
