package gateway

import (
	"context"
	"errors"
	"time"
)

var errInvalidSessionControlCommand = errors.New("invalid session control command")

// sessionControlKind 表示控制循环支持的内部操作。
type sessionControlKind uint8

const (
	controlResume           sessionControlKind = iota // 尝试恢复连接，成功返回新代次。
	controlDetach                                     // 报告某代次连接断开。
	controlClose                                      // 结束恢复资格并退出控制循环。
	controlAudio                                      // 接纳当前代次的一块音频。
	controlEnd                                        // 接纳当前代次的输入终点。
	controlTakeResult                                 // 取出下一条结果并建立当前代写入授权。
	controlResultWritten                              // 报告当前代已授权结果写入成功，不释放保留结果。
	controlResultAck                                  // 接纳客户端累计应用确认，释放已确认前缀。
	controlResumeConnection                           // 同一提交中接纳恢复位置、切换代次并安装候选连接。
	controlConnectionReady                            // 查询当前 attached 代次的只读 ready 快照。
	controlCompletion                                 // 取得固定完成范围并授权本代发送。
	controlCompletionAck                              // 接纳整场确认，结束协调循环。
	controlCancel                                     // 当前附着代主动放弃；关闭恢复资格并取消原 RPC。
)

// sessionControlCommand 表示一次不可复用的内部控制请求。
type sessionControlCommand struct {
	kind       sessionControlKind          // 本次操作。
	ctx        context.Context             // 请求取消信号，仅在处理前检查。
	generation uint64                      // detach/audio/end/ready、完成与结果操作的固定连接代次。
	reply      chan<- sessionControlResult // 独立、容量为 1，循环只发送一次。
	offset     uint64                      // audio 起点、end/completed_ack 最终位置。
	payload    []byte                      // 仅 audio 使用；从请求开始到回复前只读，调用方不得修改。
	receivedAt time.Time                   // 仅 audio 使用；WS 读到音频帧的时刻。
	resultSeq  uint64                      // resume 已应用位置，written/ack 序号，completed_ack 最后序号。
	candidate  *connectionCandidate        // 仅 controlResumeConnection 使用；命令成功以前仍由提交者负责关闭。
}

// sessionControlResult 是某次控制操作的确定结果。
// 零代次用于失败或非恢复操作；detached=false,nil 表示无需改变状态。
type sessionControlResult struct {
	generation uint64             // resume 成功时的新连接代次。
	detached   bool               // detach 是否实际将当前连接改为断开保留。
	err        error              // 状态错误、请求取消或控制循环终止原因。
	accepted   bool               // 本次是否新接纳；完整重发或重复 end 为 false。
	nextOffset uint64             // 回复时 Gateway 已连续接纳的位置，不代表 Worker 处理位置。
	offer      resultOffer        // take 成功时的快照，available 可以为 false。
	handled    bool               // written 是否接纳了当前代的匹配报告。
	advanced   bool               // ACK 是否使累计确认前进；重复/旧 ACK 为 false。
	ready      connectionReady    // ready 命令成功时的一致值快照，不产生结果写入授权。
	completion completionSnapshot // completion 命令成功时的固定范围。
}

// sessionCoordinator 串行拥有单场逻辑会话的恢复、输入、Worker 事件、连接与期限状态。
// 所有字段仅由 run 所在 goroutine 独占读写，不跨越协程共享。
type sessionCoordinator struct {
	session     *resumableSession
	ctx         context.Context
	now         func() time.Time
	worker      *sessionWorker
	connections *sessionConnections

	wakeTimer         *time.Timer
	wakeC             <-chan time.Time
	tailDeadline      time.Time
	statusDeadline    time.Time
	retentionDeadline time.Time
	inputDeadline     time.Time // 当前代等待新音频的绝对期限；零值禁用，由协调者独占。

	recvDone    <-chan struct{}
	recvEvents  <-chan workerReceiveEvent
	uploadPhase sessionUploadPhase
	pending     workerUploadCommand
	recvEOF     bool // Recv EOF 和 CloseSend 成功可能以任意顺序被协调者观察。
}

// runControl 由生命周期拥有者恰好启动一次，串行处理控制命令。
// ctx 属于逻辑会话生命周期，不能绑定任意一条客户端连接。
// now 获取当前时间，生产传 time.Now；须与 Timer 时钟一致推进且不得阻塞。
// ctx 和 now 必须非 nil。循环退出前关闭恢复资格，再关闭 controlDone。
// 本步不操作网络、注册表或准入。
// detached 状态下由控制循环独占恢复期限 Timer；
// Timer 仅负责唤醒，实际过期判断仍由 resumeState 完成。
func (s *resumableSession) runControl(ctx context.Context, now func() time.Time) {
	_ = s.runCoordinator(ctx, now, nil, nil)
}

// runCoordinator 串行拥有连接恢复、输入、Worker 事件与结果保留状态。
// worker=nil 保留纯控制行为；退出时关闭恢复资格与 controlDone。
// connections=nil 为部件模式；非 nil 时管理固定连接事件与候选安装。
// 不在循环内等待 I/O/CloseNow；收尾由外层运行器等待，controlDone 不代表资源释放。
func (s *resumableSession) runCoordinator(
	ctx context.Context,
	now func() time.Time,
	worker *sessionWorker,
	connections *sessionConnections,
) error {
	if ctx == nil {
		panic("gateway: nil session control context")
	}
	if now == nil {
		panic("gateway: nil session control clock")
	}

	coord := &sessionCoordinator{
		session:     s,
		ctx:         ctx,
		now:         now,
		worker:      worker,
		connections: connections,
		uploadPhase: uploadIdle,
	}
	if worker != nil {
		coord.recvDone = worker.receiver.done
		coord.recvEvents = worker.receiver.events
	}
	return coord.run()
}

func (c *sessionCoordinator) run() (terminalError error) {
	defer func() {
		if code := sessionFailureCode(terminalError); code != "" {
			c.session.finishFailure(c.ctx, c.connections, code)
		}
		c.stopWakeTimer()
		c.session.resume.close()

		// 最终退出只关闭当前通知，不再创建下一代 channel。
		if c.worker != nil && c.worker.delivery.changed != nil {
			close(c.worker.delivery.changed)
		}

		close(c.session.controlDone)
	}()

	if c.inputProgressActive() {
		c.inputDeadline = c.now().Add(c.worker.config.inputProgressTimeout)
	}
	c.armWakeTimer()

	if c.worker != nil && c.worker.buffers.metrics != nil {
		defer c.worker.observeBuffers()
	}

	for {
		if c.worker != nil && c.worker.buffers.metrics != nil {
			c.worker.observeBuffers()
		}
		if err := c.stopCause(); err != nil {
			return err
		}

		c.prepareUpload()
		jobs, uploadResults, rpcDone, connectionEvents, connectionDone := c.selectChannels()

		select {
		case <-c.ctx.Done():
			if err := c.stopCause(); err != nil {
				return err
			}
			panic("gateway: session context done without cause")

		case <-rpcDone:
			if err := c.stopCause(); err != nil {
				return err
			}
			panic("gateway: worker RPC done without cause")

		case <-c.wakeC:
			c.stopWakeTimer()
			if err := c.stopCause(); err != nil {
				return err
			}
			c.armWakeTimer()

		case jobs <- c.pending:
			if err := c.onUploadDispatched(); err != nil {
				return err
			}

		case result := <-uploadResults:
			if err := c.onUploadResult(result); err != nil {
				return err
			}

		case event := <-c.recvEvents:
			if err := c.onReceiveEvent(event); err != nil {
				return err
			}

		case <-c.recvDone:
			if err := c.onReceiveDone(); err != nil {
				return err
			}

		case cmd := <-c.session.commands:
			if done, err := c.handleCommand(cmd); done {
				return err
			}

		case event := <-connectionEvents:
			if err := c.stopCause(); err != nil {
				return err
			}
			if err := c.handleConnectionEvent(event); err != nil {
				return err
			}

		case <-connectionDone:
			if err := c.stopCause(); err != nil {
				return err
			}
			if err := c.onConnectionDone(); err != nil {
				return err
			}
		}
	}
}

func (c *sessionCoordinator) selectChannels() (
	jobs chan<- workerUploadCommand,
	uploadResults <-chan workerUploadResult,
	rpcDone <-chan struct{},
	connectionEvents <-chan connectionEvent,
	connectionDone <-chan struct{},
) {
	if c.connections != nil && c.connections.current != nil {
		connectionEvents = c.connections.current.events
		connectionDone = c.connections.current.done
	}
	if c.worker != nil {
		if c.worker.phase == workerRunning {
			rpcDone = c.worker.config.rpcCtx.Done()
		}
		switch c.uploadPhase {
		case uploadPending:
			jobs = c.worker.uploader.jobs
		case uploadWaiting:
			uploadResults = c.worker.uploader.results
		}
	}
	return jobs, uploadResults, rpcDone, connectionEvents, connectionDone
}

// submitCommand 为一次不可复用命令安装 ctx 和独立容量 1 的 reply。
// 交付前可取消；交付后只等待唯一回复，不能因 ctx 取消提前归还 payload 所有权。
// cmd 的 ctx/reply 由该函数设置，调用者仅提供操作及业务字段。
// 支持多个调用方并发提交；循环已结束时返回 errResumeClosed；不得持有注册表锁调用。
func (s *resumableSession) submitCommand(ctx context.Context, cmd sessionControlCommand) sessionControlResult {
	if ctx == nil {
		panic("gateway: nil session control request context")
	}

	if err := ctx.Err(); err != nil {
		return sessionControlResult{err: err}
	}

	reply := make(chan sessionControlResult, 1)
	cmd.ctx = ctx
	cmd.reply = reply

	select {
	case s.commands <- cmd:
		// 提交点。
		// 从这里开始不能再因 ctx.Done() 或 controlDone 提前返回。
		// coordinator 已经拥有请求；audio 调用方也必须继续保持
		// payload 只读，直到取得唯一回复。
		return <-reply

	case <-ctx.Done():
		return sessionControlResult{err: ctx.Err()}

	case <-s.controlDone:
		return sessionControlResult{err: errResumeClosed}
	}
}

// submitControl 将既有控制操作包装为完整命令，复用唯一提交/回复契约。
// generation 仅用于 detach；音频和 end 由各自请求入口提供业务字段。
func (s *resumableSession) submitControl(
	ctx context.Context,
	kind sessionControlKind,
	generation uint64,
) sessionControlResult {
	return s.submitCommand(ctx, sessionControlCommand{
		kind:       kind,
		generation: generation,
	})
}

// reportDetach 报告指定代次断开，false,nil 表示旧代次或重复通知被忽略。
// 使用独立的控制请求 ctx，不能直接使用已因断连取消的连接 ctx。
// 交付失败时调用方仍负责重试或终止，不能静默丢失断开事件。
func (s *resumableSession) reportDetach(ctx context.Context, generation uint64) (bool, error) {
	result := s.submitControl(ctx, controlDetach, generation)
	if result.err != nil {
		return false, result.err
	}
	return result.detached, nil
}

// requestClose 请求结束恢复资格并等待控制循环退出。
// controlDone 已关闭时立即返回 nil，可重复调用。
// 尚未交付时允许 ctx 取消；成功交付后按确定结果收尾。
// 返回 nil 表示控制循环已退出，不表示 Worker 或网络资源已清理。
func (s *resumableSession) requestClose(ctx context.Context) error {
	if ctx == nil {
		panic("gateway: nil session close context")
	}

	select {
	case <-s.controlDone:
		return nil
	default:
	}

	result := s.submitControl(ctx, controlClose, 0)
	if result.err != nil && !errors.Is(result.err, errResumeClosed) {
		return result.err
	}

	// close 命令已经成功处理，或者循环已经自行结束。
	// 这里不再监听 ctx，因为成功提交后的关闭也必须观察到
	// controlDone，才能满足 requestClose 的返回语义。
	<-s.controlDone
	return nil
}

// requestAudio 提交当前连接代次的一块音频。
// payload 在函数返回前必须保持只读；成功后缓冲拥有独立副本。
// 返回 accepted、nextOffset、error；任何错误时前两项均为零值。
func (s *resumableSession) requestAudio(
	ctx context.Context,
	generation uint64,
	offset uint64,
	payload []byte,
) (bool, uint64, error) {
	return s.requestAudioAt(ctx, generation, offset, payload, time.Time{})
}

func (s *resumableSession) requestAudioAt(
	ctx context.Context,
	generation uint64,
	offset uint64,
	payload []byte,
	receivedAt time.Time,
) (bool, uint64, error) {
	result := s.submitCommand(ctx, sessionControlCommand{
		kind:       controlAudio,
		generation: generation,
		offset:     offset,
		payload:    payload,
		receivedAt: receivedAt,
	})
	if result.err != nil {
		return false, 0, result.err
	}
	return result.accepted, result.nextOffset, nil
}

// requestEnd 提交当前连接代次的输入终点。
// 成功只表示接纳 end；重复 end 返回 false、当前接纳位置、nil。
// 不代表 CloseSend 已执行，更不代表识别完成。
func (s *resumableSession) requestEnd(
	ctx context.Context,
	generation uint64,
	finalOffset uint64,
) (bool, uint64, error) {
	result := s.submitCommand(ctx, sessionControlCommand{
		kind:       controlEnd,
		generation: generation,
		offset:     finalOffset,
	})
	if result.err != nil {
		return false, 0, result.err
	}
	return result.accepted, result.nextOffset, nil
}
