package gateway

import (
	"context"
	"errors"
	"fmt"
	"io"
	"github.com/secacy/tide-artisan/internal/streamtrace"
	"time"

	"github.com/coder/websocket"
	"github.com/secacy/tide-artisan/internal/wsprotocol"
)

var (
	errInvalidConnectionReaderConfig = errors.New("invalid connection reader config") // 固定连接读取任务配置非法。
)

// connectionReadConn 是固定连接的读取能力；*websocket.Conn 直接满足。
// Read 必须响应 ctx 取消；同一连接只允许一个应用读取任务。
type connectionReadConn interface {
	Read(context.Context) (websocket.MessageType, []byte, error)
	SetReadLimit(int64)
}

// connectionStreamReadConn 是可选的流式读取能力；*websocket.Conn 直接满足。
// 复用单连接读缓冲区以避免 Conn.Read 内部 io.ReadAll 的逐帧翻倍扩容分配。
type connectionStreamReadConn interface {
	Reader(context.Context) (websocket.MessageType, io.Reader, error)
}

// readMessageInto 将一条完整 WebSocket 消息读入可复用缓冲区，避免 io.ReadAll 逐帧分配。
// 调用方须在下一轮读取前完成只读消费或拷贝；单消息大小仍由连接 SetReadLimit 约束。
func readMessageInto(
	ctx context.Context,
	conn connectionStreamReadConn,
	buf []byte,
) (websocket.MessageType, []byte, error) {
	msgType, reader, err := conn.Reader(ctx)
	if err != nil {
		return 0, buf[:0], err
	}
	buf = buf[:0]
	for {
		if len(buf) == cap(buf) {
			nextCap := max(4096, cap(buf)*2)
			grown := make([]byte, len(buf), nextCap)
			copy(grown, buf)
			buf = grown
		}
		n, readErr := reader.Read(buf[len(buf):cap(buf)])
		buf = buf[:len(buf)+n]
		if readErr == io.EOF {
			return msgType, buf, nil
		}
		if readErr != nil {
			return msgType, buf, readErr
		}
	}
}

// connectionReaderConfig 构造后不可变，不转移连接关闭责任。
type connectionReaderConfig struct {
	session         *resumableSession  // 已运行的逻辑会话，所有状态通过命令访问。
	generation      uint64             // 服务端分配的固定代次，非零。
	conn            connectionReadConn // 本次连接的固定句柄。
	controlCtx      context.Context    // 逻辑生命周期，用于识别停止原因。
	maxMessageBytes int64              // 完整消息上限，二进制包括 8 字节头；至少 9。
}

// connectionReader 由拥有者启动一次，不自行创建 goroutine。
type connectionReader struct{ config connectionReaderConfig }

// connectionReaderExitKind 区分停止、传输、线格式及会话命令失败。
type connectionReaderExitKind uint8

const (
	readerStopped        connectionReaderExitKind = iota // 生命周期/控制结束/代次失效。
	readerReadFailed                                     // 传输读取失败；包括对端正常关闭，不等于问诊完成。
	readerProtocolFailed                                 // 消息过大、不支持的类型或非法线格式。
	readerCommandFailed                                  // 协调者拒绝业务命令或内部控制错误；保留原错误。
)

// connectionReaderExit 是任务退出事实，所有退出均带非 nil 原因。
// 由后续连接拥有者决定 detach 或终止；reader 不做生命周期决策。
type connectionReaderExit struct {
	kind connectionReaderExitKind
	err  error
}

// newConnectionReader 校验非 nil 依赖、非零代次和至少 9 字节的消息上限。
// 非法配置返回 nil 和 errInvalidConnectionReaderConfig；不启动任务或操作连接。
func newConnectionReader(config connectionReaderConfig) (*connectionReader, error) {
	if config.session == nil ||
		config.generation == 0 ||
		config.conn == nil ||
		config.controlCtx == nil ||
		config.maxMessageBytes < 9 {
		return nil, errInvalidConnectionReaderConfig
	}

	return &connectionReader{
		config: config,
	}, nil
}

// stopCause 统一裁决 reader 当前已经能够观察到的停止原因。
// 逻辑会话取消优先于连接取消，controlDone 最后。
func (r *connectionReader) stopCause(
	ctx context.Context,
) error {
	if cause := context.Cause(r.config.controlCtx); cause != nil {
		return cause
	}

	if cause := context.Cause(ctx); cause != nil {
		return cause
	}

	select {
	case <-r.config.session.controlDone:
		return errResumeClosed

	default:
		return nil
	}
}

// stoppedExit 将已确定的生命周期或代次失效原因作为停止事实返回。
func (r *connectionReader) stoppedExit(err error) connectionReaderExit {
	return connectionReaderExit{
		kind: readerStopped,
		err:  err,
	}
}

// readFailedExit 保留原始传输错误，包括对端正常关闭。
func (r *connectionReader) readFailedExit(err error) connectionReaderExit {
	return connectionReaderExit{
		kind: readerReadFailed,
		err:  err,
	}
}

// protocolFailedExit 汇报线格式或单消息大小违规，不自行终止会话。
func (r *connectionReader) protocolFailedExit(err error) connectionReaderExit {
	return connectionReaderExit{
		kind: readerProtocolFailed,
		err:  err,
	}
}

// commandFailedExit 保留未被生命周期停止覆盖的会话命令错误。
func (r *connectionReader) commandFailedExit(err error) connectionReaderExit {
	return connectionReaderExit{
		kind: readerCommandFailed,
		err:  err,
	}
}

// classifyCommandError 对协调命令失败分类。
// 生命周期已经停止时，停止原因优先于与它竞争返回的业务错误。
func (r *connectionReader) classifyCommandError(
	ctx context.Context,
	err error,
) connectionReaderExit {
	if cause := r.stopCause(ctx); cause != nil {
		return r.stoppedExit(cause)
	}

	if errors.Is(err, errResumeClosed) ||
		errors.Is(err, errSessionNotAttached) ||
		errors.Is(err, errSessionGenerationMismatch) {
		return r.stoppedExit(err)
	}

	return r.commandFailedExit(err)
}

// run 在调用方提供的 goroutine 中串行读取固定连接。
// 一条输入同步提交完成以后，才读取下一条。
// ctx 必须非 nil 且继承 controlCtx；连接拥有者在 controlDone 时取消 ctx，
// 并负责关闭连接、等待本任务退出。合法 end 后仍继续读取 ACK。
// 本任务不写消息、不关闭连接、不决定 detach，也不取消 Worker RPC。
func (r *connectionReader) run(
	ctx context.Context,
) connectionReaderExit {
	if ctx == nil {
		panic("gateway: nil connection reader context")
	}

	if cause := r.stopCause(ctx); cause != nil {
		return r.stoppedExit(cause)
	}

	// 必须在第一次应用层 Read 之前建立上限。
	r.config.conn.SetReadLimit(
		r.config.maxMessageBytes,
	)

	// 仅对真实 *websocket.Conn 启用流式复用缓冲，避免嵌入 *websocket.Conn 覆写 Read 的测试包装被绕过。
	streamConn, useStream := r.config.conn.(*websocket.Conn)
	var readBuf []byte
	if useStream {
		readBuf = make([]byte, 0, 4096)
	}

	for {
		// 停止以后不能开始新的 Read。
		if cause := r.stopCause(ctx); cause != nil {
			return r.stoppedExit(cause)
		}

		var (
			messageType websocket.MessageType
			data        []byte
			err         error
		)
		if useStream {
			messageType, readBuf, err = readMessageInto(ctx, streamConn, readBuf)
			data = readBuf
		} else {
			messageType, data, err = r.config.conn.Read(ctx)
		}
		receivedAt := streamtrace.Now(ctx)
		var ingressAt time.Time
		if err == nil && messageType == websocket.MessageBinary && r.config.session.latency != nil {
			ingressAt = time.Now()
		}

		// 自己的会话/连接取消可能正是 Read 返回错误的原因。
		// 停止原因必须优先于底层网络错误。
		if cause := r.stopCause(ctx); cause != nil {
			return r.stoppedExit(cause)
		}

		if err != nil {
			if errors.Is(err, websocket.ErrMessageTooBig) {
				return r.protocolFailedExit(err)
			}

			return r.readFailedExit(err)
		}

		input, err := decodeConnectionInput(
			messageType,
			data,
		)
		if err != nil {
			// 解析期间也可能发生生命周期停止。
			if cause := r.stopCause(ctx); cause != nil {
				return r.stoppedExit(cause)
			}

			return r.protocolFailedExit(err)
		}

		// Read 与解析都完成以后再检查一次，避免在已停止的代次上
		// 提交一条刚刚读到的业务输入。
		if cause := r.stopCause(ctx); cause != nil {
			return r.stoppedExit(cause)
		}

		switch input.Kind {
		case wsprotocol.V2InputAudio:
			streamtrace.Emit(ctx, streamtrace.Event{Kind: "gateway.audio_receive", At: receivedAt, Offset: input.Offset, Bytes: len(input.Payload)})
			accepted, _, err := r.config.session.requestAudioAt(
				ctx,
				r.config.generation,
				input.Offset,
				input.Payload,
				ingressAt,
			)
			if err != nil {
				return r.classifyCommandError(ctx, err)
			}

			// accepted=false 表示合法历史重发。
			// Payload 的借用期到 requestAudio 返回为止。
			_ = accepted

		case wsprotocol.V2InputEnd:
			streamtrace.Emit(ctx, streamtrace.Event{Kind: "gateway.end_receive", At: receivedAt, Offset: input.Offset})
			accepted, _, err := r.config.session.requestEnd(
				ctx,
				r.config.generation,
				input.Offset,
			)
			if err != nil {
				return r.classifyCommandError(ctx, err)
			}

			// accepted=false 可以是合法重复 end。
			// end 不结束 reader；客户端仍需要发送结果 ACK。
			_ = accepted

		case wsprotocol.V2InputResultAck:
			advanced, err := r.config.session.requestResultAck(
				ctx,
				r.config.generation,
				input.Seq,
			)
			if err != nil {
				return r.classifyCommandError(ctx, err)
			}

			// advanced=false 是合法的旧/重复累计确认。
			_ = advanced

		case wsprotocol.V2InputCompletedAck:
			if err := r.config.session.requestCompletionAck(ctx, r.config.generation, input.Offset, input.Seq); err != nil {
				return r.classifyCommandError(ctx, err)
			}

		case wsprotocol.V2InputCancel:
			if err := r.config.session.requestCancel(ctx, r.config.generation); err != nil {
				return r.classifyCommandError(ctx, err)
			}
			return r.stoppedExit(ErrSessionCanceled)

		default:
			panic("gateway: decoded invalid v2 input kind")
		}

		// 命令已经成功提交的状态不会因为随后取消而回滚。
		// 这里只决定是否还能开始下一次 Read。
		if cause := r.stopCause(ctx); cause != nil {
			return r.stoppedExit(cause)
		}
	}
}

// decodeConnectionInput 只根据 WebSocket 消息类型选择线格式解析器。
// 音频范围、end 一致性和 ACK 上限继续由协调者判断。
func decodeConnectionInput(
	messageType websocket.MessageType,
	data []byte,
) (wsprotocol.V2Input, error) {
	switch messageType {
	case websocket.MessageBinary:
		return wsprotocol.DecodeV2Audio(data)

	case websocket.MessageText:
		return wsprotocol.DecodeV2Control(data)

	default:
		return wsprotocol.V2Input{}, fmt.Errorf(
			"%w: unsupported websocket message type %d",
			wsprotocol.ErrInvalidV2Input,
			messageType,
		)
	}
}
