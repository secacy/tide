package wsclient

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"time"

	"github.com/coder/websocket"
	"github.com/secacy/tide-artisan/internal/audio"
	"github.com/secacy/tide-artisan/internal/streamtrace"
	"github.com/secacy/tide-artisan/internal/wsprotocol"
)

// v2Connection 只提供任务所需的完整消息 I/O；关闭责任仍由 Run 持有。
type v2Connection interface {
	Read(context.Context) (websocket.MessageType, []byte, error)
	Write(context.Context, websocket.MessageType, []byte) error
}

// v2SourceEvent 交付独立块或终态；EOF 可以与非空尾块一起出现。
type v2SourceEvent struct {
	plannedAt time.Time // 仅在启用实时观测时设置。
	data      []byte
	eof       bool
	err       error
}

// v2ReadEvent 按实际读取顺序交付消息及最后错误，避免 EOF 越过 completed。
type v2ReadEvent struct {
	data       []byte
	receivedAt time.Time
	err        error
}

// v2WriteKind 区分唯一写任务的业务用途；零值无任务。
type v2WriteKind uint8

const (
	v2WriteAudio v2WriteKind = iota + 1
	v2WriteEnd
	v2WriteResultAck
	v2WriteCompletedAck
	v2WriteCancel
)

// v2WriteJob 是唯一待写/在途任务；data 为独立音频副本。
// offset 是音频起点或输入终点，seq 是两个累计结果确认的位置。
type v2WriteJob struct {
	kind        v2WriteKind
	offset, seq uint64
	data        []byte
	deadline    time.Time // 可选绝对期限；cancel包含派发前的等待。
}

// v2WriteReceipt 记录实际 Write 结果；不含音频或凭据。
type v2WriteReceipt struct {
	startedAt  time.Time // 观测开启时紧邻实际 conn.Write。
	offset     uint64
	audioBytes int
	kind       v2WriteKind
	seq        uint64
	err        error
}

// collectV2Audio 不依赖网络进度读取，事件交付可取消，阻塞 Read 由 Run 关闭源解除。
// Realtime 按采集时刻及累计音频时长推进；交付迟到不会重置时间轴。
func (c *V2Client) collectV2Audio(ctx context.Context, source io.Reader, events chan<- v2SourceEvent) {
	planned := time.Now()
	var traceOffset uint64
	var timer *time.Timer
	defer func() {
		if timer != nil {
			timer.Stop()
		}
	}()
	for {
		if err := ctx.Err(); err != nil {
			return
		}
		if c.cfg.Realtime {
			if wait := time.Until(planned); wait > 0 {
				if timer == nil {
					timer = time.NewTimer(wait)
				} else {
					timer.Reset(wait)
				}
				select {
				case <-ctx.Done():
					return
				case <-timer.C:
				}
			}
		}
		data := make([]byte, c.cfg.ChunkBytes)
		n, err := io.ReadFull(source, data)
		event := v2SourceEvent{data: data[:n]}
		if n > 0 {
			streamtrace.Emit(ctx, streamtrace.Event{Kind: "client.source_chunk", Offset: traceOffset, Bytes: n, PlannedAt: planned})
			traceOffset += uint64(n)
		}
		if c.cfg.ObserveTimings && c.cfg.Realtime && n > 0 {
			event.plannedAt = planned
		}
		switch {
		case err == nil:
		case errors.Is(err, io.EOF), errors.Is(err, io.ErrUnexpectedEOF):
			event.eof = true
		default:
			event.err = err
		}
		planned = planned.Add(audio.DurationFromBytes(n))
		select {
		case <-ctx.Done():
			return
		case events <- event:
		}
		if event.eof || event.err != nil {
			return
		}
	}
}

// readV2Events 仅接收完整文本消息，成功后立即记时；错误也经同一有界通道。
func readV2Events(ctx context.Context, conn v2Connection, events chan<- v2ReadEvent) {
	for {
		typ, data, err := conn.Read(ctx)
		event := v2ReadEvent{data: data, err: err}
		if err == nil {
			event.receivedAt = time.Now()
			if typ != websocket.MessageText {
				event = v2ReadEvent{err: errV2ClientProtocol}
			}
		} else {
			event.data = nil
		}
		select {
		case <-ctx.Done():
			return
		case events <- event:
		}
		if event.err != nil {
			return
		}
	}
}

// writeV2Jobs 串行写入，每个实际取得的任务必有一个回执；失败后退出。
// 唯一待写任务和容量 1 的回执通道保证取消时也能交付实际结果。
func (c *V2Client) writeV2Jobs(ctx context.Context, conn v2Connection, jobs <-chan v2WriteJob, receipts chan<- v2WriteReceipt) {
	for {
		var job v2WriteJob
		select {
		case <-ctx.Done():
			return
		case job = <-jobs:
		}
		receipt := v2WriteReceipt{kind: job.kind, seq: job.seq}
		typ, data, err := encodeV2Job(job)
		audioBytes := len(job.data)
		job.data = nil
		if err == nil {
			writeCtx, cancel := context.WithDeadline(ctx, earlierV2(time.Now().Add(c.cfg.WriteTimeout), job.deadline))
			if c.cfg.ObserveTimings {
				receipt.offset, receipt.audioBytes = job.offset, audioBytes
				receipt.startedAt = time.Now()
			}
			traceStart := receipt.startedAt
			if traceStart.IsZero() {
				traceStart = streamtrace.Now(ctx)
			}
			err = conn.Write(writeCtx, typ, data)
			if job.kind == v2WriteAudio {
				streamtrace.Emit(ctx, streamtrace.Event{Kind: "client.audio_write", StartedAt: traceStart, Offset: job.offset, Bytes: audioBytes, Failed: err != nil})
			} else if job.kind == v2WriteEnd {
				streamtrace.Emit(ctx, streamtrace.Event{Kind: "client.end_write", StartedAt: traceStart, Offset: job.offset, Failed: err != nil})
			}
			cancel()
		}
		data = nil
		receipt.err = err
		receipts <- receipt
		if err != nil {
			return
		}
	}
}

// encodeV2Job 创建帧，音频带大端位置头，控制消息沿用现有线格式。
func encodeV2Job(job v2WriteJob) (websocket.MessageType, []byte, error) {
	if job.kind == v2WriteAudio {
		return websocket.MessageBinary, wsprotocol.EncodeV2AudioFrame(job.offset, job.data), nil
	}
	var message any
	switch job.kind {
	case v2WriteEnd:
		message = wsprotocol.V2EndMessage{Type: wsprotocol.MessageTypeEnd, FinalOffset: job.offset}
	case v2WriteResultAck:
		message = wsprotocol.ResultAckMessage{Type: wsprotocol.MessageTypeResultAck, Seq: job.seq}
	case v2WriteCompletedAck:
		message = wsprotocol.CompletedAckMessage{Type: wsprotocol.MessageTypeCompletedAck, FinalOffset: job.offset, LastSeq: job.seq}
	case v2WriteCancel:
		message = wsprotocol.CancelMessage{Type: wsprotocol.MessageTypeCancel}
	default:
		return 0, nil, errV2ClientState
	}
	data, err := json.Marshal(message)
	return websocket.MessageText, data, err
}
