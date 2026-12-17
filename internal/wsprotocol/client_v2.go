package wsprotocol

import (
	"encoding/binary"
	"encoding/json"
	"errors"
)

// ErrInvalidV2ServerMessage 表示服务端发往客户端的 v2 消息格式非法。
// 固定错误不回显 JSON 原文或凭据，可用 errors.Is 判断。
var ErrInvalidV2ServerMessage = errors.New("invalid v2 server message")

// EncodeV2AudioFrame 构造 v2 二进制音频帧：8 字节大端起点头 + 音频负载副本。
func EncodeV2AudioFrame(offset uint64, payload []byte) []byte {
	frame := make([]byte, 8+len(payload))
	binary.BigEndian.PutUint64(frame[:8], offset)
	copy(frame[8:], payload)
	return frame
}

// V2ServerMessage 承载一条已解码的 v2 服务端消息，Type 指定唯一有效字段。
// Ready 含恢复凭据，不得整体记录日志。
type V2ServerMessage struct {
	Type       MessageType
	Ready      ReadyMessage
	AudioAck   AudioAckMessage
	Result     SequencedResultMessage
	Completed  CompletedMessage
	Cancelled  CancelledMessage
	Failed     FailedMessage
	EntryError V2ErrorMessage
}

// DecodeV2ServerMessage 按 type 解码 v2 服务端文本消息，阶段与业务合法性由客户端协调者判定。
// 失败返回零值与 ErrInvalidV2ServerMessage，不回显原始报文。
func DecodeV2ServerMessage(data []byte) (V2ServerMessage, error) {
	var envelope struct {
		Type MessageType `json:"type"`
	}
	if err := json.Unmarshal(data, &envelope); err != nil {
		return V2ServerMessage{}, ErrInvalidV2ServerMessage
	}
	msg := V2ServerMessage{Type: envelope.Type}
	var target any
	switch msg.Type {
	case MessageTypeReady:
		target = &msg.Ready
	case MessageTypeAudioAck:
		target = &msg.AudioAck
	case MessageTypeResult:
		target = &msg.Result
	case MessageTypeCompleted:
		target = &msg.Completed
	case MessageTypeCancelled:
		target = &msg.Cancelled
	case MessageTypeFailed:
		target = &msg.Failed
	case MessageTypeError:
		target = &msg.EntryError
	default:
		return V2ServerMessage{}, ErrInvalidV2ServerMessage
	}
	if err := json.Unmarshal(data, target); err != nil {
		return V2ServerMessage{}, ErrInvalidV2ServerMessage
	}
	if msg.Type == MessageTypeError && msg.EntryError.Code == "" {
		return V2ServerMessage{}, ErrInvalidV2ServerMessage
	}
	if msg.Type == MessageTypeFailed && (msg.Failed.Code == "" || msg.Failed.Generation == 0) {
		return V2ServerMessage{}, ErrInvalidV2ServerMessage
	}
	return msg, nil
}
