package wsprotocol

type MessageType string

const (
	MessageTypeStart        MessageType = "start"
	MessageTypeResume       MessageType = "resume"
	MessageTypeReady        MessageType = "ready"
	MessageTypeEnd          MessageType = "end"
	MessageTypeResult       MessageType = "result"
	MessageTypeResultAck    MessageType = "result_ack"
	MessageTypeError        MessageType = "error"
	MessageTypeAudioAck     MessageType = "audio_ack"
	MessageTypeCompleted    MessageType = "completed"
	MessageTypeCompletedAck MessageType = "completed_ack"
	MessageTypeCancel       MessageType = "cancel"
	MessageTypeCancelled    MessageType = "cancelled"
)

// StartMessage 在音频开始发送前发送
type StartMessage struct {
	Type    MessageType `json:"type"`
	Version string      `json:"version"` // 当前 WebSocket 应用层协议版本
}

// CancelMessage 主动放弃当前附着的 v2 会话；不同于正常输入结束 end。
// 身份与代次由连接提供，不允许客户端指定要取消的其他会话。
type CancelMessage struct {
	Type MessageType `json:"type"`
}

// CancelledMessage 确认本代会话已不可恢复地取消，不确认原生资源已释放。
type CancelledMessage struct {
	Type       MessageType `json:"type"`
	Generation uint64      `json:"generation,string"`
}

// V2EndMessage 表示可恢复协议中客户端已经发送完全部音频。
// FinalOffset 是客户端已发送连续音频的最终字节位置。
type V2EndMessage struct {
	Type        MessageType `json:"type"`
	FinalOffset uint64      `json:"finalOffset,string"`
}

// ResultAckMessage 表示客户端已经连续应用到 Seq。
type ResultAckMessage struct {
	Type MessageType `json:"type"`
	Seq  uint64      `json:"seq,string"`
}
