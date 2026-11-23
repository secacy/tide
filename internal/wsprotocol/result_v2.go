package wsprotocol

// SequencedResultMessage 是可恢复协议的一条识别更新。
type SequencedResultMessage struct {
	Type        MessageType        `json:"type"`                  // 固定为 result。
	Seq         uint64             `json:"seq,string"`            // 更新序号，以十进制字符串传输。
	SegmentID   string             `json:"segmentId"`             // Worker 的片段标识。
	Text        string             `json:"text"`                  // 本次更新文本。
	IsFinal     bool               `json:"isFinal"`               // 表示片段定稿。
	InputAnchor *ResultInputAnchor `json:"inputAnchor,omitempty"` // 可选诊断关联，不是处理确认。
}

// ResultInputAnchor 是生成此次更新时 Worker 已提交的原始 PCM 前缀。
// EndOffset 跨片段累计，不表示文字终点；未知 Origin 只透传、不用于计时。
type ResultInputAnchor struct {
	EndOffset uint64 `json:"endOffset,string"`
	Origin    string `json:"origin"`
}

const (
	InputOriginAudioChunk = "AUDIO_CHUNK" // 普通音频输入后的解码输出。
	InputOriginSegmentEnd = "SEGMENT_END" // 固定分段刷新输出。
	InputOriginInputEnd   = "INPUT_END"   // 输入关闭后的刷新输出。
)
