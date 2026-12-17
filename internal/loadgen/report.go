package loadgen

import (
	"context"
	"errors"
	"time"

	"github.com/secacy/tide-artisan/internal/wsclient"
	"github.com/secacy/tide-artisan/internal/wsprotocol"
)

// TranscriptUpdate 记录单条有序识别结果，用于 I1 等价性校验。
type TranscriptUpdate struct {
	Seq     uint64 `json:"seq"`
	Segment string `json:"segment"`
	Text    string `json:"text"`
	Final   bool   `json:"final"`
	End     uint64 `json:"end"`
	Origin  string `json:"origin"`
}

// Report 记录单场 v2 会话的完整时间轴、终态与观测结果（JSONL 输出结构）。
type Report struct {
	ResultLatencies *wsclient.V2ResultLatencies `json:"result_latencies,omitempty"`
	Updates         []TranscriptUpdate          `json:"updates,omitempty"`
	Session         int                         `json:"session"`
	Outcome         string                      `json:"outcome"`
	FailureKind     string                      `json:"failure_kind,omitempty"`
	FailureCode     string                      `json:"failure_code,omitempty"`
	EntryErrorCode  string                      `json:"entry_error_code,omitempty"`
	PlannedStartAt  time.Time                   `json:"planned_start_at"` // 原始绝对到达计划。
	StartedAt       time.Time                   `json:"started_at"`       // 开始该场尝试，含本地音频源准备。
	RunStartedAt    *time.Time                  `json:"run_started_at"`   // 未进入客户端 Run 时为 null。
	FinishedAt      time.Time                   `json:"finished_at"`      // 客户端得出终态，还未写报告。
	StartLag        float64                     `json:"start_lag_seconds"`
	First           *float64                    `json:"first_text_seconds"`
	Tail            *float64                    `json:"end_to_completed_seconds"`
	SendLag         *float64                    `json:"max_audio_write_lag_seconds"`
	AudioWrites     int                         `json:"audio_write_samples"`
	Offset          uint64                      `json:"final_offset"`
	ResumeAttempts  int                         `json:"resume_attempts"`
	Resumed         int                         `json:"resumes"`
}

// Classify 维持已有 outcome 分类，另记录客户端能确定的细分原因。
// 入场公开码只描述握手失败，服务端收尾错误仍以 Gateway 指标和日志为准。
func (r *Report) Classify(expected uint64, result wsclient.V2RunResult, err error, sourceOpenFailed bool) {
	r.Outcome = "failed"
	var entry *wsclient.V2EntryError
	var sessionErr *wsclient.V2SessionError
	switch {
	case sourceOpenFailed:
		r.FailureKind = "source_open"
	case err == nil && result.Completed && result.FinalOffset == expected && result.CompletionAckWritten:
		r.Outcome = "completed"
	case errors.As(err, &entry) && result.ResumeAttempts == 0:
		r.Outcome, r.FailureKind = "entry_rejected", "gateway_entry"
		r.EntryErrorCode = publicEntryCode(entry.Code)
	case errors.As(err, &sessionErr):
		r.FailureKind = "session_failed"
		r.FailureCode = string(sessionErr.Code)
	case errors.Is(err, context.DeadlineExceeded):
		r.Outcome, r.FailureKind = "timed_out", "deadline_exceeded"
	case errors.Is(err, context.Canceled):
		r.Outcome, r.FailureKind = "canceled", "canceled"
	case errors.Is(err, wsclient.ErrV2RecoveryExhausted):
		r.FailureKind = "recovery_exhausted"
	case errors.Is(err, wsclient.ErrV2Incomplete):
		r.FailureKind = "incomplete"
	case err != nil:
		r.FailureKind = "client_error"
	case !result.Completed:
		r.FailureKind = "completion_unverified"
	case result.FinalOffset != expected:
		r.FailureKind = "final_offset_mismatch"
	default:
		r.FailureKind = "completion_ack_missing"
	}
}

func publicEntryCode(code wsprotocol.V2ErrorCode) string {
	switch code {
	case wsprotocol.V2ErrorServiceStopping, wsprotocol.V2ErrorHandshakeLimit, wsprotocol.V2ErrorSessionLimit,
		wsprotocol.V2ErrorInvalidHandshake, wsprotocol.V2ErrorEntryTimeout, wsprotocol.V2ErrorResumeUnavailable,
		wsprotocol.V2ErrorSessionBusy, wsprotocol.V2ErrorReplayGap, wsprotocol.V2ErrorInvalidResumePosition,
		wsprotocol.V2ErrorWorkerUnavailable, wsprotocol.V2ErrorInternalError:
		return string(code)
	default:
		return "unknown"
	}
}
