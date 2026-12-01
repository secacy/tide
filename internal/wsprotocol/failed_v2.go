package wsprotocol

// V2FailureCode identifies a terminated logical session, unlike entry rejection.
// It is stable and never contains backend errors, tokens, or model output.
type V2FailureCode string

const (
	V2FailureMigrationExpired     V2FailureCode = "migration_exhausted"
	V2FailureReplayBudget         V2FailureCode = "replay_budget_exceeded"
	V2FailureReplayMismatch       V2FailureCode = "replay_mismatch"
	V2FailureAudioBacklogExceeded V2FailureCode = "audio_backlog_exceeded"
)
const MessageTypeFailed MessageType = "failed"

// FailedMessage belongs only to the current attached generation. Delivery is
// best effort; it does not acknowledge remote native resource reclamation.
type FailedMessage struct {
	Type       MessageType   `json:"type"`
	Generation uint64        `json:"generation,string"`
	Code       V2FailureCode `json:"code"`
}
