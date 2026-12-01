package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/secacy/tide-artisan/internal/wsprotocol"
)

func sessionFailureCode(err error) wsprotocol.V2FailureCode {
	switch {
	case errors.Is(err, ErrReplayMismatch):
		return wsprotocol.V2FailureReplayMismatch
	case errors.Is(err, ErrReplayBudget):
		return wsprotocol.V2FailureReplayBudget
	case errors.Is(err, ErrMigrationExpired):
		return wsprotocol.V2FailureMigrationExpired
	case errors.Is(err, ErrAudioBacklogExceeded):
		return wsprotocol.V2FailureAudioBacklogExceeded
	default:
		return ""
	}
}

// finishFailure runs on the coordinator before controlDone closes. It revokes
// recovery and refuses further commands while the sole writer delivers a bounded
// notification. The outer runner still owns cancellation, joins and cleanup.
func (s *resumableSession) finishFailure(ctx context.Context, connections *sessionConnections, code wsprotocol.V2FailureCode) {
	if connections == nil || connections.current == nil || s.resume.phase != resumeAttached {
		return
	}
	a := connections.current
	s.resume.close()
	a.failureMessage = wsprotocol.FailedMessage{Type: wsprotocol.MessageTypeFailed, Generation: a.generation, Code: code}
	close(a.failureRequested) // Publishes the immutable message to the writer.
	timer := time.NewTimer(a.writer.config.writeTimeout)
	defer timer.Stop()
	for {
		select {
		case <-a.failureReceipt:
			return
		case <-a.ctx.Done():
			return
		case <-ctx.Done():
			return
		case <-timer.C:
			return
		case cmd := <-s.commands:
			cmd.reply <- sessionControlResult{err: errResumeClosed}
		}
	}
}

// sendFailure is called only by the connection's existing writer, after its
// ordinary output loop has returned. No coordinator or cleanup goroutine writes.
func (w *resultWriter) sendFailure(ctx context.Context, message wsprotocol.FailedMessage) error {
	data, err := json.Marshal(message)
	if err != nil {
		return err
	}
	return w.writeMessage(ctx, data)
}
