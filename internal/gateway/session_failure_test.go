package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/coder/websocket"
	"github.com/secacy/tide-artisan/internal/wsprotocol"
	asrv1 "github.com/secacy/tide-artisan/proto/tide/asr/v1"
)

func TestSessionFailureUsesSingleWriterAndBoundedCleanup(t *testing.T) {
	for _, mode := range []string{"idle", "blocked_result", "blocked_notification", "failed_notification", "detached"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f, feed := newDuplexWorkerFixture(t, nil, nil)
				var inWrite, failures atomic.Int32
				ready, resultEntered := make(chan struct{}), make(chan struct{})
				conn := &attachmentTestConn{writeFn: func(ctx context.Context, _ websocket.MessageType, data []byte) error {
					if inWrite.Add(1) != 1 {
						t.Error("concurrent terminal/ordinary writes")
					}
					defer inWrite.Add(-1)
					var envelope struct {
						Type string `json:"type"`
					}
					if err := json.Unmarshal(data, &envelope); err != nil {
						return err
					}
					switch envelope.Type {
					case "ready":
						close(ready)
					case "result":
						if mode == "blocked_result" {
							close(resultEntered)
							<-ctx.Done()
							return ctx.Err()
						}
					case "failed":
						failures.Add(1)
						var message wsprotocol.FailedMessage
						if err := json.Unmarshal(data, &message); err != nil {
							return err
						}
						if message.Code != wsprotocol.V2FailureReplayMismatch || message.Generation != 1 {
							t.Error(message)
						}
						if mode == "blocked_notification" {
							<-ctx.Done()
							return ctx.Err()
						}
						if mode == "failed_notification" {
							return errors.New("write failure")
						}
					}
					return nil
				}}
				startManagedFixture(t, f, conn)
				<-ready
				if mode == "blocked_result" {
					feed <- workerReadStep{response: &asrv1.StreamingRecognizeResponse{Text: "partial"}}
					<-resultEntered
				}
				if mode == "detached" {
					if _, err := f.session.reportDetach(context.Background(), 1); err != nil {
						t.Fatal(err)
					}
				}
				start := time.Now()
				feed <- workerReadStep{err: ErrReplayMismatch}
				<-f.finished
				if !errors.Is(f.err, ErrReplayMismatch) || conn.closes.Load() != 1 || inWrite.Load() != 0 {
					t.Fatal(f.err, conn.closes.Load(), inWrite.Load())
				}
				if time.Since(start) > 2*time.Second {
					t.Fatal("notification extended cleanup beyond bounded write")
				}
				if mode == "idle" || mode == "blocked_notification" || mode == "failed_notification" {
					if failures.Load() != 1 {
						t.Fatal("missing/duplicate notification", failures.Load())
					}
				}
				if mode == "detached" && failures.Load() != 0 {
					t.Fatal("notification sent to retired connection")
				}
				if _, err := f.session.requestResume(context.Background(), 0); !errors.Is(err, errResumeClosed) {
					t.Fatal("failed session resurrected", err)
				}
			})
		})
	}
}
