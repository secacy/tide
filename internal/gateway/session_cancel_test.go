package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/coder/websocket"
	"github.com/secacy/tide-artisan/internal/wsprotocol"
	asrv1 "github.com/secacy/tide-artisan/proto/tide/asr/v1"
)

func TestSessionCancelChecksGenerationAndAttachment(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := newTestResumableSession(t, identityTestMaterial())
		startTestSessionControl(t, s, time.Now)
		if err := s.requestCancel(context.Background(), 0); !errors.Is(err, errSessionGenerationMismatch) {
			t.Fatal(err)
		}
		if _, err := s.reportDetach(context.Background(), 1); err != nil {
			t.Fatal(err)
		}
		if err := s.requestCancel(context.Background(), 1); !errors.Is(err, errSessionNotAttached) {
			t.Fatal(err)
		}
		generation, err := s.requestResume(context.Background(), 0)
		if err != nil || generation != 2 {
			t.Fatal("resume failed")
		}
		if err := s.requestCancel(context.Background(), 1); !errors.Is(err, errSessionGenerationMismatch) {
			t.Fatal("old generation canceled new connection")
		}
		if err := s.requestCancel(context.Background(), generation); err != nil {
			t.Fatal(err)
		}
		<-s.controlDone
		if s.resume.phase != resumeClosed {
			t.Fatal("cancel retained resume eligibility")
		}
		if _, err := s.requestResume(context.Background(), 0); !errors.Is(err, errResumeClosed) {
			t.Fatal(err)
		}
		if err := s.requestCancel(context.Background(), generation); !errors.Is(err, errResumeClosed) {
			t.Fatal(err)
		}
	})
}

func TestSessionCancelWaitsForInflightResultBeforeConfirmation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f, feed := newDuplexWorkerFixture(t, nil, nil)
		ready, resultEntered, releaseResult := make(chan struct{}), make(chan struct{}), make(chan struct{})
		var writing atomic.Int32
		var ackCount atomic.Int32
		conn := &attachmentTestConn{writeFn: func(ctx context.Context, _ websocket.MessageType, data []byte) error {
			if writing.Add(1) != 1 {
				t.Error("concurrent websocket Write")
			}
			defer writing.Add(-1)
			var tag struct {
				Type wsprotocol.MessageType `json:"type"`
			}
			if err := json.Unmarshal(data, &tag); err != nil {
				return err
			}
			switch tag.Type {
			case wsprotocol.MessageTypeReady:
				close(ready)
			case wsprotocol.MessageTypeResult:
				close(resultEntered)
				select {
				case <-releaseResult:
				case <-ctx.Done():
					return ctx.Err()
				}
			case wsprotocol.MessageTypeCancelled:
				ackCount.Add(1)
			}
			return nil
		}}
		startManagedFixture(t, f, conn)
		<-ready
		feed <- workerReadStep{response: &asrv1.StreamingRecognizeResponse{SegmentId: "s", Text: "in flight"}}
		<-resultEntered
		if err := f.session.requestCancel(context.Background(), 1); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if ackCount.Load() != 0 || context.Cause(f.rpcCtx) == nil {
			t.Fatal("cancel ACK overlapped Write or RPC cancellation waited")
		}
		close(releaseResult)
		f.assertFinishedAtCurrentTime(t, ErrSessionCanceled)
		if ackCount.Load() != 1 {
			t.Fatal("confirmation missing or duplicated")
		}
	})
}

func TestSessionCancelConfirmationAndCleanup(t *testing.T) {
	for _, mode := range []string{"confirmed", "write_failure", "timeout", "shutdown"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f, _ := newDuplexWorkerFixture(t, nil, nil)
				ready, ackEntered, release := make(chan struct{}), make(chan struct{}), make(chan struct{})
				var active, maxActive atomic.Int32
				writeFailure := errors.New("cancel confirmation transport failed")
				conn := &attachmentTestConn{writeFn: func(ctx context.Context, typ websocket.MessageType, data []byte) error {
					n := active.Add(1)
					defer active.Add(-1)
					if n > 1 {
						maxActive.Store(n)
					}
					var tag struct {
						Type wsprotocol.MessageType `json:"type"`
					}
					if err := json.Unmarshal(data, &tag); err != nil {
						return err
					}
					if tag.Type == wsprotocol.MessageTypeReady {
						close(ready)
						return nil
					}
					if tag.Type != wsprotocol.MessageTypeCancelled {
						return errors.New("unexpected normal output after cancel")
					}
					close(ackEntered)
					select {
					case <-release:
						if mode == "write_failure" {
							return writeFailure
						}
						return nil
					case <-ctx.Done():
						return ctx.Err()
					}
				}}
				startManagedFixture(t, f, conn)
				<-ready
				if err := f.session.requestCancel(context.Background(), 1); err != nil {
					t.Fatal(err)
				}
				<-ackEntered
				synctest.Wait()
				if !errors.Is(context.Cause(f.rpcCtx), ErrSessionCanceled) {
					t.Fatal("confirmation delayed RPC cancellation")
				}
				if f.session.resume.phase != resumeClosed {
					t.Fatal("confirmation wait allowed resume")
				}
				if err := f.session.requestCancel(context.Background(), 1); err != nil {
					t.Fatal("duplicate cancel failed")
				}
				if err := f.session.requestCancel(context.Background(), 2); !errors.Is(err, errSessionGenerationMismatch) {
					t.Fatal("wrong generation accepted during termination")
				}
				if _, err := f.session.requestResume(context.Background(), 0); !errors.Is(err, ErrSessionCanceled) {
					t.Fatal("cancelled session resumed")
				}
				switch mode {
				case "confirmed", "write_failure":
					close(release)
				case "timeout":
					time.Sleep(2 * time.Second)
				case "shutdown":
					f.cancelLife(io.ErrClosedPipe)
				}
				f.assertFinishedAtCurrentTime(t, ErrSessionCanceled)
				if mode == "write_failure" && !errors.Is(f.err, writeFailure) {
					t.Fatal(f.err)
				}
				if mode == "timeout" && !errors.Is(f.err, ErrResultWriteTimeout) {
					t.Fatal(f.err)
				}
				if mode == "shutdown" && !errors.Is(f.err, io.ErrClosedPipe) {
					t.Fatal(f.err)
				}
				if conn.closes.Load() != 1 || maxActive.Load() != 0 {
					t.Fatal("socket close/write ownership violated")
				}
			})
		})
	}
}
