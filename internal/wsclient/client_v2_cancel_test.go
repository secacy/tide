package wsclient

import (
	"context"
	"errors"
	"io"
	"testing"
	"testing/synctest"
	"time"

	"github.com/secacy/tide-artisan/internal/wsprotocol"
)

type cancelRunOutcome struct {
	result V2RunResult
	err    error
}

// 复用真实客户端协调/读写任务；只控制socket边界，不启动网络或未来时钟。
func startCancelRun(t *testing.T, c *V2Client, signal <-chan struct{}) (*v2ClientRun, *controlledV2Connection, *trackedV2Source, *io.PipeWriter, <-chan cancelRunOutcome) {
	t.Helper()
	pr, pw := io.Pipe()
	source := &trackedV2Source{reader: pr, close: pr.Close}
	run, err := c.newV2Run(context.Background(), source)
	if err != nil {
		t.Fatal(err)
	}
	ready := wsprotocol.ReadyMessage{Type: wsprotocol.MessageTypeReady, SessionID: "s", ResumeToken: "secret", Generation: 1}
	if err := run.state.acceptReady(ready); err != nil {
		t.Fatal(err)
	}
	conn := newControlledV2Connection()
	run.current = c.startV2Connection(run.ctx, conn, ready)
	run.phase, run.cancellation.signal = v2Streaming, signal
	run.startCapture()
	done := make(chan cancelRunOutcome, 1)
	go func() {
		err := run.coordinate()
		err = errors.Join(err, run.cleanup())
		done <- cancelRunOutcome{run.result(), err}
	}()
	t.Cleanup(func() { run.cancel(); _ = pw.Close() })
	return run, conn, source, pw, done
}

func requireCancelWrite(t *testing.T, conn *controlledV2Connection) *controlledV2Write {
	t.Helper()
	call := <-conn.writes
	input, err := wsprotocol.DecodeV2Control(call.data)
	if err != nil || input.Kind != wsprotocol.V2InputCancel {
		t.Fatalf("expected cancel, got %s: %v", call.data, err)
	}
	return call
}

func TestV2ExplicitCancelConfirmsWithoutApplyingInflightResults(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		signal := make(chan struct{})
		applied := 0
		c := v2TestClient(t, V2Config{URL: "ws://test", OnResult: func(context.Context, wsprotocol.SequencedResultMessage, time.Time) error { applied++; return nil }})
		_, conn, source, _, done := startCancelRun(t, c, signal)
		close(signal)
		call := requireCancelWrite(t, conn)
		call.reply <- nil
		conn.send(wsprotocol.SequencedResultMessage{Type: wsprotocol.MessageTypeResult, Seq: 1, Text: "in flight"})
		synctest.Wait()
		select {
		case out := <-done:
			t.Fatalf("Write alone confirmed cancellation: %+v", out)
		default:
		}
		conn.send(wsprotocol.CancelledMessage{Type: wsprotocol.MessageTypeCancelled, Generation: 1})
		out := <-done
		if !errors.Is(out.err, ErrV2Canceled) || errors.Is(out.err, ErrV2CancelUnconfirmed) || !out.result.CancelWritten || !out.result.CancelConfirmed || out.result.Completed || applied != 0 {
			t.Fatalf("outcome=%+v applied=%d", out, applied)
		}
		v2CheckClosed(t, source)
	})
}

func TestV2ExplicitCancelFailureDoesNotResume(t *testing.T) {
	for _, mode := range []string{"wrong_generation", "missing_generation", "transport", "timeout", "write_failure"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				signal := make(chan struct{})
				c := v2TestClient(t, V2Config{URL: "ws://test", WriteTimeout: time.Second, Resume: &V2ResumeConfig{}})
				_, conn, source, _, done := startCancelRun(t, c, signal)
				close(signal)
				call := requireCancelWrite(t, conn)
				failure := errors.New("injected transport failure")
				if mode == "write_failure" {
					call.reply <- failure
				} else {
					call.reply <- nil
				}
				switch mode {
				case "wrong_generation":
					conn.send(wsprotocol.CancelledMessage{Type: wsprotocol.MessageTypeCancelled, Generation: 2})
				case "missing_generation":
					conn.reads <- v2ReadEvent{data: []byte(`{"type":"cancelled"}`)}
				case "transport":
					conn.reads <- v2ReadEvent{err: io.ErrUnexpectedEOF}
				case "timeout":
					time.Sleep(2 * time.Second)
				}
				out := <-done
				if !errors.Is(out.err, ErrV2Canceled) || !errors.Is(out.err, ErrV2CancelUnconfirmed) || out.result.CancelConfirmed || out.result.ResumeAttempts != 0 || out.result.CancelWritten != (mode != "write_failure") {
					t.Fatalf("outcome=%+v", out)
				}
				if mode == "timeout" && !errors.Is(out.err, context.DeadlineExceeded) {
					t.Fatal(out.err)
				}
				v2CheckClosed(t, source)
			})
		})
	}
}

func TestV2ExplicitCancelPrioritizesAfterActualInflightWrite(t *testing.T) {
	for _, blocked := range []bool{false, true} {
		t.Run(map[bool]string{false: "after_write", true: "blocked_write_deadline"}[blocked], func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				signal := make(chan struct{})
				c := v2TestClient(t, V2Config{URL: "ws://test", ChunkBytes: 2, WriteTimeout: time.Second})
				_, conn, source, pw, done := startCancelRun(t, c, signal)
				go func() { _, _ = pw.Write([]byte("aabbcc")) }()
				first := <-conn.writes
				input, err := wsprotocol.DecodeV2Audio(first.data)
				if err != nil || input.Kind != wsprotocol.V2InputAudio {
					t.Fatal("expected initial audio")
				}
				close(signal)
				synctest.Wait()
				select {
				case call := <-conn.writes:
					t.Fatalf("concurrent write: %s", call.data)
				default:
				}
				if blocked {
					time.Sleep(2 * time.Second)
					out := <-done
					if !errors.Is(out.err, context.DeadlineExceeded) || !errors.Is(out.err, ErrV2CancelUnconfirmed) || out.result.CancelWritten {
						t.Fatalf("outcome=%+v", out)
					}
				} else {
					first.reply <- nil
					call := requireCancelWrite(t, conn)
					call.reply <- nil
					conn.send(wsprotocol.CancelledMessage{Type: wsprotocol.MessageTypeCancelled, Generation: 1})
					out := <-done
					if !out.result.CancelConfirmed || !out.result.CancelWritten {
						t.Fatalf("outcome=%+v", out)
					}
				}
				v2CheckClosed(t, source)
			})
		})
	}
}

func TestV2ExplicitCancelBeforeEntryAndDuringRecovery(t *testing.T) {
	signal := make(chan struct{})
	close(signal)
	c := v2TestClient(t, V2Config{URL: "ws://127.0.0.1:1"})
	source := staticV2Source(nil)
	out, err := c.RunWithCancel(context.Background(), source, signal)
	if !errors.Is(err, ErrV2CancelUnconfirmed) || !errors.Is(err, ErrV2Canceled) || out.CancelWritten || source.reads.Load() != 0 {
		t.Fatalf("out=%+v err=%v", out, err)
	}
	v2CheckClosed(t, source)
	for _, phase := range []v2RunPhase{v2Handshaking, v2Closing, v2Backoff} {
		run := &v2ClientRun{client: c, state: &v2ClientState{}, phase: phase}
		if err := run.beginCancellation(); !errors.Is(err, ErrV2CancelUnconfirmed) {
			t.Fatalf("phase=%v err=%v", phase, err)
		}
	}
	run := &v2ClientRun{client: c, state: &v2ClientState{completed: true}, phase: v2Finishing, cancellation: v2CancelState{signal: signal}}
	if err := run.pollCancellation(); err != nil || run.phase != v2Finishing || run.cancellation.signal != nil {
		t.Fatal("cancel changed verified completion")
	}
}

func TestV2ExplicitCancelIsPerRun(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := v2TestClient(t, V2Config{URL: "ws://test"})
		signal := make(chan struct{})
		_, a, sa, _, da := startCancelRun(t, c, signal)
		b, _, sb, _, db := startCancelRun(t, c, nil)
		close(signal)
		requireCancelWrite(t, a).reply <- nil
		a.send(wsprotocol.CancelledMessage{Type: wsprotocol.MessageTypeCancelled, Generation: 1})
		if out := <-da; !out.result.CancelConfirmed {
			t.Fatal(out.err)
		}
		synctest.Wait()
		if b.ctx.Err() != nil || sb.closes.Load() != 0 {
			t.Fatal("one Run canceled another")
		}
		b.cancel()
		if out := <-db; !errors.Is(out.err, context.Canceled) || errors.Is(out.err, ErrV2Canceled) || out.result.CancelWritten {
			t.Fatalf("forced exit=%+v", out)
		}
		v2CheckClosed(t, sa)
		v2CheckClosed(t, sb)
	})
}
