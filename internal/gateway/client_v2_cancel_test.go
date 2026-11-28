package gateway

import (
	"context"
	"errors"
	"io"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/secacy/tide-artisan/internal/realasr"
	"github.com/secacy/tide-artisan/internal/wsclient"
	"github.com/secacy/tide-artisan/internal/wsprotocol"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// 真实WS/TCP组合；恢复窗口设一小时，靠显式取消而非到期归零。
func TestV2ClientExplicitCancelGatewayReleasesAndReuses(t *testing.T) {
	backend := &v2EntryBackend{}
	a := newLeaseAllocator(t, newBaselineTCPWorkerClient(t, backend))
	f := newLeaseGatewayFixture(t, a, Config{V2: &V2Config{ResumeWindow: time.Hour}})
	signal := make(chan struct{})
	var once sync.Once
	c, err := wsclient.NewV2(wsclient.V2Config{URL: f.url + "/v2/asr", ChunkBytes: 2, OnResult: func(context.Context, wsprotocol.SequencedResultMessage, time.Time) error {
		once.Do(func() { close(signal) })
		return nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	pr, pw := io.Pipe()
	defer pw.Close()
	go func() { _, _ = pw.Write([]byte("ab")) }()
	result, err := c.RunWithCancel(f.ctx, pr, signal)
	if !errors.Is(err, wsclient.ErrV2Canceled) || !result.CancelWritten || !result.CancelConfirmed || result.Completed || result.CompletionAckWritten {
		t.Fatalf("result=%+v err=%v", result, err)
	}
	v2RequireIdle(t, f)
	requireLeaseReusable(t, a.pool)
	if backend.calls.Load() != 1 || a.calls.Load() != 1 {
		t.Fatal("cancellation retried or reassigned")
	}
	result, err = c.Run(f.ctx, io.NopCloser(strings.NewReader("cd")))
	if err != nil || !result.Completed || result.CancelWritten || result.CancelConfirmed {
		t.Fatalf("fresh session result=%+v err=%v", result, err)
	}
	v2RequireIdle(t, f)
}

func TestV2ClientExplicitCancelLeavesConcurrentRunAlive(t *testing.T) {
	backend := &v2EntryBackend{}
	f := newV2EntryFixture(t, newBaselineTCPWorkerClient(t, backend), Config{MaxSessions: 2, V2: &V2Config{ResumeWindow: time.Hour}})
	aReady, cancelA := make(chan struct{}), make(chan struct{})
	var readyOnce, cancelOnce sync.Once
	c, err := wsclient.NewV2(wsclient.V2Config{URL: f.url + "/v2/asr", ChunkBytes: 2, OnResult: func(_ context.Context, result wsprotocol.SequencedResultMessage, _ time.Time) error {
		if result.Text == "ab" {
			readyOnce.Do(func() { close(aReady) })
		}
		if result.Text == "cd" {
			cancelOnce.Do(func() { close(cancelA) })
		}
		return nil
	}})
	if err != nil {
		t.Fatal(err)
	}
	pr, pw := io.Pipe()
	defer pw.Close()
	type outcome struct {
		result wsclient.V2RunResult
		err    error
	}
	done := make(chan outcome, 1)
	go func() { result, err := c.RunWithCancel(f.ctx, pr, cancelA); done <- outcome{result, err} }()
	go func() { _, _ = pw.Write([]byte("ab")) }()
	select {
	case <-aReady:
	case <-f.ctx.Done():
		t.Fatal("first run did not become active")
	}
	result, err := c.Run(f.ctx, io.NopCloser(strings.NewReader("cd")))
	if err != nil || !result.Completed || result.CancelConfirmed {
		t.Fatalf("healthy run=%+v err=%v", result, err)
	}
	select {
	case out := <-done:
		if !errors.Is(out.err, wsclient.ErrV2Canceled) || !out.result.CancelConfirmed || out.result.Completed {
			t.Fatalf("cancelled run=%+v err=%v", out.result, out.err)
		}
	case <-f.ctx.Done():
		t.Fatal("cancelled run did not finish")
	}
	v2RequireIdle(t, f)
	if backend.calls.Load() != 2 {
		t.Fatal("cancel affected concurrent RPC or created replacement")
	}
}

// 末尾completed已发送但客户端未确认时，原writer仍能发送cancelled。
func TestV2ExplicitCancelAfterCompletedAndResumeDenied(t *testing.T) {
	backend := &v2EntryBackend{}
	f := newV2EntryFixture(t, newBaselineTCPWorkerClient(t, backend), Config{V2: &V2Config{ResumeWindow: time.Hour}})
	c, ready := startLeaseV2(t, f)
	v2WriteJSON(t, f.ctx, c, wsprotocol.V2EndMessage{Type: wsprotocol.MessageTypeEnd, FinalOffset: "0"})
	v2ReadResult(t, f.ctx, c, 1, "complete")
	readCompletionNetwork(t, f.ctx, c, ready.Generation, 0, 1)
	v2WriteJSON(t, f.ctx, c, wsprotocol.CancelMessage{Type: wsprotocol.MessageTypeCancel})
	var ack wsprotocol.CancelledMessage
	v2ReadJSON(t, f.ctx, c, &ack)
	if ack.Type != wsprotocol.MessageTypeCancelled || ack.Generation != ready.Generation {
		t.Fatal("missing terminal confirmation")
	}
	v2RequireIdle(t, f)
	resume := f.dial(t, "/v2/asr")
	v2WriteJSON(t, f.ctx, resume, wsprotocol.ResumeMessage{Type: wsprotocol.MessageTypeResume, Version: "v2", SessionID: ready.SessionID, ResumeToken: ready.ResumeToken})
	var rejection wsprotocol.V2ErrorMessage
	v2ReadJSON(t, f.ctx, resume, &rejection)
	if rejection.Code != wsprotocol.V2ErrorResumeUnavailable {
		t.Fatal("cancelled session remained resumable")
	}
	if backend.calls.Load() != 1 {
		t.Fatal("resume created a replacement RPC")
	}
}

// cancelled确认与本地归零均不等于远端模型Close完成。
func TestV2ExplicitCancelConfirmationDoesNotClaimNativeRelease(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer unblock()
	var created atomic.Int32
	worker, err := realasr.New(realasr.Config{}, func(context.Context) (realasr.Engine, error) {
		if created.Add(1) == 1 {
			return &leaseHeldEngine{closeEntered: entered, releaseClose: release}, nil
		}
		return &leaseHeldEngine{}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	server := &leaseExitServer{worker: worker, exited: make(chan error, 4)}
	a := newLeaseAllocator(t, newBaselineTCPWorkerClient(t, server))
	f := newLeaseGatewayFixture(t, a, Config{V2: &V2Config{ResumeWindow: time.Hour}})
	c, ready := startLeaseV2(t, f)
	if err := c.Write(f.ctx, websocket.MessageBinary, readerAudioFrame(0, "ab")); err != nil {
		t.Fatal(err)
	}
	v2ReadResult(t, f.ctx, c, 1, "partial")
	v2WriteJSON(t, f.ctx, c, wsprotocol.CancelMessage{Type: wsprotocol.MessageTypeCancel})
	for {
		var raw map[string]any
		v2ReadJSON(t, f.ctx, c, &raw)
		if raw["type"] == string(wsprotocol.MessageTypeCancelled) {
			break
		}
		if raw["type"] != string(wsprotocol.MessageTypeAudioAck) {
			t.Fatal("unexpected output")
		}
	}
	select {
	case <-entered:
	case <-f.ctx.Done():
		t.Fatal("remote Close not entered")
	}
	v2RequireIdle(t, f)
	requireLeaseReusable(t, a.pool)
	if _, ok := f.g.registry.lookup(ready.SessionID); ok {
		t.Fatal("cancelled identity retained")
	}
	client, err := wsclient.NewV2(wsclient.V2Config{URL: f.url + "/v2/asr"})
	if err != nil {
		t.Fatal(err)
	}
	result, runErr := client.Run(f.ctx, io.NopCloser(strings.NewReader("ab")))
	if runErr == nil || result.Completed {
		t.Fatal("remote busy reported complete")
	}
	v2RequireIdle(t, f)
	select {
	case err := <-server.exited:
		if status.Code(err) != codes.ResourceExhausted {
			t.Fatal(err)
		}
	case <-f.ctx.Done():
		t.Fatal("busy RPC did not exit")
	}
	if created.Load() != 1 {
		t.Fatal("busy request acquired native slot")
	}
	unblock()
	select {
	case <-server.exited:
	case <-f.ctx.Done():
		t.Fatal("remote Close did not finish")
	}
	result, runErr = client.Run(f.ctx, io.NopCloser(strings.NewReader("ab")))
	if runErr != nil || !result.Completed || created.Load() != 2 {
		t.Fatalf("actual release not reusable: %v", runErr)
	}
	v2RequireIdle(t, f)
}
