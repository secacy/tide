package realasr

import (
	"context"
	"errors"
	"io"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	asrv1 "github.com/secacy/tide-artisan/proto/tide/asr/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestSharedWorkerRPCAdmissionCancelAndReplacement(t *testing.T) {
	e, _ := newCommandExecutor(t, executorTestConfig(2), nil)
	w, err := New(Config{MaxSessions: 2}, func(ctx context.Context) (Engine, error) { return e.Open(ctx) })
	if err != nil {
		t.Fatal(err)
	}
	client, exits := startWorkerTestServer(t, w)
	base, stop := context.WithTimeout(t.Context(), 5*time.Second)
	defer stop()
	ctx, cancel := context.WithCancel(base)
	defer cancel()
	a, err := client.StreamingRecognize(ctx)
	if err != nil {
		t.Fatal(err)
	}
	b, err := client.StreamingRecognize(base)
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range []asrv1.ASRService_StreamingRecognizeClient{a, b} {
		if err := s.Send(&asrv1.StreamingRecognizeRequest{Data: []byte{1, 0}}); err != nil {
			t.Fatal(err)
		}
		if _, err := s.Recv(); err != nil {
			t.Fatal(err)
		}
	}
	if e.Snapshot().Sessions != 2 || len(w.active) != 2 {
		t.Fatal(e.Snapshot())
	}
	third, _ := client.StreamingRecognize(base)
	if _, err := third.Recv(); status.Code(err) != codes.ResourceExhausted {
		t.Fatal(err)
	}
	awaitWorkerTestExit(t, exits, codes.ResourceExhausted)
	cancel()
	if _, err := a.Recv(); status.Code(err) != codes.Canceled {
		t.Fatal(err)
	}
	awaitWorkerTestExit(t, exits, codes.Canceled)
	c, err := client.StreamingRecognize(base)
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range []asrv1.ASRService_StreamingRecognizeClient{b, c} {
		if s == c {
			if err := s.Send(&asrv1.StreamingRecognizeRequest{Data: []byte{2, 0}}); err != nil {
				t.Fatal(err)
			}
		}
		if err := s.CloseSend(); err != nil {
			t.Fatal(err)
		}
		finals := 0
		for {
			r, err := s.Recv()
			if err == io.EOF {
				break
			}
			if err != nil {
				t.Fatal(err)
			}
			if r.IsFinal {
				finals++
			}
		}
		if finals != 1 {
			t.Fatal(finals)
		}
		awaitWorkerTestExit(t, exits, codes.OK)
	}
	if e.Snapshot().Sessions != 0 || len(w.active) != 0 {
		t.Fatal(e.Snapshot())
	}
}

func TestSharedWorkerSlowSendDoesNotHoldOwner(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e, m := newCommandExecutor(t, executorTestConfig(2), nil)
		w, err := New(Config{MaxSessions: 2}, func(ctx context.Context) (Engine, error) { return e.Open(ctx) })
		if err != nil {
			t.Fatal(err)
		}
		gate := m.barrier()
		a := &workerTestStream{ctx: context.Background(), requests: []*asrv1.StreamingRecognizeRequest{{Data: []byte{1, 0}}}, onSend: func(*asrv1.StreamingRecognizeResponse) error { gate.block(); return io.ErrClosedPipe }}
		da := asyncCommand(func() error { return w.StreamingRecognize(a) })
		<-gate.entered
		b := &workerTestStream{ctx: context.Background(), requests: []*asrv1.StreamingRecognizeRequest{{Data: []byte{2, 0}}}}
		if err := w.StreamingRecognize(b); err != nil {
			t.Fatal(err)
		}
		if !b.responses[len(b.responses)-1].IsFinal {
			t.Fatal("other stream could not finish")
		}
		if e.Snapshot().Sessions != 1 {
			t.Fatal(e.Snapshot())
		}
		gate.unblock()
		requireCommand(t, da, io.ErrClosedPipe)
	})
}

func TestSharedWorkerFinalDoesNotHideCleanupFault(t *testing.T) {
	for _, segmented := range []bool{false, true} {
		t.Run(map[bool]string{false: "single", true: "boundary"}[segmented], func(t *testing.T) {
			e, _ := newCommandExecutor(t, executorTestConfig(1), nil)
			cfg := Config{MaxAudioBytes: 4, MaxChunkBytes: 2}
			var w *Worker
			var err error
			if segmented {
				w, err = NewSegmented(cfg, 2, e.Open)
			} else {
				w, err = New(cfg, func(ctx context.Context) (Engine, error) { return e.Open(ctx) })
			}
			if err != nil {
				t.Fatal(err)
			}
			s := &workerTestStream{ctx: context.Background(), requests: []*asrv1.StreamingRecognizeRequest{{Data: []byte{1, 0}}}, onSend: func(r *asrv1.StreamingRecognizeResponse) error {
				if r.IsFinal {
					e.Abort(ErrExecutorFault)
				}
				return nil
			}}
			if err := w.StreamingRecognize(s); status.Code(err) != codes.Unavailable {
				t.Fatal("final became success despite fault", err)
			}
			if !s.responses[len(s.responses)-1].IsFinal {
				t.Fatal("test did not send final")
			}
		})
	}
}

func TestSharedWorkerModelFailureClassification(t *testing.T) {
	for _, tc := range []struct {
		err  error
		code codes.Code
	}{
		{ErrExecutorCapacity, codes.ResourceExhausted}, {ErrExecutorBudget, codes.ResourceExhausted}, {ErrExecutorFault, codes.Unavailable},
		{ErrExecutorStopping, codes.Unavailable}, {ErrExecutorInput, codes.InvalidArgument}, {ErrExecutorText, codes.Internal},
		{errors.New("private native path and transcript"), codes.Internal},
	} {
		w, _ := New(Config{}, func(context.Context) (Engine, error) { return nil, tc.err })
		err := w.StreamingRecognize(&workerTestStream{ctx: context.Background()})
		if status.Code(err) != tc.code || strings.Contains(err.Error(), "private") {
			t.Fatal(err)
		}
	}
}
