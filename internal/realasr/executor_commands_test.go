package realasr

import (
	"context"
	"errors"
	"fmt"
	"math"
	"reflect"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	asrv1 "github.com/secacy/tide-artisan/proto/tide/asr/v1"
)

// commandTestStream shares the lifecycle tracker with M1 and supplies isolated
// recognition state. Hooks execute inside the tracked owner call.
type commandTestStream struct {
	*executorTestStream
	sum                           float32
	pending, decodes, resultCalls int
	readyCalls                    int
	text                          string
	onAccept                      func([]float32) error
	onReady                       func() (bool, error)
	onDecode                      func() error
	onResult                      func() (string, error)
}

func (s *commandTestStream) Accept(samples []float32) error {
	defer s.model.enter(fmt.Sprintf("accept:%d", s.id))()
	if s.onAccept != nil {
		if err := s.onAccept(samples); err != nil {
			return err
		}
	}
	for _, sample := range samples {
		s.sum += sample
	}
	s.pending++
	return nil
}
func (s *commandTestStream) Ready() (bool, error) {
	defer s.model.enter(fmt.Sprintf("ready:%d", s.id))()
	s.readyCalls++
	if s.onReady != nil {
		return s.onReady()
	}
	return s.pending > 0, nil
}
func (s *commandTestStream) Decode() error {
	defer s.model.enter(fmt.Sprintf("decode:%d", s.id))()
	if s.onDecode != nil {
		if err := s.onDecode(); err != nil {
			return err
		}
	}
	if s.pending == 0 {
		return errors.New("fake decode without work")
	}
	s.pending--
	s.decodes++
	s.text = fmt.Sprintf("%.0f:%d", s.sum, s.decodes)
	return nil
}
func (s *commandTestStream) Result() (string, error) {
	defer s.model.enter(fmt.Sprintf("result:%d", s.id))()
	s.resultCalls++
	if s.onResult != nil {
		return s.onResult()
	}
	return s.text, nil
}
func (s *commandTestStream) Finish() error {
	defer s.model.enter(fmt.Sprintf("finish:%d", s.id))()
	s.pending++
	return nil
}

func newCommandExecutor(t *testing.T, cfg ExecutorConfig, setup func(*commandTestStream)) (*Executor, *executorTestModel) {
	t.Helper()
	m := &executorTestModel{}
	m.onOpen = func(_ context.Context, id int) (Engine, error) {
		s := &commandTestStream{executorTestStream: m.newStream(id)}
		if setup != nil {
			setup(s)
		}
		return s, nil
	}
	e, err := StartExecutor(context.Background(), cfg, func(context.Context) (SharedModel, error) { return m, nil })
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cleanupExecutorTest(e, m); assertExecutorModelClosed(t, m) })
	return e, m
}

func openCommandEngine(t *testing.T, e *Executor, ctx context.Context) *executorEngine {
	t.Helper()
	engine, err := e.Open(ctx)
	if err != nil {
		t.Fatal(err)
	}
	return engine.(*executorEngine)
}

func commandReady(t *testing.T, h *executorEngine) {
	t.Helper()
	ready, err := h.Ready()
	if !ready || err != nil {
		t.Fatalf("ready=%v err=%v", ready, err)
	}
}

func asyncCommand(fn func() error) <-chan error {
	done := make(chan error, 1)
	go func() { done <- fn() }()
	return done
}

func requireCommandBlocked(t *testing.T, done <-chan error) {
	t.Helper()
	select {
	case err := <-done:
		t.Fatalf("command returned early: %v", err)
	default:
	}
}

func requireCommand(t *testing.T, done <-chan error, want error) {
	t.Helper()
	if err := <-done; !errors.Is(err, want) {
		t.Fatalf("command=%v want=%v", err, want)
	}
}

func TestExecutorCommandConcurrentStreams(t *testing.T) {
	e, m := newCommandExecutor(t, executorTestConfig(2), nil)
	a, b := openCommandEngine(t, e, context.Background()), openCommandEngine(t, e, context.Background())
	e.StopAccepting() // 已接纳的命令仍可执行；新建立即拒绝。
	if _, err := e.Open(context.Background()); !errors.Is(err, ErrExecutorStopping) {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	results := make(chan error, 2)
	for index, h := range []*executorEngine{a, b} {
		wg.Go(func() {
			for step := 1; step <= 20; step++ {
				if err := h.Accept([]float32{float32(index + 1)}); err != nil {
					results <- err
					return
				}
				ready, err := h.Ready()
				if err != nil || !ready {
					results <- fmt.Errorf("ready %v %v", ready, err)
					return
				}
				if err := h.Decode(); err != nil {
					results <- err
					return
				}
				text, err := h.Result()
				if err != nil || text != fmt.Sprintf("%d:%d", (index+1)*step, step) {
					results <- fmt.Errorf("cross-stream text %q %v", text, err)
					return
				}
			}
			results <- h.Finish()
		})
	}
	wg.Wait()
	for range 2 {
		if err := <-results; err != nil {
			t.Fatal(err)
		}
	}
	a.Close()
	b.Close()
	if err := e.Wait(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := e.Snapshot(); got != (ExecutorSnapshot{}) {
		t.Fatal(got)
	}
	assertExecutorModelClosed(t, m)
}

func TestExecutorDecodeSnapshotDoesNotWaitBehindAnotherDecode(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var first, second *commandTestStream
		e, m := newCommandExecutor(t, executorTestConfig(2), func(s *commandTestStream) {
			if s.id == 1 {
				first = s
			} else {
				second = s
			}
		})
		a, b := openCommandEngine(t, e, context.Background()), openCommandEngine(t, e, context.Background())
		_ = a.Accept([]float32{1})
		_ = b.Accept([]float32{2})
		commandReady(t, a)
		commandReady(t, b)
		ga, gb := m.barrier(), m.barrier()
		first.onDecode = func() error { ga.block(); return nil }
		second.onDecode = func() error { gb.block(); return nil }
		da := asyncCommand(a.Decode)
		<-ga.entered
		db := asyncCommand(b.Decode)
		synctest.Wait()
		ga.unblock()
		requireCommand(t, da, nil)
		<-gb.entered
		// B 卡在原生 Decode，A 的结果已经是独立快照，应无需 owner。
		cached := asyncCommand(func() error {
			text, err := a.Result()
			if err == nil && text != "1:1" {
				return fmt.Errorf("bad snapshot %q", text)
			}
			return err
		})
		synctest.Wait()
		requireCommand(t, cached, nil)
		if first.resultCalls != 1 {
			t.Fatal("Decode did not capture exactly one snapshot")
		}
		// 缓存只消费一次，第二次 Result 要取得新快照。
		fresh := asyncCommand(func() error { _, err := a.Result(); return err })
		synctest.Wait()
		requireCommandBlocked(t, fresh)
		gb.unblock()
		requireCommand(t, db, nil)
		requireCommand(t, fresh, nil)
		if first.resultCalls != 2 {
			t.Fatal(first.resultCalls)
		}
		m.mu.Lock()
		events := append([]string(nil), m.events...)
		m.mu.Unlock()
		find := func(value string) int {
			for i, v := range events {
				if v == value {
					return i
				}
			}
			return -1
		}
		if find("result:1:enter") > find("decode:2:enter") {
			t.Fatal("result retrieval lost its decode turn", events)
		}
		a.Close()
		b.Close()
	})
}

func TestExecutorSampleBudgetCoversActualCallAndRejectsWithoutWaiting(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := executorTestConfig(2)
		cfg.MaxChunkSamples = 2
		cfg.MaxRetainedSampleBytes = 8
		var stream *commandTestStream
		e, m := newCommandExecutor(t, cfg, func(s *commandTestStream) {
			if s.id == 1 {
				stream = s
			}
		})
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		a, b := openCommandEngine(t, e, ctx), openCommandEngine(t, e, context.Background())
		gate := m.barrier()
		input := []float32{2, 3}
		stream.onAccept = func(copied []float32) error {
			if &copied[0] == &input[0] || !reflect.DeepEqual(copied, input) {
				t.Error("missing independent bounded copy")
			}
			gate.block()
			return nil
		}
		done := asyncCommand(func() error { return a.Accept(input) })
		<-gate.entered
		if got := e.Snapshot(); got.RunningCommands != 1 || got.RetainedSampleBytes != 8 {
			t.Fatal(got)
		}
		if err := b.Accept([]float32{1}); !errors.Is(err, ErrExecutorBudget) {
			t.Fatal(err)
		}
		if err := b.Accept(nil); !errors.Is(err, ErrExecutorInput) {
			t.Fatal(err)
		}
		if err := b.Accept([]float32{1, 2, 3}); !errors.Is(err, ErrExecutorInput) {
			t.Fatal(err)
		}
		cancel()
		synctest.Wait()
		requireCommandBlocked(t, done)
		if e.Snapshot().RetainedSampleBytes != 8 {
			t.Fatal("cancel released in-use samples")
		}
		gate.unblock()
		requireCommand(t, done, context.Canceled)
		a.Close()
		if err := b.Accept([]float32{9, 8}); err != nil {
			t.Fatal("budget did not become reusable", err)
		}
		if e.Snapshot().RetainedSampleBytes != 0 {
			t.Fatal(e.Snapshot())
		}
		b.Close()
	})
}

func TestExecutorQueuedCancellationWaitsForOwnerAndStreamClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := executorTestConfig(2)
		cfg.MaxChunkSamples = 2
		cfg.MaxRetainedSampleBytes = 8
		var first *commandTestStream
		e, m := newCommandExecutor(t, cfg, func(s *commandTestStream) {
			if s.id == 1 {
				first = s
			}
		})
		a := openCommandEngine(t, e, context.Background())
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		b := openCommandEngine(t, e, ctx)
		_ = a.Accept([]float32{1})
		commandReady(t, a)
		gate, closing := m.barrier(), m.barrier()
		first.onDecode = func() error { gate.block(); return nil }
		m.onStreamClose = func(id int) {
			if id == 2 {
				closing.block()
			}
		}
		da := asyncCommand(a.Decode)
		<-gate.entered
		input := []float32{4, 5}
		db := asyncCommand(func() error { return b.Accept(input) })
		synctest.Wait()
		if got := e.Snapshot(); got.QueuedCommands != 1 || got.RetainedSampleBytes != 8 {
			t.Fatal(got)
		}
		cancel()
		synctest.Wait()
		requireCommandBlocked(t, db)
		gate.unblock()
		requireCommand(t, da, nil)
		<-closing.entered
		if e.Snapshot().RetainedSampleBytes != 8 {
			t.Fatal("queued payload lifetime ended before retirement cleanup")
		}
		requireCommandBlocked(t, db)
		if _, err := e.Open(context.Background()); !errors.Is(err, ErrExecutorCapacity) {
			t.Fatal(err)
		}
		closing.unblock()
		requireCommand(t, db, context.Canceled)
		b.Close()
		if e.Snapshot().RetainedSampleBytes != 0 {
			t.Fatal(e.Snapshot())
		}
		m.mu.Lock()
		events := strings.Join(m.events, ",")
		m.mu.Unlock()
		if strings.Contains(events, "accept:2:enter") {
			t.Fatal("canceled queued input reached backend")
		}
		replacement := openCommandEngine(t, e, context.Background())
		replacement.Close()
		a.Close()
	})
}

func TestExecutorCancelInsideDecodeSkipsSnapshotAndKeepsOtherStream(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var first *commandTestStream
		e, m := newCommandExecutor(t, executorTestConfig(2), func(s *commandTestStream) {
			if s.id == 1 {
				first = s
			}
		})
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		a, b := openCommandEngine(t, e, ctx), openCommandEngine(t, e, context.Background())
		_ = a.Accept([]float32{1})
		commandReady(t, a)
		gate := m.barrier()
		first.onDecode = func() error { gate.block(); return nil }
		done := asyncCommand(a.Decode)
		<-gate.entered
		cancel()
		synctest.Wait()
		requireCommandBlocked(t, done)
		gate.unblock()
		requireCommand(t, done, context.Canceled)
		a.Close()
		if first.resultCalls != 0 {
			t.Fatal("new C call started after cancellation")
		}
		select {
		case <-e.Failed():
			t.Fatal("RPC cancellation poisoned shared model")
		default:
		}
		if err := b.Accept([]float32{7}); err != nil {
			t.Fatal(err)
		}
		commandReady(t, b)
		if err := b.Decode(); err != nil {
			t.Fatal(err)
		}
		if text, err := b.Result(); text != "7:1" || err != nil {
			t.Fatal(text, err)
		}
		b.Close()
	})
}

func TestExecutorReadyCacheAndSegmentSnapshotInvalidation(t *testing.T) {
	e, _ := newCommandExecutor(t, executorTestConfig(1), nil)
	h := openCommandEngine(t, e, context.Background())
	if err := h.Decode(); !errors.Is(err, ErrExecutorState) {
		t.Fatal("missing Ready was accepted", err)
	}
	if err := h.Finish(); !errors.Is(err, ErrExecutorState) {
		t.Fatal("empty Finish was accepted", err)
	}
	_ = h.Accept([]float32{2})
	commandReady(t, h)
	_ = h.Accept([]float32{3})
	if err := h.Decode(); !errors.Is(err, ErrExecutorState) {
		t.Fatal("Accept did not invalidate Ready", err)
	}
	commandReady(t, h)
	if err := h.Decode(); err != nil {
		t.Fatal(err)
	}
	if err := h.Finish(); err != nil {
		t.Fatal(err)
	}
	if err := h.Decode(); !errors.Is(err, ErrExecutorState) {
		t.Fatal("Finish did not invalidate Ready", err)
	}
	commandReady(t, h)
	_ = h.Decode()
	h.ReleaseSegment()
	if text, err := h.Result(); text != "" || !errors.Is(err, ErrExecutorState) {
		t.Fatal("old segment snapshot escaped", text, err)
	}
	if err := h.StartSegment(); err != nil {
		t.Fatal(err)
	}
	if text, err := h.Result(); text != "" || err != nil {
		t.Fatal("new segment has stale text", text, err)
	}
	if err := h.StartSegment(); !errors.Is(err, ErrExecutorState) {
		t.Fatal(err)
	}
	_ = h.Accept([]float32{9})
	commandReady(t, h)
	_ = h.Decode()
	if text, err := h.Result(); text != "9:1" || err != nil {
		t.Fatal(text, err)
	}
	h.Close()
	if err := h.terminalError(); err != nil {
		t.Fatal("normal Close became failure", err)
	}
}

func TestExecutorBadTextIsLocalAndDoesNotEnterCache(t *testing.T) {
	for _, text := range []string{strings.Repeat("x", 4097), string([]byte{0xff})} {
		t.Run(fmt.Sprintf("bytes-%d", len(text)), func(t *testing.T) {
			var first *commandTestStream
			e, _ := newCommandExecutor(t, executorTestConfig(2), func(s *commandTestStream) {
				if s.id == 1 {
					first = s
				}
			})
			a, b := openCommandEngine(t, e, context.Background()), openCommandEngine(t, e, context.Background())
			first.onResult = func() (string, error) { return text, nil }
			_ = a.Accept([]float32{1})
			commandReady(t, a)
			if err := a.Decode(); !errors.Is(err, ErrExecutorText) {
				t.Fatal(err)
			}
			if a.cached {
				t.Fatal("bad snapshot entered cache")
			}
			select {
			case <-e.Failed():
				t.Fatal("text limit poisoned other streams")
			default:
			}
			if err := b.Accept([]float32{8}); err != nil {
				t.Fatal(err)
			}
			commandReady(t, b)
			_ = b.Decode()
			if got, err := b.Result(); got != "8:1" || err != nil {
				t.Fatal(got, err)
			}
			a.Close()
			b.Close()
		})
	}
}

func TestExecutorQueuedFlowsAreNotOvertakenByHotFlow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var first *commandTestStream
		e, m := newCommandExecutor(t, executorTestConfig(3), func(s *commandTestStream) {
			if s.id == 1 {
				first = s
			}
		})
		a, b, c := openCommandEngine(t, e, context.Background()), openCommandEngine(t, e, context.Background()), openCommandEngine(t, e, context.Background())
		_ = a.Accept([]float32{1})
		commandReady(t, a)
		gate := m.barrier()
		first.onDecode = func() error { gate.block(); return nil }
		m.mu.Lock()
		initial := len(m.events)
		m.mu.Unlock()
		hot := asyncCommand(func() error {
			if err := a.Decode(); err != nil {
				return err
			}
			for range 3 {
				if _, err := a.Ready(); err != nil {
					return err
				}
			}
			return nil
		})
		<-gate.entered
		coldB := asyncCommand(func() error { _, err := b.Ready(); return err })
		coldC := asyncCommand(func() error { _, err := c.Ready(); return err })
		synctest.Wait()
		if e.Snapshot().QueuedCommands != 2 {
			t.Fatal(e.Snapshot())
		}
		gate.unblock()
		requireCommand(t, coldB, nil)
		requireCommand(t, coldC, nil)
		requireCommand(t, hot, nil)
		m.mu.Lock()
		events := append([]string(nil), m.events[initial:]...)
		m.mu.Unlock()
		var order []string
		for _, v := range events {
			if strings.HasPrefix(v, "ready:") && strings.HasSuffix(v, ":enter") {
				order = append(order, v)
			}
		}
		if len(order) != 5 || order[0] != "ready:2:enter" || order[1] != "ready:3:enter" {
			t.Fatal("queued streams overtaken", order)
		}
		a.Close()
		b.Close()
		c.Close()
	})
}

func TestExecutorCommandFaultVisibleBeforeBlockedClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var first *commandTestStream
		e, m := newCommandExecutor(t, executorTestConfig(2), func(s *commandTestStream) {
			if s.id == 1 {
				first = s
			}
		})
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		a, b := openCommandEngine(t, e, ctx), openCommandEngine(t, e, context.Background())
		_ = a.Accept([]float32{1})
		commandReady(t, a)
		gate, closing := m.barrier(), m.barrier()
		first.onDecode = func() error { gate.block(); return ErrExecutorFault }
		m.onStreamClose = func(id int) {
			if id == 1 {
				closing.block()
			}
		}
		da := asyncCommand(a.Decode)
		<-gate.entered
		db := asyncCommand(func() error { return b.Accept([]float32{2}) })
		synctest.Wait()
		cancel()
		gate.unblock()
		requireCommand(t, da, ErrExecutorFault)
		<-closing.entered
		select {
		case <-e.Failed():
		default:
			t.Fatal("fault hidden behind Close")
		}
		if _, err := e.Open(context.Background()); !errors.Is(err, ErrExecutorFault) {
			t.Fatal(err)
		}
		closing.unblock()
		requireCommand(t, db, ErrExecutorFault)
		a.Close()
		b.Close()
		if err := e.Wait(context.Background()); !errors.Is(err, ErrExecutorFault) {
			t.Fatal(err)
		}
	})
}

func TestExecutorCommandObservationAndSkippedQueue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var e *Executor
		observed := make(chan ExecutorObservation, 16)
		cfg := executorTestConfig(2)
		cfg.Observe = func(o ExecutorObservation) { _ = e.Snapshot(); observed <- o } // 锁外调用，可安全读取快照。
		var first *commandTestStream
		var m *executorTestModel
		e, m = newCommandExecutor(t, cfg, func(s *commandTestStream) {
			if s.id == 1 {
				first = s
			}
		})
		a := openCommandEngine(t, e, context.Background())
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		b := openCommandEngine(t, e, ctx)
		gate := m.barrier()
		first.onAccept = func([]float32) error { gate.block(); return nil }
		da := asyncCommand(func() error { return a.Accept([]float32{1}) })
		<-gate.entered
		db := asyncCommand(func() error { return b.Accept([]float32{2}) })
		synctest.Wait()
		cancel()
		time.Sleep(2 * time.Second)
		gate.unblock()
		requireCommand(t, da, nil)
		requireCommand(t, db, context.Canceled)
		x, y := <-observed, <-observed
		if x.Kind != "accept" || x.Skipped || x.Failed || x.StartedAt.Before(x.EnqueuedAt) || x.FinishedAt.Sub(x.StartedAt) != 2*time.Second {
			t.Fatal(x)
		}
		if !y.Skipped || !y.Failed || !y.StartedAt.IsZero() || y.FinishedAt.Sub(y.EnqueuedAt) != 2*time.Second || y.SessionID == x.SessionID || y.CommandID <= x.CommandID {
			t.Fatal(y)
		}
		if e.Snapshot().RetainedSampleBytes != 0 {
			t.Fatal(e.Snapshot())
		}
		a.Close()
		b.Close()
	})
}

func TestExecutorCommandReentryAndConcurrentClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var stream *commandTestStream
		e, m := newCommandExecutor(t, executorTestConfig(1), func(s *commandTestStream) { stream = s })
		h := openCommandEngine(t, e, context.Background())
		gate := m.barrier()
		stream.onAccept = func([]float32) error { gate.block(); return nil }
		done := asyncCommand(func() error { return h.Accept([]float32{1}) })
		<-gate.entered
		if _, err := h.Result(); !errors.Is(err, ErrExecutorCommandBusy) {
			t.Fatal(err)
		}
		var closes sync.WaitGroup
		for range 8 {
			closes.Go(h.Close)
		}
		synctest.Wait()
		requireCommandBlocked(t, done)
		gate.unblock()
		requireCommand(t, done, errExecutorSessionClosed)
		closes.Wait()
		if err := h.terminalError(); err != nil {
			t.Fatal(err)
		}
		if got := e.Snapshot(); got != (ExecutorSnapshot{}) {
			t.Fatal(got)
		}
	})
}

func TestExecutorDiagnosticSequencesNeverWrap(t *testing.T) {
	e, _ := newCommandExecutor(t, executorTestConfig(2), nil)
	h := openCommandEngine(t, e, context.Background())
	e.mu.Lock()
	e.nextCommandID = math.MaxUint64
	e.nextSessionID = math.MaxUint64
	e.mu.Unlock()
	if err := h.Accept([]float32{1}); !errors.Is(err, ErrExecutorSequence) {
		t.Fatal(err)
	}
	if _, err := e.Open(context.Background()); !errors.Is(err, ErrExecutorSequence) {
		t.Fatal(err)
	}
	if e.Snapshot().RetainedSampleBytes != 0 {
		t.Fatal(e.Snapshot())
	}
	h.Close()
}

func TestExecutorEngineWorksWithExistingSegmentedWorker(t *testing.T) {
	e, _ := newCommandExecutor(t, executorTestConfig(1), nil)
	w, err := NewSegmented(Config{MaxAudioBytes: 10, MaxChunkBytes: 4, EmitInputAnchors: true}, 4, e.Open)
	if err != nil {
		t.Fatal(err)
	}
	s := &workerTestStream{ctx: context.Background(), requests: []*asrv1.StreamingRecognizeRequest{{Data: []byte{1, 0, 2, 0}}, {Data: []byte{3, 0}}}}
	if err := w.StreamingRecognize(s); err != nil {
		t.Fatal(err)
	}
	var finals []*asrv1.StreamingRecognizeResponse
	for _, r := range s.responses {
		if r.IsFinal {
			finals = append(finals, r)
		}
	}
	if len(finals) != 2 || finals[0].InputAnchor.EndOffset != 4 || finals[0].InputAnchor.Origin != asrv1.ResultInputAnchor_SEGMENT_END || finals[1].InputAnchor.EndOffset != 6 || finals[1].InputAnchor.Origin != asrv1.ResultInputAnchor_INPUT_END {
		t.Fatal(finals)
	}
	if e.Snapshot().Sessions != 0 {
		t.Fatal("Worker did not close its proxy")
	}
	e.StopAccepting()
	if err := e.Wait(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func TestExecutorSnapshotCacheInvalidatedByInputFinishAndCancellation(t *testing.T) {
	for _, operation := range []string{"accept", "finish", "cancel"} {
		t.Run(operation, func(t *testing.T) {
			var backend *commandTestStream
			e, _ := newCommandExecutor(t, executorTestConfig(1), func(s *commandTestStream) { backend = s })
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			h := openCommandEngine(t, e, ctx)
			_ = h.Accept([]float32{1})
			commandReady(t, h)
			if err := h.Decode(); err != nil {
				t.Fatal(err)
			}
			if backend.resultCalls != 1 {
				t.Fatal(backend.resultCalls)
			}
			switch operation {
			case "accept":
				if err := h.Accept([]float32{9}); err != nil {
					t.Fatal(err)
				}
			case "finish":
				if err := h.Finish(); err != nil {
					t.Fatal(err)
				}
			case "cancel":
				cancel()
			}
			_, err := h.Result()
			if operation == "cancel" {
				if !errors.Is(err, context.Canceled) || backend.resultCalls != 1 {
					t.Fatal(err, backend.resultCalls)
				}
			} else if err != nil || backend.resultCalls != 2 {
				t.Fatal("stale cache survived input mutation", err, backend.resultCalls)
			}
			h.Close()
			if h.cached || h.text != "" {
				t.Fatal("Close retained local snapshot")
			}
		})
	}
}

func TestExecutorStartSegmentCancellationWaitsForLateStreamRollback(t *testing.T) {
	for _, fault := range []bool{false, true} {
		t.Run(fmt.Sprintf("shared-fault-%v", fault), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				e, m := newCommandExecutor(t, executorTestConfig(1), nil)
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				h := openCommandEngine(t, e, ctx)
				h.ReleaseSegment()
				opening, closing := m.barrier(), m.barrier()
				original := m.onOpen
				m.onOpen = func(ctx context.Context, id int) (Engine, error) {
					if id == 2 {
						opening.block()
					}
					s, err := original(ctx, id)
					if id == 2 && fault {
						return s, ErrExecutorFault
					}
					return s, err
				}
				m.onStreamClose = func(id int) {
					if id == 2 {
						closing.block()
					}
				}
				done := asyncCommand(h.StartSegment)
				<-opening.entered
				cancel()
				synctest.Wait()
				requireCommandBlocked(t, done)
				opening.unblock()
				<-closing.entered
				requireCommandBlocked(t, done)
				if got := e.Snapshot(); got.Sessions != 1 || got.RunningCommands != 1 {
					t.Fatal(got)
				}
				if _, err := e.Open(context.Background()); !errors.Is(err, ErrExecutorCapacity) && !(fault && errors.Is(err, ErrExecutorFault)) {
					t.Fatal(err)
				}
				closing.unblock()
				want := error(context.Canceled)
				if fault {
					want = ErrExecutorFault
				}
				requireCommand(t, done, want)
				h.Close()
				if !fault {
					select {
					case <-e.Failed():
						t.Fatal("late successful creation poisoned model")
					default:
					}
					replacement := openCommandEngine(t, e, context.Background())
					replacement.Close()
				} else if err := e.Wait(context.Background()); !errors.Is(err, ErrExecutorFault) {
					t.Fatal(err)
				}
			})
		})
	}
}
