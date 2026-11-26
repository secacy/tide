package realasr

import (
	"context"
	"errors"
	"fmt"
	"math"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

type executorTestBarrier struct {
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (b *executorTestBarrier) block()   { close(b.entered); <-b.release }
func (b *executorTestBarrier) unblock() { b.once.Do(func() { close(b.release) }) }

// 故意在创建/关闭中阻塞；tracker 记录后端是否被并发调用。
type executorTestModel struct {
	mu            sync.Mutex
	events        []string
	streams       []*executorTestStream
	barriers      []*executorTestBarrier
	inBackend     atomic.Int32
	overlapped    atomic.Bool
	opens         atomic.Int32
	closes        atomic.Int32
	onOpen        func(context.Context, int) (Engine, error)
	onModelClose  func()
	onStreamClose func(int)
}

func (m *executorTestModel) record(event string) {
	m.mu.Lock()
	m.events = append(m.events, event)
	m.mu.Unlock()
}

func (m *executorTestModel) enter(event string) func() {
	if m.inBackend.Add(1) != 1 {
		m.overlapped.Store(true)
	}
	m.record(event + ":enter")
	return func() { m.record(event + ":return"); m.inBackend.Add(-1) }
}

func (m *executorTestModel) barrier() *executorTestBarrier {
	b := &executorTestBarrier{entered: make(chan struct{}), release: make(chan struct{})}
	m.mu.Lock()
	m.barriers = append(m.barriers, b)
	m.mu.Unlock()
	return b
}

func (m *executorTestModel) newStream(id int) *executorTestStream {
	s := &executorTestStream{model: m, id: id}
	m.mu.Lock()
	m.streams = append(m.streams, s)
	m.mu.Unlock()
	return s
}

func (m *executorTestModel) OpenStream(ctx context.Context) (Engine, error) {
	id := int(m.opens.Add(1))
	defer m.enter(fmt.Sprintf("open:%d", id))()
	if m.onOpen != nil {
		return m.onOpen(ctx, id)
	}
	return m.newStream(id), nil
}

func (m *executorTestModel) Close() {
	defer m.enter("model-close")()
	if m.onModelClose != nil {
		m.onModelClose()
	}
	m.closes.Add(1)
}

type executorTestStream struct {
	model  *executorTestModel
	id     int
	closed atomic.Int32
}

func (*executorTestStream) Accept([]float32) error  { panic("M1 must not submit audio") }
func (*executorTestStream) Ready() (bool, error)    { panic("M1 must not check readiness") }
func (*executorTestStream) Decode() error           { panic("M1 must not decode") }
func (*executorTestStream) Result() (string, error) { panic("M1 must not read text") }
func (*executorTestStream) Finish() error           { panic("M1 must not finish audio") }
func (s *executorTestStream) Close() {
	defer s.model.enter(fmt.Sprintf("stream-close:%d", s.id))()
	if s.model.onStreamClose != nil {
		s.model.onStreamClose(s.id)
	}
	s.closed.Add(1)
}

func executorTestConfig(n int) ExecutorConfig {
	return ExecutorConfig{MaxSessions: n, MaxChunkSamples: 1600, MaxRetainedSampleBytes: uint64(n) * 6400, MaxTextBytes: 4096}
}

func startExecutorTest(t *testing.T, m *executorTestModel, n int) *Executor {
	t.Helper()
	e, err := StartExecutor(context.Background(), executorTestConfig(n), func(context.Context) (SharedModel, error) {
		defer m.enter("model-create")()
		return m, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return e
}

func cleanupExecutorTest(e *Executor, m *executorTestModel) {
	m.mu.Lock()
	barriers := append([]*executorTestBarrier(nil), m.barriers...)
	m.mu.Unlock()
	for _, b := range barriers {
		b.unblock()
	}
	e.Abort(nil)
	_ = e.Wait(context.Background())
}

func assertExecutorModelClosed(t *testing.T, m *executorTestModel) {
	t.Helper()
	if m.overlapped.Load() || m.inBackend.Load() != 0 || m.closes.Load() != 1 {
		t.Fatalf("backend overlap=%v in_use=%d model closes=%d", m.overlapped.Load(), m.inBackend.Load(), m.closes.Load())
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, s := range m.streams {
		if s.closed.Load() != 1 {
			t.Fatalf("stream %d closed %d times", s.id, s.closed.Load())
		}
	}
	if len(m.events) < 2 || m.events[len(m.events)-1] != "model-close:return" {
		t.Fatalf("model not last: %v", m.events)
	}
}

type executorTestOpenResult struct {
	slot *executorSlot
	err  error
}

func asyncExecutorOpen(e *Executor, ctx context.Context) <-chan executorTestOpenResult {
	out := make(chan executorTestOpenResult, 1)
	go func() { s, err := e.openSession(ctx); out <- executorTestOpenResult{s, err} }()
	return out
}

func asyncExecutorClose(e *Executor, s *executorSlot) <-chan struct{} {
	done := make(chan struct{})
	go func() { e.closeSession(s); close(done) }()
	return done
}

func executorTestOpenReturned(t *testing.T, result <-chan executorTestOpenResult) executorTestOpenResult {
	t.Helper()
	select {
	case r := <-result:
		return r
	default:
		t.Fatal("Open has not returned")
		return executorTestOpenResult{}
	}
}

func executorTestStillBlocked(t *testing.T, done <-chan struct{}) {
	t.Helper()
	select {
	case <-done:
		t.Fatal("operation returned before actual release")
	default:
	}
}

func executorTestSlots(e *Executor) int {
	e.mu.Lock()
	defer e.mu.Unlock()
	n := 0
	for _, s := range e.slots {
		if s != nil {
			n++
		}
	}
	return n
}

func TestExecutorConstruction(t *testing.T) {
	valid := executorTestConfig(2)
	configs := map[string]ExecutorConfig{
		"zero": {}, "negative sessions": {MaxSessions: -1, MaxChunkSamples: 1, MaxRetainedSampleBytes: 4, MaxTextBytes: 1},
		"no samples":         {MaxSessions: 1, MaxRetainedSampleBytes: 4, MaxTextBytes: 1},
		"no text":            {MaxSessions: 1, MaxChunkSamples: 1, MaxRetainedSampleBytes: 4},
		"small budget":       {MaxSessions: 1, MaxChunkSamples: 2, MaxRetainedSampleBytes: 7, MaxTextBytes: 1},
		"sample overflow":    {MaxSessions: 1, MaxChunkSamples: math.MaxInt, MaxRetainedSampleBytes: math.MaxUint64, MaxTextBytes: 1},
		"slot overflow":      {MaxSessions: math.MaxInt, MaxChunkSamples: 1, MaxRetainedSampleBytes: math.MaxUint64, MaxTextBytes: 1},
		"aggregate overflow": {MaxSessions: 8, MaxChunkSamples: math.MaxInt / 4, MaxRetainedSampleBytes: math.MaxUint64, MaxTextBytes: 1},
	}
	called := false
	factory := func(context.Context) (SharedModel, error) { called = true; return nil, nil }
	for name, cfg := range configs {
		t.Run(name, func(t *testing.T) {
			if e, err := StartExecutor(context.Background(), cfg, factory); e != nil || !errors.Is(err, ErrExecutorConfig) {
				t.Fatalf("executor=%v err=%v", e, err)
			}
		})
	}
	if called {
		t.Fatal("invalid configuration reached factory")
	}
	if e, err := StartExecutor(nil, valid, factory); e != nil || err == nil {
		t.Fatal("nil startup context accepted")
	}
	if e, err := StartExecutor(context.Background(), valid, nil); e != nil || err == nil {
		t.Fatal("nil factory accepted")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if e, err := StartExecutor(ctx, valid, factory); e != nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled startup=(%v,%v)", e, err)
	}
	if called {
		t.Fatal("pre-canceled startup reached factory")
	}
	for _, typed := range []bool{false, true} {
		t.Run(fmt.Sprintf("nil model typed=%v", typed), func(t *testing.T) {
			f := func(context.Context) (SharedModel, error) {
				if typed {
					var m *executorTestModel
					return m, nil
				}
				return nil, nil
			}
			if e, err := StartExecutor(context.Background(), valid, f); e != nil || !errors.Is(err, ErrExecutorFault) {
				t.Fatalf("nil model=(%v,%v)", e, err)
			}
		})
	}
	t.Run("factory error and defensive partial cleanup", func(t *testing.T) {
		m := &executorTestModel{}
		want := errors.New("load failed")
		if e, err := StartExecutor(context.Background(), valid, func(context.Context) (SharedModel, error) { return m, want }); e != nil || !errors.Is(err, want) {
			t.Fatalf("factory failure=(%v,%v)", e, err)
		}
		assertExecutorModelClosed(t, m)
	})
}

func TestExecutorStartupCancellationWaitsForActualCleanup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := &executorTestModel{}
		loading, closing := m.barrier(), m.barrier()
		m.onModelClose = closing.block
		ctx, cancel := context.WithCancel(context.Background())
		defer func() { cancel(); loading.unblock(); closing.unblock() }()
		result := make(chan executorTestOpenResult, 1)
		go func() {
			e, err := StartExecutor(ctx, executorTestConfig(1), func(context.Context) (SharedModel, error) { loading.block(); return m, nil })
			if e != nil {
				e.Abort(nil)
				_ = e.Wait(context.Background())
			}
			result <- executorTestOpenResult{err: err}
		}()
		<-loading.entered
		cancel()
		synctest.Wait()
		select {
		case <-result:
			t.Fatal("returned while loading")
		default:
		}
		loading.unblock()
		<-closing.entered
		synctest.Wait()
		select {
		case <-result:
			t.Fatal("returned while partial model close blocked")
		default:
		}
		closing.unblock()
		r := <-result
		if !errors.Is(r.err, context.Canceled) {
			t.Fatalf("startup error=%v", r.err)
		}
		assertExecutorModelClosed(t, m)
	})
}

func TestExecutorStartupContextDoesNotOwnReadyModel(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := &executorTestModel{}
		ctx, cancel := context.WithCancel(context.Background())
		e, err := StartExecutor(ctx, executorTestConfig(1), func(context.Context) (SharedModel, error) { return m, nil })
		if err != nil {
			t.Fatal(err)
		}
		defer cleanupExecutorTest(e, m)
		cancel()
		synctest.Wait()
		s, err := e.openSession(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		e.closeSession(s)
		e.StopAccepting()
		if err := e.Wait(context.Background()); err != nil {
			t.Fatal(err)
		}
		assertExecutorModelClosed(t, m)
	})
}

func TestExecutorCapacityHeldUntilCloseReturnsAndOldSlotCannotTouchReplacement(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := &executorTestModel{}
		closing := m.barrier()
		m.onStreamClose = func(id int) {
			if id == 1 {
				closing.block()
			}
		}
		e := startExecutorTest(t, m, 2)
		defer cleanupExecutorTest(e, m)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		a, err := e.openSession(ctx)
		if err != nil {
			t.Fatal(err)
		}
		b, err := e.openSession(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if s, err := e.openSession(context.Background()); s != nil || !errors.Is(err, ErrExecutorCapacity) {
			t.Fatalf("full=(%v,%v)", s, err)
		}
		first, duplicate := asyncExecutorClose(e, a), asyncExecutorClose(e, a)
		<-closing.entered
		synctest.Wait()
		executorTestStillBlocked(t, first)
		executorTestStillBlocked(t, duplicate)
		r := executorTestOpenReturned(t, asyncExecutorOpenAndWait(e, context.Background()))
		if !errors.Is(r.err, ErrExecutorCapacity) || executorTestSlots(e) != 2 {
			t.Fatalf("closing slot released early: %v", r.err)
		}
		closing.unblock()
		<-first
		<-duplicate
		if a.stream != nil || a.ctx != nil || a.stopWatch != nil {
			t.Fatal("retired slot retained resources")
		}
		if err := a.terminalError(); err != nil {
			t.Fatal(err)
		}
		replacement, err := e.openSession(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if a.index != replacement.index || a == replacement {
			t.Fatal("test did not reuse physical slot with new identity")
		}
		cancel()
		e.requestRetire(a, errors.New("late callback"))
		synctest.Wait()
		executorTestStillBlocked(t, replacement.released)
		if a.terminalError() != nil {
			t.Fatal("late cancellation changed frozen successful terminal")
		}
		e.closeSession(b)
		e.closeSession(replacement)
		e.StopAccepting()
		if err := e.Wait(context.Background()); err != nil {
			t.Fatal(err)
		}
		assertExecutorModelClosed(t, m)
	})
}

// 仅在 synctest bubble 内用于让立即拒绝路径运行至稳定点。
func asyncExecutorOpenAndWait(e *Executor, ctx context.Context) <-chan executorTestOpenResult {
	r := asyncExecutorOpen(e, ctx)
	synctest.Wait()
	return r
}

func TestExecutorCancelOpeningRetainsCapacityAndWaitsForLateStreamClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := &executorTestModel{}
		opening, closing := m.barrier(), m.barrier()
		m.onOpen = func(_ context.Context, id int) (Engine, error) {
			if id == 1 {
				opening.block()
			}
			return m.newStream(id), nil
		}
		m.onStreamClose = func(id int) {
			if id == 1 {
				closing.block()
			}
		}
		e := startExecutorTest(t, m, 1)
		defer cleanupExecutorTest(e, m)
		cause := errors.New("client left")
		ctx, cancel := context.WithCancelCause(context.Background())
		defer cancel(nil)
		result := asyncExecutorOpen(e, ctx)
		<-opening.entered
		cancel(cause)
		synctest.Wait()
		select {
		case <-result:
			t.Fatal("canceled Open returned while backend still opening")
		default:
		}
		if r := executorTestOpenReturned(t, asyncExecutorOpenAndWait(e, context.Background())); !errors.Is(r.err, ErrExecutorCapacity) {
			t.Fatalf("opening capacity=%v", r.err)
		}
		opening.unblock()
		<-closing.entered
		synctest.Wait()
		select {
		case <-result:
			t.Fatal("canceled Open returned before late stream cleanup")
		default:
		}
		closing.unblock()
		r := <-result
		if r.slot != nil || !errors.Is(r.err, context.Canceled) || !errors.Is(r.err, cause) {
			t.Fatalf("canceled Open=(%v,%v)", r.slot, r.err)
		}
		select {
		case <-e.Failed():
			t.Fatal("cooperative cancellation poisoned model")
		default:
		}
		s, err := e.openSession(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		e.closeSession(s)
		e.StopAccepting()
		if err := e.Wait(context.Background()); err != nil {
			t.Fatal(err)
		}
		assertExecutorModelClosed(t, m)
	})
}

func TestExecutorQueuedCancellationNeverCreatesStream(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := &executorTestModel{}
		opening := m.barrier()
		m.onOpen = func(_ context.Context, id int) (Engine, error) {
			if id == 1 {
				opening.block()
			}
			return m.newStream(id), nil
		}
		e := startExecutorTest(t, m, 2)
		defer cleanupExecutorTest(e, m)
		first := asyncExecutorOpen(e, context.Background())
		<-opening.entered
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		second := asyncExecutorOpen(e, ctx)
		synctest.Wait()
		if executorTestSlots(e) != 2 {
			t.Fatal("second session not reserved")
		}
		cancel()
		synctest.Wait()
		if m.opens.Load() != 1 {
			t.Fatal("queued canceled session entered backend")
		}
		opening.unblock()
		a := <-first
		b := <-second
		if a.err != nil || b.slot != nil || !errors.Is(b.err, context.Canceled) || m.opens.Load() != 1 {
			t.Fatalf("results=%v/%v opens=%d", a.err, b.err, m.opens.Load())
		}
		e.closeSession(a.slot)
		e.StopAccepting()
		if err := e.Wait(context.Background()); err != nil {
			t.Fatal(err)
		}
		assertExecutorModelClosed(t, m)
	})
}

func TestExecutorWaitTimeoutDoesNotAbortOrPretendModelClosed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := &executorTestModel{}
		closing := m.barrier()
		m.onModelClose = closing.block
		e := startExecutorTest(t, m, 1)
		defer cleanupExecutorTest(e, m)
		if err := e.Wait(nil); err == nil {
			t.Fatal("nil wait context accepted")
		}
		if s, err := e.openSession(nil); s != nil || err == nil {
			t.Fatal("nil session context accepted")
		}
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		if err := e.Wait(ctx); !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
		s, err := e.openSession(context.Background())
		if err != nil {
			t.Fatalf("Wait canceled executor: %v", err)
		}
		e.closeSession(s)
		e.StopAccepting()
		e.StopAccepting()
		<-closing.entered
		waitCtx, stop := context.WithTimeout(context.Background(), time.Second)
		defer stop()
		if err := e.Wait(waitCtx); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatal(err)
		}
		executorTestStillBlocked(t, e.done)
		if _, err := e.openSession(context.Background()); !errors.Is(err, ErrExecutorStopping) {
			t.Fatal(err)
		}
		closing.unblock()
		if err := e.Wait(context.Background()); err != nil {
			t.Fatal(err)
		}
		if err := e.Wait(ctx); err != nil {
			t.Fatalf("done should win over canceled Wait: %v", err)
		}
		assertExecutorModelClosed(t, m)
	})
}

func TestExecutorAbortNonblockingAndFirstCauseFrozen(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := &executorTestModel{}
		closing := m.barrier()
		m.onStreamClose = func(id int) {
			if id == 1 {
				closing.block()
			}
		}
		e := startExecutorTest(t, m, 2)
		defer cleanupExecutorTest(e, m)
		a, err := e.openSession(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		b, err := e.openSession(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		cause := errors.New("shutdown expired")
		e.Abort(cause)
		e.Abort(errors.New("later"))
		<-closing.entered
		select {
		case <-e.Failed():
			t.Fatal("explicit Abort marked model faulty")
		default:
		}
		if _, err := e.openSession(context.Background()); !errors.Is(err, ErrExecutorStopping) || !errors.Is(err, cause) {
			t.Fatal(err)
		}
		executorTestStillBlocked(t, a.released)
		executorTestStillBlocked(t, e.done)
		closing.unblock()
		if err := e.Wait(context.Background()); !errors.Is(err, cause) {
			t.Fatal(err)
		}
		if !errors.Is(a.terminalError(), cause) || !errors.Is(b.terminalError(), cause) {
			t.Fatal("abort cause missing")
		}
		e.Abort(errors.New("after done"))
		if err := e.Wait(context.Background()); !errors.Is(err, cause) {
			t.Fatal(err)
		}
		assertExecutorModelClosed(t, m)
	})
}

func TestExecutorFaultNotificationPrecedesBlockedCleanup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := &executorTestModel{}
		closing := m.barrier()
		backendErr := errors.New("backend state unknown")
		m.onOpen = func(_ context.Context, id int) (Engine, error) {
			s := m.newStream(id)
			if id == 2 {
				return s, backendErr
			}
			return s, nil
		}
		m.onStreamClose = func(id int) {
			if id == 2 {
				closing.block()
			}
		}
		e := startExecutorTest(t, m, 2)
		defer cleanupExecutorTest(e, m)
		first, err := e.openSession(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		second := asyncExecutorOpen(e, context.Background())
		<-closing.entered
		synctest.Wait()
		select {
		case <-e.Failed():
		default:
			t.Fatal("fault notification waited for cleanup")
		}
		executorTestStillBlocked(t, e.done)
		select {
		case <-second:
			t.Fatal("failed Open returned before partial stream cleanup")
		default:
		}
		if _, err := e.openSession(context.Background()); !errors.Is(err, ErrExecutorFault) || !errors.Is(err, backendErr) {
			t.Fatal(err)
		}
		closing.unblock()
		r := <-second
		if r.slot != nil || !errors.Is(r.err, ErrExecutorFault) || !errors.Is(r.err, backendErr) {
			t.Fatal(r.err)
		}
		if err := e.Wait(context.Background()); !errors.Is(err, ErrExecutorFault) || !errors.Is(err, backendErr) {
			t.Fatal(err)
		}
		if !errors.Is(first.terminalError(), ErrExecutorFault) {
			t.Fatal("surviving stream not retired on model fault")
		}
		assertExecutorModelClosed(t, m)
	})
}

func TestExecutorClassifiesOpenFailures(t *testing.T) {
	for _, kind := range []string{"known cancellation", "unrelated error during cancellation", "explicit model fault during cancellation", "typed nil", "nil", "canceled sentinel with live context"} {
		t.Run(kind, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				m := &executorTestModel{}
				opening := m.barrier()
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				backendErr := errors.New("unrelated backend error")
				m.onOpen = func(ctx context.Context, _ int) (Engine, error) {
					opening.block()
					switch kind {
					case "known cancellation":
						return nil, ctx.Err()
					case "unrelated error during cancellation":
						return nil, backendErr
					case "explicit model fault during cancellation":
						return nil, errors.Join(context.Canceled, ErrExecutorFault)
					case "typed nil":
						var s *executorTestStream
						return s, nil
					case "nil":
						return nil, nil
					default:
						return nil, context.Canceled
					}
				}
				e := startExecutorTest(t, m, 1)
				defer cleanupExecutorTest(e, m)
				r := asyncExecutorOpen(e, ctx)
				<-opening.entered
				if strings.Contains(kind, "cancellation") {
					cancel()
				}
				opening.unblock()
				result := <-r
				if result.slot != nil || result.err == nil {
					t.Fatalf("bad result: %+v", result)
				}
				if kind == "known cancellation" {
					if !errors.Is(result.err, context.Canceled) {
						t.Fatal(result.err)
					}
					select {
					case <-e.Failed():
						t.Fatal("cancellation poisoned model")
					default:
					}
					e.StopAccepting()
					if err := e.Wait(context.Background()); err != nil {
						t.Fatal(err)
					}
				} else if err := e.Wait(context.Background()); !errors.Is(err, ErrExecutorFault) {
					t.Fatalf("not a model fault: %v", err)
				}
				assertExecutorModelClosed(t, m)
			})
		})
	}
}

func TestExecutorConcurrentAdmissionsCancelAndStop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := &executorTestModel{}
		e := startExecutorTest(t, m, 4)
		defer cleanupExecutorTest(e, m)
		start := make(chan struct{})
		var wg sync.WaitGroup
		var accepted atomic.Int32
		for i := range 32 {
			wg.Go(func() {
				<-start
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				s, err := e.openSession(ctx)
				if err != nil {
					if !errors.Is(err, ErrExecutorCapacity) && !errors.Is(err, ErrExecutorStopping) {
						t.Errorf("admission: %v", err)
					}
					return
				}
				accepted.Add(1)
				if i%2 == 0 {
					cancel()
				}
				e.closeSession(s)
			})
		}
		close(start)
		wg.Wait()
		e.StopAccepting()
		if err := e.Wait(context.Background()); err != nil {
			t.Fatal(err)
		}
		if accepted.Load() == 0 || m.opens.Load() != accepted.Load() || executorTestSlots(e) != 0 {
			t.Fatalf("accepted=%d opened=%d", accepted.Load(), m.opens.Load())
		}
		assertExecutorModelClosed(t, m)
		m.mu.Lock()
		events := append([]string(nil), m.events...)
		m.mu.Unlock()
		if !reflect.DeepEqual(events[:2], []string{"model-create:enter", "model-create:return"}) {
			t.Fatal(events)
		}
	})
}

func TestExecutorGracefulStopPreservesAlreadyReservedSessions(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := &executorTestModel{}
		opening := m.barrier()
		m.onOpen = func(_ context.Context, id int) (Engine, error) {
			if id == 1 {
				opening.block()
			}
			return m.newStream(id), nil
		}
		e := startExecutorTest(t, m, 2)
		defer cleanupExecutorTest(e, m)
		first := asyncExecutorOpen(e, context.Background())
		<-opening.entered
		second := asyncExecutorOpen(e, context.Background())
		synctest.Wait()
		if executorTestSlots(e) != 2 {
			t.Fatal("second Open did not reserve")
		}
		e.StopAccepting()
		if _, err := e.openSession(context.Background()); !errors.Is(err, ErrExecutorStopping) {
			t.Fatal(err)
		}
		opening.unblock()
		a, b := <-first, <-second
		if a.err != nil || b.err != nil {
			t.Fatalf("reserved sessions canceled: %v / %v", a.err, b.err)
		}
		synctest.Wait()
		executorTestStillBlocked(t, e.done)
		if m.closes.Load() != 0 {
			t.Fatal("graceful stop closed active model")
		}
		e.closeSession(a.slot)
		synctest.Wait()
		executorTestStillBlocked(t, e.done)
		e.closeSession(b.slot)
		if err := e.Wait(context.Background()); err != nil {
			t.Fatal(err)
		}
		assertExecutorModelClosed(t, m)
	})
}

func TestExecutorCancelActiveSessionKeepsOtherSessionAndModelAlive(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := &executorTestModel{}
		e := startExecutorTest(t, m, 2)
		defer cleanupExecutorTest(e, m)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		a, err := e.openSession(ctx)
		if err != nil {
			t.Fatal(err)
		}
		b, err := e.openSession(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		cancel()
		<-a.released
		if !errors.Is(a.terminalError(), context.Canceled) {
			t.Fatal(a.terminalError())
		}
		synctest.Wait()
		executorTestStillBlocked(t, b.released)
		if m.closes.Load() != 0 || executorTestSlots(e) != 1 {
			t.Fatal("one cancellation affected survivor/model")
		}
		if _, err := e.openSession(ctx); !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
		c, err := e.openSession(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		e.closeSession(b)
		e.closeSession(c)
		e.StopAccepting()
		if err := e.Wait(context.Background()); err != nil {
			t.Fatal(err)
		}
		assertExecutorModelClosed(t, m)
	})
}

func TestExecutorAbortAndLaterModelFaultBothRemainObservable(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := &executorTestModel{}
		opening := m.barrier()
		backendErr := errors.New("backend failed during shutdown")
		m.onOpen = func(context.Context, int) (Engine, error) { opening.block(); return nil, backendErr }
		e := startExecutorTest(t, m, 1)
		defer cleanupExecutorTest(e, m)
		result := asyncExecutorOpen(e, context.Background())
		<-opening.entered
		cause := errors.New("shutdown deadline")
		e.Abort(cause)
		opening.unblock()
		r := <-result
		if r.slot != nil || !errors.Is(r.err, cause) {
			t.Fatalf("first cause overwritten: %v", r.err)
		}
		if err := e.Wait(context.Background()); !errors.Is(err, cause) || !errors.Is(err, backendErr) || !errors.Is(err, ErrExecutorFault) {
			t.Fatal(err)
		}
		select {
		case <-e.Failed():
		default:
			t.Fatal("later fault suppressed by Abort")
		}
		assertExecutorModelClosed(t, m)
	})
}

func TestExecutorNilAbortUsesExplicitDefaultCause(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := &executorTestModel{}
		e := startExecutorTest(t, m, 1)
		defer cleanupExecutorTest(e, m)
		e.Abort(nil)
		if err := e.Wait(context.Background()); !errors.Is(err, ErrExecutorAborted) {
			t.Fatal(err)
		}
		select {
		case <-e.Failed():
			t.Fatal("nil Abort reported a model fault")
		default:
		}
		assertExecutorModelClosed(t, m)
	})
}
