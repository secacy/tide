package realasr

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"testing/synctest"
	"time"
)

func TestSlowInjectorConfigAndHTTP(t *testing.T) {
	inj := NewSlowInjector()
	if got := inj.DelayFor(20 * time.Millisecond); got != 0 {
		t.Fatalf("disabled injector returned %v", got)
	}
	if err := inj.Set(SlowInjectionConfig{Enabled: true, Multiplier: 0.5}); err == nil {
		t.Fatal("expected error for multiplier < 1")
	}
	if err := inj.Set(SlowInjectionConfig{Enabled: true, ExtraDelayMs: -1}); err == nil {
		t.Fatal("expected error for negative extra_delay_ms")
	}

	srv := httptest.NewServer(inj.Handler())
	defer srv.Close()

	body := bytes.NewBufferString(`{"enabled":true,"multiplier":3.0,"extra_delay_ms":25}`)
	resp, err := http.Post(srv.URL+"/debug/slow", "application/json", body)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("POST status = %d", resp.StatusCode)
	}
	// 3x of 20ms = +40ms, plus 25ms = 65ms.
	if got := inj.DelayFor(20 * time.Millisecond); got != 65*time.Millisecond {
		t.Fatalf("DelayFor(20ms) = %v, want 65ms", got)
	}

	getResp, err := http.Get(srv.URL + "/debug/slow")
	if err != nil {
		t.Fatal(err)
	}
	defer getResp.Body.Close()
	var status struct {
		Enabled       bool    `json:"enabled"`
		Multiplier    float64 `json:"multiplier"`
		ExtraDelayMs  float64 `json:"extra_delay_ms"`
		InjectedCount uint64  `json:"injected_count"`
	}
	if err := json.NewDecoder(getResp.Body).Decode(&status); err != nil {
		t.Fatal(err)
	}
	if !status.Enabled || status.Multiplier != 3.0 || status.ExtraDelayMs != 25 {
		t.Fatalf("unexpected GET status: %+v", status)
	}
}

func TestExecutorSlowInjectionCountsExecAndQueuesPeers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		inj := NewSlowInjector()
		if err := inj.Set(SlowInjectionConfig{Enabled: true, Multiplier: 3.0, ExtraDelayMs: 50}); err != nil {
			t.Fatal(err)
		}
		var obs []ExecutorObservation
		cfg := executorTestConfig(2)
		cfg.SlowInjector = inj
		cfg.Observe = func(o ExecutorObservation) { obs = append(obs, o) }

		e, _ := newCommandExecutor(t, cfg, func(s *commandTestStream) {
			s.onDecode = func() error {
				time.Sleep(20 * time.Millisecond)
				return nil
			}
		})
		a := openCommandEngine(t, e, context.Background())
		b := openCommandEngine(t, e, context.Background())
		defer a.Close()
		defer b.Close()

		if err := a.Accept([]float32{1}); err != nil {
			t.Fatal(err)
		}
		commandReady(t, a)
		obs = nil

		// Start slow Decode on stream a (20ms native + 40ms multiplier + 50ms fixed = 110ms)
		// and concurrently issue a Fence on stream b to verify real queueing behind owner.
		decodeDone := asyncCommand(a.Decode)
		time.Sleep(5 * time.Millisecond)
		fenceDone := asyncCommand(b.Fence)
		requireCommand(t, decodeDone, nil)
		requireCommand(t, fenceDone, nil)

		if inj.InjectedCount() != 1 {
			t.Fatalf("injectedCount = %d, want 1", inj.InjectedCount())
		}
		var sawDecode, sawFence bool
		for _, o := range obs {
			switch o.Kind {
			case string(executorDecode):
				sawDecode = true
				execDur := o.FinishedAt.Sub(o.StartedAt)
				if execDur != 110*time.Millisecond {
					t.Fatalf("decode execDur = %v, want 110ms", execDur)
				}
			case string(executorFence):
				sawFence = true
				queueWait := o.StartedAt.Sub(o.EnqueuedAt)
				if queueWait != 105*time.Millisecond {
					t.Fatalf("fence queueWait = %v, want 105ms", queueWait)
				}
			}
		}
		if !sawDecode || !sawFence {
			t.Fatalf("missing observations: decode=%v fence=%v", sawDecode, sawFence)
		}
	})
}

func TestExecutorSlowInjectionWakesOnCancel(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		inj := NewSlowInjector()
		if err := inj.Set(SlowInjectionConfig{Enabled: true, ExtraDelayMs: 5000}); err != nil {
			t.Fatal(err)
		}
		cfg := executorTestConfig(1)
		cfg.SlowInjector = inj
		e, _ := newCommandExecutor(t, cfg, nil)

		ctx, cancel := context.WithCancel(context.Background())
		a := openCommandEngine(t, e, ctx)
		defer a.Close()

		if err := a.Accept([]float32{1}); err != nil {
			t.Fatal(err)
		}
		commandReady(t, a)

		start := time.Now()
		done := asyncCommand(a.Decode)
		time.Sleep(10 * time.Millisecond)
		cancel()
		requireCommand(t, done, context.Canceled)
		if elapsed := time.Since(start); elapsed >= time.Second {
			t.Fatalf("cancel blocked for %v during slow injection", elapsed)
		}
	})
}
