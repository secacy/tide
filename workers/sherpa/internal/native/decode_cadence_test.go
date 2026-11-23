package native

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/secacy/tide-artisan/internal/streamtrace"
)

// cadenceCall is a bounded snapshot of a synchronous native observation.
// Prefix counts submitted raw PCM bytes, never processed/audio-text alignment.
type cadenceCall struct {
	Kind    string `json:"kind"`
	Phase   string `json:"phase"`
	Prefix  uint64 `json:"prefix"`
	StartNS int64  `json:"start_ns"`
	EndNS   int64  `json:"end_ns"`
	Ready   bool   `json:"ready"`
	Text    string `json:"text,omitempty"`
}

type cadenceInput struct {
	Offset    int   `json:"offset"`
	StartNS   int64 `json:"start_ns"`
	PlannedNS int64 `json:"planned_ns"`
}

// cadenceCase is exclusively owned by the calling goroutine. Trace callbacks
// are synchronous; no network or other task shares this observer.
type cadenceCase struct {
	Mode        string         `json:"mode"`
	Calls       []cadenceCall  `json:"calls"`
	Inputs      []cadenceInput `json:"inputs"`
	Overflow    bool           `json:"overflow"`
	Closed      bool           `json:"closed"`
	DurationNS  int64          `json:"duration_ns"`
	CPUUserUS   int64          `json:"cpu_user_us"`
	CPUSystemUS int64          `json:"cpu_system_us"`
	MaxLagNS    int64          `json:"max_lag_ns"`
	Failure     string         `json:"failure,omitempty"`
	start       time.Time
	phase       string
}

func (c *cadenceCase) observe(e streamtrace.Event) {
	if len(c.Calls) == 8192 {
		c.Overflow = true
		return
	}
	prefix := e.Offset
	if e.Kind == "native.accept" {
		prefix += uint64(e.Bytes)
	}
	c.Calls = append(c.Calls, cadenceCall{Kind: e.Kind, Phase: c.phase, Prefix: prefix, StartNS: e.StartedAt.Sub(c.start).Nanoseconds(), EndNS: e.At.Sub(c.start).Nanoseconds(), Ready: e.Ready, Text: e.Text})
}

func cadenceCPU() (syscall.Rusage, error) {
	var r syscall.Rusage
	err := syscall.Getrusage(syscall.RUSAGE_SELF, &r)
	return r, err
}

func cadenceMicros(t syscall.Timeval) int64 { return t.Sec*1000000 + int64(t.Usec) }

func cadenceWait(ctx context.Context, at time.Time) error {
	if wait := time.Until(at); wait > 0 {
		timer := time.NewTimer(wait)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
		}
	}
	return ctx.Err()
}

// runCadenceCase uses the existing resident/stream lifecycle and native hooks.
// Its only experimental variables are native thread configuration and pacing.
func runCadenceCase(ctx context.Context, model *ResidentModel, samples []float32, mode string) (result *cadenceCase, runErr error) {
	result = &cadenceCase{Mode: mode, phase: "audio"}
	if err := cadenceWait(ctx, time.Now().Add(500*time.Millisecond)); err != nil {
		return result, err
	}
	streamCtx := streamtrace.WithObserver(ctx, result.observe)
	stream, err := model.OpenStream(streamCtx)
	if err != nil {
		return result, err
	}
	defer func() {
		stream.Close()
		result.Closed = true
		if runErr != nil {
			result.Failure = runErr.Error()
		}
	}()
	before, err := cadenceCPU()
	if err != nil {
		return result, err
	}
	result.start = time.Now()
	drain := func() error {
		for count := 0; count < 1000; count++ {
			ready, err := stream.Ready()
			if err != nil {
				return err
			}
			if !ready {
				return nil
			}
			if err := stream.Decode(); err != nil {
				return err
			}
			if _, err := stream.Result(); err != nil {
				return err
			}
		}
		return errors.New("decode safety budget exhausted")
	}
	for pos := 0; pos < len(samples); pos += 1600 {
		planned := result.start.Add(time.Duration(pos) * time.Second / 16000)
		if mode == "realtime" {
			if err := cadenceWait(ctx, planned); err != nil {
				return result, err
			}
		}
		at := time.Now()
		result.Inputs = append(result.Inputs, cadenceInput{Offset: pos * 2, StartNS: at.Sub(result.start).Nanoseconds(), PlannedNS: planned.Sub(result.start).Nanoseconds()})
		if mode == "realtime" {
			result.MaxLagNS = max(result.MaxLagNS, at.Sub(planned).Nanoseconds())
		}
		if err := stream.Accept(samples[pos:min(pos+1600, len(samples))]); err != nil {
			return result, err
		}
		if err := drain(); err != nil {
			return result, err
		}
	}
	if mode == "realtime" {
		if err := cadenceWait(ctx, result.start.Add(20*time.Second)); err != nil {
			return result, err
		}
	}
	result.phase = "tail"
	if err := stream.Finish(); err != nil {
		return result, err
	}
	if err := drain(); err != nil {
		return result, err
	}
	if _, err := stream.Result(); err != nil {
		return result, err
	}
	result.DurationNS = time.Since(result.start).Nanoseconds()
	after, err := cadenceCPU()
	if err != nil {
		return result, err
	}
	result.CPUUserUS = cadenceMicros(after.Utime) - cadenceMicros(before.Utime)
	result.CPUSystemUS = cadenceMicros(after.Stime) - cadenceMicros(before.Stime)
	return result, nil
}

// TestRealDecodeCadence is skipped unless invoked by the explicit experiment
// runner. The output is written once even when a case fails.
func TestRealDecodeCadence(t *testing.T) {
	out := os.Getenv("TIDE_DECODE_CADENCE_OUTPUT")
	if out == "" {
		t.Skip("explicit decode cadence diagnostic")
	}
	threads, err := strconv.Atoi(os.Getenv("TIDE_DECODE_CADENCE_THREADS"))
	if err != nil || (threads != 1 && threads != 2) {
		t.Fatal("threads must be 1 or 2")
	}
	order := strings.Split(os.Getenv("TIDE_DECODE_CADENCE_ORDER"), ",")
	if len(order) != 2 || !((order[0] == "fast" && order[1] == "realtime") || (order[0] == "realtime" && order[1] == "fast")) {
		t.Fatal("invalid case order")
	}
	pcm, err := os.ReadFile(os.Getenv("TIDE_DECODE_CADENCE_PCM"))
	if err != nil || len(pcm) != 640000 {
		t.Fatal("expected fixed 20-second input", err)
	}
	sum := sha256.Sum256(pcm)
	if hex.EncodeToString(sum[:]) != "f51ebd66caf66c5b51d58386ab9611e9653d6b9f34b0c41c810265a150e045d9" {
		t.Fatal("unexpected PCM hash")
	}
	samples := make([]float32, len(pcm)/2)
	for i := range samples {
		samples[i] = float32(int16(binary.LittleEndian.Uint16(pcm[2*i:]))) / 32768
	}
	output := struct {
		Schema      string         `json:"schema"`
		Threads     int            `json:"threads"`
		Order       []string       `json:"order"`
		Cases       []*cadenceCase `json:"cases"`
		ModelClosed bool           `json:"model_closed"`
		Failure     string         `json:"failure,omitempty"`
	}{Schema: "tide.decode-cadence.v1", Threads: threads, Order: order}
	ctx, cancel := context.WithTimeout(context.Background(), 70*time.Second)
	defer cancel()
	model, runErr := NewResidentModel(ctx, Config{ModelDir: os.Getenv("TIDE_SHERPA_MODEL_DIR"), Threads: threads})
	if runErr == nil {
		for _, mode := range append([]string{"warmup"}, order...) {
			effective := mode
			if mode == "warmup" {
				effective = "fast"
			}
			c, err := runCadenceCase(ctx, model, samples, effective)
			c.Mode = mode
			output.Cases = append(output.Cases, c)
			t.Logf("%s threads=%d duration=%s calls=%d", mode, threads, time.Duration(c.DurationNS), len(c.Calls))
			if err != nil {
				runErr = err
				break
			}
		}
		closeErr := model.Close()
		output.ModelClosed = closeErr == nil
		runErr = errors.Join(runErr, closeErr)
	}
	if runErr != nil {
		output.Failure = runErr.Error()
	}
	data, err := json.MarshalIndent(output, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(out, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		t.Fatal(err)
	}
	_, writeErr := f.Write(append(data, '\n'))
	if err := errors.Join(writeErr, f.Close(), runErr); err != nil {
		t.Fatal(fmt.Errorf("cadence diagnostic: %w", err))
	}
}
