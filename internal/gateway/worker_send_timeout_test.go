package gateway

import (
	"context"
	"errors"
	"testing"
	"time"
)

// TestWorkerSendTimeoutConfig 验证默认、自定义及非法配置的语义。
func TestWorkerSendTimeoutConfig(t *testing.T) {
	for _, tc := range []struct {
		name        string
		value, want time.Duration
		invalid     bool
	}{
		{"default", 0, 2 * time.Second, false},
		{"custom", 75 * time.Millisecond, 75 * time.Millisecond, false},
		{"negative", -time.Second, 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g, err := New(context.Background(), singleWorkerPool(t, &recordingWorker{}), Config{WorkerSendTimeout: tc.value})
			if tc.invalid {
				if err == nil || errors.Is(err, ErrWorkerSendTimeout) {
					t.Fatalf("expected configuration error, got %v", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if g.cfg.WorkerSendTimeout != tc.want {
				t.Fatalf("timeout=%v want %v", g.cfg.WorkerSendTimeout, tc.want)
			}
		})
	}
}
