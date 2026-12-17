package gateway

import (
	"context"
	"errors"
	"testing"
	"time"
)

// TestResultWriteTimeoutConfig 验证 New 的默认值、自定义值和非法配置。
func TestResultWriteTimeoutConfig(t *testing.T) {
	for _, tc := range []struct {
		name        string
		value, want time.Duration
	}{
		{"default", 0, 2 * time.Second},
		{"custom", 200 * time.Millisecond, 200 * time.Millisecond},
		{"negative", -time.Second, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g, err := New(context.Background(), singleWorkerPool(t, &recordingWorker{}), Config{ResultWriteTimeout: tc.value})
			if tc.value < 0 {
				if err == nil || g != nil || errors.Is(err, ErrResultWriteTimeout) {
					t.Fatalf("invalid config: g=%v err=%v", g, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if g.cfg.ResultWriteTimeout != tc.want {
				t.Fatalf("write timeout=%v want=%v", g.cfg.ResultWriteTimeout, tc.want)
			}
		})
	}
}
