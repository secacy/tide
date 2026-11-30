package gateway

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/secacy/tide-artisan/internal/workerpool"
	"github.com/secacy/tide-artisan/internal/wsclient"
	"github.com/secacy/tide-artisan/internal/wsprotocol"
)

func TestV2ClientClassifiesGatewayFailureWithoutResume(t *testing.T) {
	for _, mode := range []string{"capacity", "budget", "mismatch"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
			defer cancel()
			a, b := &failureNetworkBackend{}, &failureNetworkBackend{corrupt: mode == "mismatch"}
			entries := []workerpool.WorkerCapacity{failureNetworkWorker(t, "A", a)}
			if mode != "capacity" {
				entries = append(entries, failureNetworkWorker(t, "B", b))
			}
			pool, err := workerpool.NewFailoverPool(entries)
			if err != nil {
				t.Fatal(err)
			}
			fc := FailoverConfig{Profile: "test", SegmentBytes: 16, MaxAudioBytes: 128, MigrationTimeout: 150 * time.Millisecond}
			if mode == "budget" {
				fc.MaxReplayBytes = 16
			}
			g, err := NewWithFailover(ctx, pool, Config{V2: &V2Config{}}, fc)
			if err != nil {
				t.Fatal(err)
			}
			server := httptest.NewServer(http.HandlerFunc(g.ServeV2HTTP))
			defer server.Close()
			gate := make(chan struct{})
			var once sync.Once
			updates := 0
			client, err := wsclient.NewV2(wsclient.V2Config{URL: "ws" + strings.TrimPrefix(server.URL, "http"), ChunkBytes: 2, Resume: &wsclient.V2ResumeConfig{}, OnResult: func(context.Context, wsprotocol.SequencedResultMessage, time.Time) error {
				updates++
				once.Do(func() {
					if mode != "budget" {
						a.failNext.Store(true)
					}
					close(gate)
				})
				return nil
			}})
			if err != nil {
				t.Fatal(err)
			}
			pr, pw := io.Pipe()
			defer pw.Close()
			sourceDone := make(chan struct{})
			go func() {
				defer close(sourceDone)
				defer pw.Close()
				if _, err := pw.Write(make([]byte, 2)); err != nil {
					return
				}
				select {
				case <-gate:
				case <-ctx.Done():
					return
				}
				size := 2
				if mode == "budget" {
					size = 16
				}
				_, _ = pw.Write(make([]byte, size))
			}()
			result, err := client.Run(ctx, pr)
			var failure *wsclient.V2SessionError
			want := map[string]wsprotocol.V2FailureCode{"capacity": wsprotocol.V2FailureMigrationExpired, "budget": wsprotocol.V2FailureReplayBudget, "mismatch": wsprotocol.V2FailureReplayMismatch}[mode]
			if !errors.As(err, &failure) || failure.Code != want || result.Completed || result.ResumeAttempts != 0 || updates < 1 || (mode != "budget" && updates != 1) {
				t.Fatalf("result=%+v error=%v updates=%d", result, err, updates)
			}
			select {
			case <-sourceDone:
			case <-ctx.Done():
				t.Fatal("source not joined")
			}
			failureWait(t, ctx, func() bool {
				return g.Snapshot().ActiveSessions == 0 && g.FailoverSnapshot().ReplayBytes == 0 && a.active.Load() == 0 && b.active.Load() == 0
			})
		})
	}
}
