package gateway

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/secacy/tide-artisan/internal/workerpool"
	"github.com/secacy/tide-artisan/internal/wsprotocol"
)

// These cases change generation while a replacement is blocked. Durations are
// test deadlines, not restoration performance; every wait observes an actual event.
func TestFailoverNewGenerationLifecycleDuringMigration(t *testing.T) {
	for _, mode := range []string{"end", "cancel", "resume_expiry", "migration_expiry", "tail_expiry"} {
		t.Run(mode, func(t *testing.T) {
			a, b := &memoryReplayServer{}, &memoryReplayServer{}
			gate := make(chan struct{})
			b.startGate = gate
			pool, _ := workerpool.NewFailoverPool([]workerpool.WorkerCapacity{{Worker: workerpool.Worker{ID: "A", Client: a}, Limit: 1}, {Worker: workerpool.Worker{ID: "B", Client: b}, Limit: 1}})
			ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
			defer cancel()
			resume, tail, migration := 2*time.Second, 2*time.Second, 3*time.Second
			switch mode {
			case "resume_expiry":
				resume = 200 * time.Millisecond
			case "migration_expiry":
				migration = 200 * time.Millisecond
			case "tail_expiry":
				tail = 200 * time.Millisecond
			}
			g, err := NewWithFailover(ctx, pool, Config{MaxSessions: 1, V2: &V2Config{ResumeWindow: resume}, TailTimeout: tail, WorkerSendTimeout: 5 * time.Second}, FailoverConfig{Profile: "test", SegmentBytes: 16, MaxAudioBytes: 128, ReadyTimeout: 4 * time.Second, FenceInterval: 5 * time.Millisecond, FenceTimeout: 4 * time.Second, MigrationTimeout: migration})
			if err != nil {
				t.Fatal(err)
			}
			server := httptest.NewServer(http.HandlerFunc(g.ServeV2HTTP))
			defer server.Close()
			url := "ws" + strings.TrimPrefix(server.URL, "http")
			conn, _, err := websocket.Dial(ctx, url, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer conn.CloseNow()
			v2WriteJSON(t, ctx, conn, map[string]string{"type": "start", "version": "v2"})
			var first wsprotocol.ReadyMessage
			v2ReadJSON(t, ctx, conn, &first)
			send := func(offset uint64) {
				data := make([]byte, 10)
				binary.BigEndian.PutUint64(data, offset)
				if err := conn.Write(ctx, websocket.MessageBinary, data); err != nil {
					t.Fatal(err)
				}
			}
			send(0)
			v2ReadResult(t, ctx, conn, 1, "2")
			v2WriteJSON(t, ctx, conn, map[string]string{"type": "result_ack", "seq": "1"})
			a.failNext.Store(true)
			send(2)
			for b.opens.Load() != 1 {
				select {
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				case <-time.After(time.Millisecond):
				}
			}
			conn.CloseNow()
			waitInstanceDetached(t, &v2EntryFixture{g: g, ctx: ctx}, first)
			if mode == "resume_expiry" {
				expiryCtx, stopExpiry := context.WithTimeout(ctx, time.Second)
				defer stopExpiry()
				for g.Snapshot().ActiveSessions != 0 {
					select {
					case <-expiryCtx.Done():
						t.Fatal("resume expiry did not precede migration/Ready deadline", expiryCtx.Err())
					case <-time.After(time.Millisecond):
					}
				}
			}
			next, _, err := websocket.Dial(ctx, url, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer next.CloseNow()
			v2WriteJSON(t, ctx, next, map[string]string{"type": "resume", "version": "v2", "sessionId": first.SessionID, "resumeToken": first.ResumeToken, "appliedSeq": "1"})
			if mode != "resume_expiry" {
				var ready wsprotocol.ReadyMessage
				v2ReadJSON(t, ctx, next, &ready)
				if ready.SessionID != first.SessionID || ready.Generation != 2 || ready.NextOffset != 4 {
					t.Fatal(ready)
				}
			}
			if mode != "resume_expiry" {
				s, ok := g.registry.lookup(first.SessionID)
				if !ok {
					t.Fatal("session lost")
				}
				if err := s.requestCancel(ctx, first.Generation); !errors.Is(err, errSessionGenerationMismatch) {
					t.Fatal("old generation modified recovered session", err)
				}
			}
			if mode == "cancel" {
				v2WriteJSON(t, ctx, next, map[string]string{"type": "cancel"})
			}
			if mode == "end" || mode == "tail_expiry" {
				v2WriteJSON(t, ctx, next, map[string]string{"type": "end", "finalOffset": "4"})
			}
			if mode == "end" {
				// Prove End was accepted while Ready is still blocked, not just written.
				for {
					var raw json.RawMessage
					v2ReadJSON(t, ctx, next, &raw)
					var ack wsprotocol.AudioAckMessage
					_ = json.Unmarshal(raw, &ack)
					if ack.Type == wsprotocol.MessageTypeAudioAck && ack.InputEnded && ack.NextOffset == 4 {
						break
					}
				}
				close(gate)
			}
			readCtx := ctx
			if strings.HasSuffix(mode, "expiry") {
				var stop context.CancelFunc
				readCtx, stop = context.WithTimeout(ctx, time.Second)
				defer stop()
			}
			want := uint64(2)
			finals := 0
			cancelled := false
			completed := false
			for {
				_, data, e := next.Read(readCtx)
				if e != nil {
					break
				}
				var tag struct {
					Type string `json:"type"`
				}
				_ = json.Unmarshal(data, &tag)
				if tag.Type == "ready" {
					t.Fatal("expired session resurrected")
				}
				if tag.Type == "cancelled" {
					cancelled = true
					break
				}
				if tag.Type == "result" {
					if mode != "end" {
						t.Fatal("blocked replacement produced result")
					}
					var r wsprotocol.SequencedResultMessage
					_ = json.Unmarshal(data, &r)
					if r.Seq != want {
						t.Fatal("sequence gap", r)
					}
					want++
					if r.IsFinal {
						finals++
					}
					v2WriteJSON(t, ctx, next, map[string]string{"type": "result_ack", "seq": fmt.Sprint(r.Seq)})
				}
				if tag.Type == "completed" {
					if mode != "end" {
						t.Fatal("blocked migration completed")
					}
					completed = true
					v2WriteJSON(t, ctx, next, map[string]string{"type": "completed_ack", "finalOffset": "4", "lastSeq": "4"})
					break
				}
			}
			if readCtx.Err() != nil {
				t.Fatal("configured deadline did not terminate before observation bound", readCtx.Err())
			}
			if mode == "end" && (!completed || want != 5 || finals != 1) {
				t.Fatal(completed, want, finals)
			}
			if mode == "cancel" && !cancelled {
				t.Fatal("missing cancel acknowledgement")
			}
			for g.Snapshot().ActiveSessions != 0 {
				select {
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				case <-time.After(time.Millisecond):
				}
			}
			// Gauges alone do not prove capacity was returned; acquire the surviving slot.
			for {
				lease, err := pool.TryAcquire()
				if err == nil {
					if lease.Worker().ID != "B" {
						t.Fatal("failed source re-entered pool")
					}
					lease.Release()
					break
				}
				select {
				case <-ctx.Done():
					t.Fatal("surviving lease not reusable", ctx.Err())
				case <-time.After(time.Millisecond):
				}
			}
			snap := g.FailoverSnapshot()
			if snap.Attempts != 1 || snap.ReplayBytes != 0 || snap.ActiveMigrations != 0 || a.opens.Load() != 1 || b.opens.Load() != 1 {
				t.Fatal(snap)
			}
		})
	}
}
