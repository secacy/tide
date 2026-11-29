package gateway

import (
	"context"
	"encoding/binary"
	"encoding/json"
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

// End is committed while replacement Ready is blocked, then the client changes
// generation. Neither path may erase End or extend the original tail budget.
func TestFailoverEndSurvivesResumeWhileReplacementReadyIsBlocked(t *testing.T) {
	for _, expire := range []bool{false, true} {
		t.Run(fmt.Sprint("expire=", expire), func(t *testing.T) {
			a, b := &memoryReplayServer{}, &memoryReplayServer{}
			gate := make(chan struct{})
			b.startGate = gate
			pool, _ := workerpool.NewFailoverPool([]workerpool.WorkerCapacity{{Worker: workerpool.Worker{ID: "A", Client: a}, Limit: 1}, {Worker: workerpool.Worker{ID: "B", Client: b}, Limit: 1}})
			ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
			defer cancel()
			g, err := NewWithFailover(ctx, pool, Config{MaxSessions: 1, V2: &V2Config{ResumeWindow: 5 * time.Second}, TailTimeout: time.Second, WorkerSendTimeout: 5 * time.Second}, FailoverConfig{Profile: "test", SegmentBytes: 16, MaxAudioBytes: 128, ReadyTimeout: 3 * time.Second, FenceInterval: 5 * time.Millisecond, FenceTimeout: 3 * time.Second})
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
			v2WriteJSON(t, ctx, conn, map[string]string{"type": "end", "finalOffset": "4"})
			// Wait for the actual End acknowledgement, never infer acceptance from Write.
			for {
				var raw json.RawMessage
				v2ReadJSON(t, ctx, conn, &raw)
				var ack wsprotocol.AudioAckMessage
				_ = json.Unmarshal(raw, &ack)
				if ack.Type == wsprotocol.MessageTypeAudioAck && ack.InputEnded && ack.NextOffset == 4 {
					break
				}
			}
			conn.CloseNow()
			waitInstanceDetached(t, &v2EntryFixture{g: g, ctx: ctx}, first)
			next, _, err := websocket.Dial(ctx, url, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer next.CloseNow()
			v2WriteJSON(t, ctx, next, map[string]string{"type": "resume", "version": "v2", "sessionId": first.SessionID, "resumeToken": first.ResumeToken, "appliedSeq": "1"})
			var ready wsprotocol.ReadyMessage
			v2ReadJSON(t, ctx, next, &ready)
			if ready.SessionID != first.SessionID || ready.Generation != 2 || !ready.InputEnded || ready.NextOffset != 4 {
				t.Fatal("End or identity changed", ready)
			}
			if expire {
				for {
					_, data, e := next.Read(ctx)
					if e != nil {
						break
					}
					var tag struct{ Type string }
					_ = json.Unmarshal(data, &tag)
					if tag.Type == "completed" {
						t.Fatal("blocked Ready must not complete")
					}
				}
			} else {
				close(gate)
				want := uint64(2)
				finals := 0
				for {
					var raw json.RawMessage
					v2ReadJSON(t, ctx, next, &raw)
					var tag struct{ Type string }
					_ = json.Unmarshal(raw, &tag)
					switch tag.Type {
					case "audio_ack":
						continue
					case "result":
						var r wsprotocol.SequencedResultMessage
						_ = json.Unmarshal(raw, &r)
						if r.Seq != want {
							t.Fatal("seq gap/repeat", r)
						}
						want++
						if r.IsFinal {
							finals++
						}
						v2WriteJSON(t, ctx, next, map[string]string{"type": "result_ack", "seq": fmt.Sprint(r.Seq)})
					case "completed":
						if want != 5 || finals != 1 {
							t.Fatal("lost tail", want, finals)
						}
						v2WriteJSON(t, ctx, next, map[string]string{"type": "completed_ack", "finalOffset": "4", "lastSeq": "4"})
						goto complete
					default:
						t.Fatal(string(raw))
					}
				}
			}
		complete:
			for g.Snapshot().ActiveSessions != 0 {
				select {
				case <-ctx.Done():
					t.Fatal("cleanup deadline", ctx.Err())
				case <-time.After(time.Millisecond):
				}
			}
			snap := g.FailoverSnapshot()
			if snap.ReplayBytes != 0 || snap.ActiveMigrations != 0 || snap.Attempts != 1 || a.opens.Load() != 1 || b.opens.Load() != 1 {
				t.Fatal("attempt/cleanup changed", snap)
			}
		})
	}
}
