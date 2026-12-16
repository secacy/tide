package gateway

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/secacy/tide-artisan/internal/realasr"
	"github.com/secacy/tide-artisan/internal/workerpool"
	"github.com/secacy/tide-artisan/internal/wsprotocol"
	asrv1 "github.com/secacy/tide-artisan/proto/tide/asr/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// failureNetworkBackend wraps the actual Go Worker, injecting faults only at
// its TCP stream boundary. No test reads mutable actor/session state directly.
type failureNetworkBackend struct {
	asrv1.UnimplementedASRServiceServer
	worker        *realasr.Worker
	longSegment   bool
	failNext      atomic.Bool
	calls, active atomic.Int32
	corrupt       bool          // 注入结构违规（跳过 revision），用于验证 replay_mismatch 分类。
	altText       bool          // 改写响应文本，用于验证非确定性重放可正常恢复。
	replayGate    chan struct{} // Optional barrier at the second replayed audio frame.
	replayReached chan struct{}
}
type failureNetworkStream struct {
	asrv1.ASRService_StreamingRecognizeServer
	owner *failureNetworkBackend
	audio int
}

func (s *failureNetworkStream) Recv() (*asrv1.StreamingRecognizeRequest, error) {
	r, e := s.ASRService_StreamingRecognizeServer.Recv()
	if e != nil || len(r.GetData()) == 0 {
		return r, e
	}
	s.audio++
	if s.owner.failNext.Swap(false) {
		return nil, status.Error(codes.Unavailable, "injected source failure")
	}
	if s.owner.replayGate != nil && s.audio == 2 {
		close(s.owner.replayReached)
		select {
		case <-s.owner.replayGate:
		case <-s.Context().Done():
			return nil, s.Context().Err()
		}
		return nil, status.Error(codes.Unavailable, "target failed during replay")
	}
	return r, nil
}
func (s *failureNetworkStream) Send(r *asrv1.StreamingRecognizeResponse) error {
	if (s.owner.corrupt || s.owner.altText) && r.Revision > 0 {
		r = proto.Clone(r).(*asrv1.StreamingRecognizeResponse)
		if s.owner.corrupt {
			r.Revision++
		}
		if s.owner.altText {
			r.Text = "alt:" + r.Text
		}
	}
	return s.ASRService_StreamingRecognizeServer.Send(r)
}
func (s *failureNetworkBackend) StreamingRecognize(stream asrv1.ASRService_StreamingRecognizeServer) error {
	s.calls.Add(1)
	s.active.Add(1)
	defer s.active.Add(-1)
	return s.worker.StreamingRecognize(&failureNetworkStream{ASRService_StreamingRecognizeServer: stream, owner: s})
}
func failureNetworkWorker(t *testing.T, id string, b *failureNetworkBackend) workerpool.WorkerCapacity {
	t.Helper()
	var err error
	segment, maximum := 16, 128
	if b.longSegment {
		segment, maximum = 32000, 64000
	}
	b.worker, err = realasr.NewSegmented(realasr.Config{ReplayProfile: "test", MaxAudioBytes: maximum, MaxSessions: 1}, segment, func(context.Context) (realasr.SegmentedEngine, error) { return &networkReplayEngine{}, nil })
	if err != nil {
		t.Fatal(err)
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	asrv1.RegisterASRServiceServer(server, b)
	done := make(chan struct{})
	go func() { defer close(done); _ = server.Serve(l) }()
	t.Cleanup(func() { server.Stop(); <-done })
	c, err := grpc.NewClient("passthrough:///"+l.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return workerpool.WorkerCapacity{Worker: workerpool.Worker{ID: id, Client: asrv1.NewASRServiceClient(c)}, Limit: 1}
}
func failureWait(t *testing.T, ctx context.Context, condition func() bool) {
	t.Helper()
	for !condition() {
		select {
		case <-ctx.Done():
			t.Fatal("condition deadline", ctx.Err())
		case <-time.After(time.Millisecond):
		}
	}
}
func failureAudio(t *testing.T, ctx context.Context, c *websocket.Conn, offset uint64, size int) {
	t.Helper()
	p := make([]byte, 8+size)
	binary.BigEndian.PutUint64(p, offset)
	if err := c.Write(ctx, websocket.MessageBinary, p); err != nil {
		t.Fatal(err)
	}
}
func failureFinish(t *testing.T, ctx context.Context, c *websocket.Conn) {
	failureFinishAt(t, ctx, c, 4, 3, "2!")
}
func failureFinishAt(t *testing.T, ctx context.Context, c *websocket.Conn, end, seq uint64, text string) {
	t.Helper()
	v2WriteJSON(t, ctx, c, map[string]string{"type": "end", "finalOffset": fmt.Sprint(end)})
	v2ReadResult(t, ctx, c, seq, text)
	v2ReadResult(t, ctx, c, seq+1, text)
	for {
		var raw json.RawMessage
		v2ReadJSON(t, ctx, c, &raw)
		var m struct {
			Type string `json:"type"`
		}
		if err := json.Unmarshal(raw, &m); err != nil {
			t.Fatal(err)
		}
		if m.Type == "audio_ack" {
			continue
		}
		if m.Type != "completed" {
			t.Fatalf("unexpected completion frame: %s", raw)
		}
		break
	}
	v2WriteJSON(t, ctx, c, map[string]string{"type": "completed_ack", "finalOffset": fmt.Sprint(end), "lastSeq": fmt.Sprint(seq + 1)})
}

// These are deterministic correctness checks, not real-model capacity or MTTR
// measurements. The no-capacity case fills 2/2 slots; it does not claim 12/12.
func TestFailoverFailurePathsOverWebSocketTCP(t *testing.T) {
	for _, mode := range []string{"no_capacity_deadline", "replay_target_failure", "replay_budget", "revision_mismatch"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
			defer cancel()
			a, h, b, c := &failureNetworkBackend{}, &failureNetworkBackend{}, &failureNetworkBackend{}, &failureNetworkBackend{}
			backends := []*failureNetworkBackend{a, h, b, c}
			if mode == "no_capacity_deadline" {
				backends = backends[:2]
			}
			if mode == "revision_mismatch" {
				b.corrupt = true
			}
			if mode == "replay_target_failure" {
				b.replayGate = make(chan struct{})
				b.replayReached = make(chan struct{})
			}
			if mode == "replay_target_failure" {
				for _, backend := range backends {
					backend.longSegment = true
				}
			}
			var entries []workerpool.WorkerCapacity
			for i, backend := range backends {
				entries = append(entries, failureNetworkWorker(t, fmt.Sprint(i), backend))
			}
			pool, err := workerpool.NewFailoverPool(entries)
			if err != nil {
				t.Fatal(err)
			}
			migration := 3 * time.Second
			if mode == "no_capacity_deadline" {
				migration = 150 * time.Millisecond
			}
			fc := FailoverConfig{Profile: "test", SegmentBytes: 16, MaxAudioBytes: 128, MigrationTimeout: migration, FenceInterval: time.Second, FenceTimeout: 2 * time.Second}
			if mode == "replay_target_failure" {
				fc.SegmentBytes = 32000
				fc.MaxAudioBytes = 64000
			}
			if mode == "replay_budget" {
				fc.MaxReplayBytes = 16
			}
			g, err := NewWithFailover(ctx, pool, Config{MaxSessions: 2, V2: &V2Config{}, TailTimeout: 4 * time.Second}, fc)
			if err != nil {
				t.Fatal(err)
			}
			server := httptest.NewServer(http.HandlerFunc(g.ServeV2HTTP))
			defer server.Close()
			dial := func() *websocket.Conn {
				conn, _, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(server.URL, "http"), nil)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = conn.CloseNow() })
				v2WriteJSON(t, ctx, conn, map[string]string{"type": "start", "version": "v2"})
				var ready wsprotocol.ReadyMessage
				v2ReadJSON(t, ctx, conn, &ready)
				return conn
			}
			victim := dial()
			if mode == "replay_target_failure" {
				failureAudio(t, ctx, victim, 0, 3200)
				v2ReadResult(t, ctx, victim, 1, "1600")
				failureAudio(t, ctx, victim, 3200, 3200)
				v2ReadResult(t, ctx, victim, 2, "3200")
			} else {
				failureAudio(t, ctx, victim, 0, 2)
				v2ReadResult(t, ctx, victim, 1, "1")
			}
			healthy := dial()
			failureAudio(t, ctx, healthy, 0, 2)
			v2ReadResult(t, ctx, healthy, 1, "1")
			if a.calls.Load() != 1 || h.calls.Load() != 1 {
				t.Fatal("unexpected initial allocation")
			}
			faultRequested := time.Now()
			if mode == "replay_budget" {
				failureAudio(t, ctx, victim, 2, 16)
			} else {
				a.failNext.Store(true)
				if mode == "replay_target_failure" {
					failureAudio(t, ctx, victim, 6400, 3200)
				} else {
					failureAudio(t, ctx, victim, 2, 2)
				}
			}
			if mode == "replay_target_failure" {
				select {
				case <-b.replayReached:
				case <-ctx.Done():
					t.Fatal("target never replayed first frame")
				}
				if g.FailoverSnapshot().CaughtUp != 0 {
					t.Fatal("target was already caught up before injected failure")
				}
			}
			// Exercise the resident healthy stream while the victim is failing/replaying.
			failureAudio(t, ctx, healthy, 2, 2)
			v2ReadResult(t, ctx, healthy, 2, "2")
			if mode == "replay_target_failure" {
				failureFinish(t, ctx, healthy)
				close(b.replayGate)
				v2ReadResult(t, ctx, victim, 3, "4800")
				failureFinishAt(t, ctx, victim, 9600, 4, "4800!")
				if b.calls.Load() != 1 || c.calls.Load() != 1 {
					t.Fatal("second replacement did not run", b.calls.Load(), c.calls.Load())
				}
			} else {
				failureSeen := false
				for {
					_, raw, err := victim.Read(ctx)
					if err != nil {
						if ctx.Err() != nil {
							t.Fatal("no terminal client failure", err)
						}
						if mode == "no_capacity_deadline" && time.Since(faultRequested) < migration {
							t.Fatal("full pool failed before the configured migration deadline")
						}
						break
					}
					var tag struct {
						Type string `json:"type"`
					}
					if err := json.Unmarshal(raw, &tag); err != nil {
						t.Fatal(err)
					}
					if tag.Type == "failed" {
						if failureSeen {
							t.Fatal("duplicate terminal failure")
						}
						var message wsprotocol.FailedMessage
						if err := json.Unmarshal(raw, &message); err != nil {
							t.Fatal(err)
						}
						want := map[string]wsprotocol.V2FailureCode{"no_capacity_deadline": wsprotocol.V2FailureMigrationExpired, "replay_budget": wsprotocol.V2FailureReplayBudget, "revision_mismatch": wsprotocol.V2FailureReplayMismatch}[mode]
						if message.Generation != 1 || message.Code != want {
							t.Fatalf("failure: %+v", message)
						}
						failureSeen = true
						continue
					}
					if tag.Type != "audio_ack" {
						t.Fatalf("failed victim leaked output/completion: %s", raw)
					}
				}
				if !failureSeen {
					t.Fatal("missing classified failure notification")
				}
				failureFinish(t, ctx, healthy)
			}
			failureWait(t, ctx, func() bool {
				return g.Snapshot().ActiveSessions == 0 && g.FailoverSnapshot().ReplayBytes == 0 && g.FailoverSnapshot().ActiveMigrations == 0
			})
			failureWait(t, ctx, func() bool {
				for _, backend := range backends {
					if backend.active.Load() != 0 {
						return false
					}
				}
				return true
			})
			// Reacquire all expected surviving slots, not just a zero resource gauge.
			expected := len(backends) - 1
			if mode == "replay_target_failure" {
				expected--
			}
			if mode == "replay_budget" {
				expected = len(backends)
			}
			var leases []*workerpool.WorkerLease
			defer func() {
				for _, lease := range leases {
					lease.Release()
				}
			}()
			for i := 0; i < expected; i++ {
				lease, err := pool.TryAcquire()
				if err != nil {
					t.Fatal("slot not returned", i, err)
				}
				leases = append(leases, lease)
			}
			if lease, err := pool.TryAcquire(); err == nil {
				lease.Release()
				t.Fatal("unexpected extra slot")
			}
			if mode == "no_capacity_deadline" && (g.FailoverSnapshot().Started != 1 || g.FailoverSnapshot().Attempts != 0) {
				t.Fatal("full pool created replacement RPC")
			}
			if mode == "replay_budget" && g.FailoverSnapshot().Started != 0 {
				t.Fatal("budget failure incorrectly migrated")
			}
		})
	}
}

// TestFailoverNonDeterministicReplayOverWebSocketTCP 验证真实 WS/TCP 下目标节点输出不同文本时仍可无感恢复。
func TestFailoverNonDeterministicReplayOverWebSocketTCP(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	a, b := &failureNetworkBackend{}, &failureNetworkBackend{altText: true}
	pool, err := workerpool.NewFailoverPool([]workerpool.WorkerCapacity{
		failureNetworkWorker(t, "A", a),
		failureNetworkWorker(t, "B", b),
	})
	if err != nil {
		t.Fatal(err)
	}
	fc := FailoverConfig{Profile: "test", SegmentBytes: 16, MaxAudioBytes: 128, MigrationTimeout: 3 * time.Second, FenceInterval: time.Second, FenceTimeout: 2 * time.Second}
	g, err := NewWithFailover(ctx, pool, Config{MaxSessions: 2, V2: &V2Config{}, TailTimeout: 4 * time.Second}, fc)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(http.HandlerFunc(g.ServeV2HTTP))
	defer server.Close()

	conn, _, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(server.URL, "http"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.CloseNow() }()
	v2WriteJSON(t, ctx, conn, map[string]string{"type": "start", "version": "v2"})
	var ready wsprotocol.ReadyMessage
	v2ReadJSON(t, ctx, conn, &ready)

	// 先在 A 上完成首块 partial，再触发故障切到文本不同的 B。
	failureAudio(t, ctx, conn, 0, 2)
	v2ReadResult(t, ctx, conn, 1, "1")
	a.failNext.Store(true)
	failureAudio(t, ctx, conn, 2, 2)
	// 重放首块被水位抑制，直接收到第 2 块（seq=2）的新文本。
	v2ReadResult(t, ctx, conn, 2, "alt:2")
	failureFinishAt(t, ctx, conn, 4, 3, "alt:2!")

	failureWait(t, ctx, func() bool {
		return g.Snapshot().ActiveSessions == 0 && g.FailoverSnapshot().ReplayBytes == 0 && a.active.Load() == 0 && b.active.Load() == 0
	})
}
