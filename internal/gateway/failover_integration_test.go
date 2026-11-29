package gateway

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"github.com/coder/websocket"
	"github.com/prometheus/client_golang/prometheus"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/secacy/tide-artisan/internal/realasr"
	"github.com/secacy/tide-artisan/internal/workerpool"
	"github.com/secacy/tide-artisan/internal/wsclient"
	"github.com/secacy/tide-artisan/internal/wsprotocol"
	asrv1 "github.com/secacy/tide-artisan/proto/tide/asr/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

type networkReplayEngine struct {
	n               int
	ready, finished bool
	text            string
}

func (e *networkReplayEngine) Accept(v []float32) error { e.n += len(v); e.ready = true; return nil }
func (e *networkReplayEngine) Ready() (bool, error)     { return e.ready, nil }
func (e *networkReplayEngine) Decode() error {
	e.ready = false
	e.text = fmt.Sprint(e.n)
	if e.finished {
		e.text += "!"
	}
	return nil
}
func (e *networkReplayEngine) Result() (string, error) { return e.text, nil }
func (e *networkReplayEngine) Finish() error           { e.finished = true; e.ready = true; return nil }
func (e *networkReplayEngine) Close()                  {}
func (e *networkReplayEngine) ReleaseSegment() {
	e.n = 0
	e.ready = false
	e.finished = false
	e.text = ""
}
func (e *networkReplayEngine) StartSegment() error { return nil }
func (e *networkReplayEngine) Fence() error        { return nil }

type faultReplayService struct {
	asrv1.UnimplementedASRServiceServer
	worker *realasr.Worker
	fail   atomic.Bool
	calls  atomic.Int32
}
type faultReplayStream struct {
	asrv1.ASRService_StreamingRecognizeServer
	owner *faultReplayService
}

func (s *faultReplayStream) Recv() (*asrv1.StreamingRecognizeRequest, error) {
	r, e := s.ASRService_StreamingRecognizeServer.Recv()
	if r != nil && len(r.Data) > 0 && s.owner.fail.Swap(false) {
		return nil, status.Error(codes.Unavailable, "injected Worker RPC failure")
	}
	return r, e
}
func (s *faultReplayService) StreamingRecognize(stream asrv1.ASRService_StreamingRecognizeServer) error {
	s.calls.Add(1)
	return s.worker.StreamingRecognize(&faultReplayStream{stream, s})
}
func serveReplayBackend(t *testing.T) *faultReplayService {
	t.Helper()
	w, e := realasr.NewSegmented(realasr.Config{ReplayProfile: "test", MaxAudioBytes: 128, MaxSessions: 2}, 16, func(context.Context) (realasr.SegmentedEngine, error) { return &networkReplayEngine{}, nil })
	if e != nil {
		t.Fatal(e)
	}
	return &faultReplayService{worker: w}
}
func replayTCPWorker(t *testing.T, id string, s *faultReplayService) workerpool.WorkerCapacity {
	t.Helper()
	listener, e := net.Listen("tcp", "127.0.0.1:0")
	if e != nil {
		t.Fatal(e)
	}
	server := grpc.NewServer()
	asrv1.RegisterASRServiceServer(server, s)
	done := make(chan struct{})
	go func() { server.Serve(listener); close(done) }()
	t.Cleanup(func() { server.Stop(); <-done })
	conn, e := grpc.NewClient("passthrough:///"+listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() { conn.Close() })
	return workerpool.WorkerCapacity{Worker: workerpool.Worker{ID: id, Client: asrv1.NewASRServiceClient(conn)}, Limit: 1}
}

type gatedReplaySource struct {
	ctx    context.Context
	gate   <-chan struct{}
	reads  int
	closed atomic.Int32
}

func (s *gatedReplaySource) Read(p []byte) (int, error) {
	if s.reads == 2 {
		return 0, io.EOF
	}
	if s.reads == 1 {
		select {
		case <-s.gate:
		case <-s.ctx.Done():
			return 0, s.ctx.Err()
		}
	}
	s.reads++
	p[0], p[1] = byte(s.reads), 0
	return 2, nil
}
func (s *gatedReplaySource) Close() error { s.closed.Add(1); return nil }

func TestFailoverWebSocketTCPKeepsSessionAndResultSequence(t *testing.T) {
	a, b := serveReplayBackend(t), serveReplayBackend(t)
	pool, e := workerpool.NewFailoverPool([]workerpool.WorkerCapacity{replayTCPWorker(t, "A", a), replayTCPWorker(t, "B", b)})
	if e != nil {
		t.Fatal(e)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	registry := prometheus.NewRegistry()
	metrics := NewMetrics(registry)
	g, e := NewWithFailover(ctx, pool, Config{MaxSessions: 1, V2: &V2Config{}, TailTimeout: 5 * time.Second, Metrics: metrics}, FailoverConfig{Profile: "test", SegmentBytes: 16, MaxAudioBytes: 128, FenceInterval: 5 * time.Millisecond, FenceTimeout: time.Second})
	if e != nil {
		t.Fatal(e)
	}
	server := httptest.NewServer(http.HandlerFunc(g.ServeV2HTTP))
	defer server.Close()
	gate := make(chan struct{})
	var once sync.Once
	var updates []wsprotocol.SequencedResultMessage
	client, e := wsclient.NewV2(wsclient.V2Config{URL: "ws" + strings.TrimPrefix(server.URL, "http"), ChunkBytes: 2, OnResult: func(_ context.Context, r wsprotocol.SequencedResultMessage, _ time.Time) error {
		updates = append(updates, r)
		once.Do(func() { a.fail.Store(true); close(gate) })
		return nil
	}})
	if e != nil {
		t.Fatal(e)
	}
	source := &gatedReplaySource{ctx: ctx, gate: gate}
	result, e := client.Run(ctx, source)
	if e != nil {
		t.Fatal(e)
	}
	if !result.Completed || !result.CompletionAckWritten || source.closed.Load() != 1 {
		t.Fatal("completion/ownership", result)
	}
	if len(updates) != 4 {
		t.Fatalf("updates: %+v", updates)
	}
	for i, r := range updates {
		if r.Seq != uint64(i+1) {
			t.Fatal("result sequence reset", updates)
		}
	}
	if updates[0].Text != "1" || updates[1].Text != "2" || !updates[3].IsFinal || updates[3].Text != "2!" {
		t.Fatal(updates)
	}
	for g.Snapshot().ActiveSessions != 0 {
		select {
		case <-ctx.Done():
			t.Fatal("Gateway did not clear")
		case <-time.After(time.Millisecond):
		}
	}
	if a.calls.Load() != 1 || b.calls.Load() != 1 {
		t.Fatal("unexpected RPC count", a.calls.Load(), b.calls.Load())
	}
	if snap := g.FailoverSnapshot(); snap.Attempts != 1 || snap.ReplayBytes != 0 || snap.ActiveMigrations != 0 {
		t.Fatal(snap)
	}
	families, err := registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	physical := uint64(0)
	for _, f := range families {
		switch f.GetName() {
		case "tide_gateway_v2_worker_send_seconds":
			physical = f.Metric[0].Histogram.GetSampleCount()
		case "tide_gateway_replay_pcm_bytes", "tide_gateway_migrations_active":
			if f.Metric[0].Gauge.GetValue() != 0 {
				t.Fatal("metrics did not release", f)
			}
		}
	}
	if physical != 4 {
		t.Fatalf("physical sends=%d, want 4 including replay, excluding actor handoff", physical)
	}
}

// Disconnect and active cancellation remain logical-session operations while
// the next Worker is blocked in preparation. No client reconnect creates a new
// Worker RPC or clears the revision fingerprints already ACKed by the client.
func TestFailoverOverlapsClientResumeAndExplicitCancel(t *testing.T) {
	for _, mode := range []string{"resume", "cancel"} {
		t.Run(mode, func(t *testing.T) {
			a, b := &memoryReplayServer{}, &memoryReplayServer{}
			gate := make(chan struct{})
			b.startGate = gate
			pool, _ := workerpool.NewFailoverPool([]workerpool.WorkerCapacity{{Worker: workerpool.Worker{ID: "A", Client: a}, Limit: 1}, {Worker: workerpool.Worker{ID: "B", Client: b}, Limit: 1}})
			ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
			defer cancel()
			g, e := NewWithFailover(ctx, pool, Config{MaxSessions: 1, V2: &V2Config{ResumeWindow: 5 * time.Second}, WorkerSendTimeout: 5 * time.Second}, FailoverConfig{Profile: "test", SegmentBytes: 16, MaxAudioBytes: 128, FenceInterval: 5 * time.Millisecond, FenceTimeout: 3 * time.Second})
			if e != nil {
				t.Fatal(e)
			}
			server := httptest.NewServer(http.HandlerFunc(g.ServeV2HTTP))
			defer server.Close()
			url := "ws" + strings.TrimPrefix(server.URL, "http")
			conn, _, e := websocket.Dial(ctx, url, nil)
			if e != nil {
				t.Fatal(e)
			}
			defer conn.CloseNow()
			v2WriteJSON(t, ctx, conn, map[string]string{"type": "start", "version": "v2"})
			var ready wsprotocol.ReadyMessage
			v2ReadJSON(t, ctx, conn, &ready)
			audio := func(c *websocket.Conn, offset uint64) {
				data := make([]byte, 10)
				binary.BigEndian.PutUint64(data, offset)
				if e := c.Write(ctx, websocket.MessageBinary, data); e != nil {
					t.Fatal(e)
				}
			}
			audio(conn, 0)
			v2ReadResult(t, ctx, conn, 1, "2")
			v2WriteJSON(t, ctx, conn, map[string]string{"type": "result_ack", "seq": "1"})
			a.failNext.Store(true)
			audio(conn, 2)
			for b.opens.Load() != 1 {
				select {
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				case <-time.After(time.Millisecond):
				}
			}
			if mode == "cancel" {
				v2WriteJSON(t, ctx, conn, map[string]string{"type": "cancel"})
				for {
					var tag struct {
						Type string `json:"type"`
					}
					v2ReadJSON(t, ctx, conn, &tag)
					if tag.Type == "cancelled" {
						break
					}
					if tag.Type != "audio_ack" {
						t.Fatal(tag.Type)
					}
				}
			} else {
				conn.CloseNow()
				f := &v2EntryFixture{g: g, ctx: ctx}
				waitInstanceDetached(t, f, ready)
				resumed, _, e := websocket.Dial(ctx, url, nil)
				if e != nil {
					t.Fatal(e)
				}
				defer resumed.CloseNow()
				v2WriteJSON(t, ctx, resumed, map[string]string{"type": "resume", "version": "v2", "sessionId": ready.SessionID, "resumeToken": ready.ResumeToken, "appliedSeq": "1"})
				var next wsprotocol.ReadyMessage
				v2ReadJSON(t, ctx, resumed, &next)
				if next.Generation != 2 || next.SessionID != ready.SessionID || next.NextOffset != 4 {
					t.Fatal(next)
				}
				close(gate)
				v2ReadResult(t, ctx, resumed, 2, "4")
				v2WriteJSON(t, ctx, resumed, map[string]string{"type": "result_ack", "seq": "2"})
				v2WriteJSON(t, ctx, resumed, map[string]string{"type": "end", "finalOffset": "4"})
				want := uint64(3)
				finals := 0
				for {
					var raw json.RawMessage
					v2ReadJSON(t, ctx, resumed, &raw)
					var tag struct {
						Type string `json:"type"`
					}
					json.Unmarshal(raw, &tag)
					if tag.Type == "audio_ack" {
						continue
					}
					if tag.Type == "result" {
						var r wsprotocol.SequencedResultMessage
						json.Unmarshal(raw, &r)
						if r.Seq != want {
							t.Fatal("duplicate or gap", string(raw))
						}
						want++
						if r.IsFinal {
							finals++
						}
						v2WriteJSON(t, ctx, resumed, map[string]string{"type": "result_ack", "seq": fmt.Sprint(r.Seq)})
						continue
					}
					if tag.Type != "completed" {
						t.Fatal(string(raw))
					}
					if want != 5 || finals != 1 {
						t.Fatal(want, finals)
					}
					v2WriteJSON(t, ctx, resumed, map[string]string{"type": "completed_ack", "finalOffset": "4", "lastSeq": "4"})
					break
				}
			}
			for g.Snapshot().ActiveSessions != 0 {
				select {
				case <-ctx.Done():
					t.Fatal("session cleanup failed")
				case <-time.After(time.Millisecond):
				}
			}
			snap := g.FailoverSnapshot()
			if snap.Attempts != 1 || snap.ReplayBytes != 0 || snap.ActiveMigrations != 0 || a.opens.Load() != 1 || b.opens.Load() != 1 {
				t.Fatal(snap, a.opens.Load(), b.opens.Load())
			}
		})
	}
}
