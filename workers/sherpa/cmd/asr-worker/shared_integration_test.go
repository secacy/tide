package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/secacy/tide-artisan/internal/gateway"
	"github.com/secacy/tide-artisan/internal/workerpool"
	"github.com/secacy/tide-artisan/internal/wsclient"
	"github.com/secacy/tide-artisan/internal/wsprotocol"
	asrv1 "github.com/secacy/tide-artisan/proto/tide/asr/v1"
	"github.com/secacy/tide-artisan/workers/sherpa/internal/native"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// These opt-in tests exercise real native objects and real TCP/WebSocket I/O.
// Input is intentionally gated, not paced: results establish isolation and
// ownership, not a sustained stream capacity or latency claim.
func sharedRealPaths(t *testing.T) (string, string, string) {
	t.Helper()
	bin, model := os.Getenv("TIDE_SHERPA_WORKER_BIN"), os.Getenv("TIDE_SHERPA_MODEL_DIR")
	if bin == "" || model == "" {
		t.Skip("set pinned model and shared Worker binary")
	}
	root := os.Getenv("TIDE_SHERPA_SHARED_EVIDENCE_DIR")
	if root == "" {
		root = t.TempDir()
	}
	out := filepath.Join(root, t.Name())
	if err := os.MkdirAll(out, 0700); err != nil {
		t.Fatal(err)
	}
	return bin, model, out
}

func sharedPCM(t *testing.T, model, name, sha string) []byte {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(model, "test_wavs", name))
	if err != nil {
		t.Fatal(err)
	}
	if fmt.Sprintf("%x", sha256.Sum256(data)) != sha || len(data) < 44 || string(data[:4]) != "RIFF" || string(data[36:40]) != "data" {
		t.Fatal("unexpected pinned WAV", name)
	}
	return data[44:]
}

func sharedClient(t *testing.T, address string) asrv1.ASRServiceClient {
	t.Helper()
	conn, err := grpc.NewClient("passthrough:///"+address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return asrv1.NewASRServiceClient(conn)
}

func sharedMetricsURL(t *testing.T, out string) string {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(out, "server.log"))
	if err != nil {
		t.Fatal(err)
	}
	events := residentLogEvents(t, data)["metrics_listening"]
	if len(events) != 1 {
		t.Fatal("metrics did not start", string(data))
	}
	return "http://" + events[0]["address"].(string) + "/metrics"
}

func waitSharedSessions(t *testing.T, ctx context.Context, url string, n int) {
	t.Helper()
	tick := time.NewTicker(time.Millisecond * 5)
	defer tick.Stop()
	client := &http.Client{Timeout: time.Second}
	for {
		request, _ := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		response, err := client.Do(request)
		if err == nil {
			data, readErr := io.ReadAll(io.LimitReader(response.Body, 1<<20))
			response.Body.Close()
			if readErr == nil && strings.Contains(string(data), fmt.Sprintf("\ntide_asr_executor_sessions %d\n", n)) {
				return
			}
		}
		select {
		case <-ctx.Done():
			t.Fatal("executor session observation expired", n, ctx.Err())
		case <-tick.C:
		}
	}
}

func sendSharedPCM(s asrv1.ASRService_StreamingRecognizeClient, pcm []byte) error {
	for len(pcm) > 0 {
		n := min(3200, len(pcm))
		if err := s.Send(&asrv1.StreamingRecognizeRequest{Data: pcm[:n]}); err != nil {
			return err
		}
		pcm = pcm[n:]
	}
	return nil
}

func finishSharedRPC(t *testing.T, s asrv1.ASRService_StreamingRecognizeClient, silent bool) {
	t.Helper()
	if err := s.CloseSend(); err != nil {
		t.Fatal(err)
	}
	finals := 0
	for {
		r, err := s.Recv()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if silent && r.Text != "" {
			t.Fatal("silent replacement inherited text")
		}
		if r.IsFinal {
			finals++
		}
	}
	if finals != 1 {
		t.Fatal("unexpected final count", finals)
	}
}

func TestRealSharedProcess(t *testing.T) {
	bin, model, out := sharedRealPaths(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	for i, args := range [][]string{{"-listen=bad::address"}, {"-metrics-listen=bad::address"}} {
		command := exec.CommandContext(ctx, bin, append([]string{"-model-dir=" + model, "-model-lifecycle=shared", "-max-sessions=2", "-listen=127.0.0.1:0"}, args...)...)
		data, err := command.CombinedOutput()
		if err == nil {
			t.Fatal("invalid startup succeeded")
		}
		if err := os.WriteFile(filepath.Join(out, fmt.Sprintf("rollback-%d.log", i)), data, 0600); err != nil {
			t.Fatal(err)
		}
		events := residentLogEvents(t, data)
		if len(events["model_created"]) != 1 || len(events["model_closed"]) != 1 || len(events["listening"]) != 0 {
			t.Fatalf("model not rolled back: %s", data)
		}
	}
	process := startRealWorkerProcess(t, bin, model, out, "-model-lifecycle=shared", "-max-sessions=2", "-result-input-anchors", "-metrics-listen=127.0.0.1:0")
	url := sharedMetricsURL(t, out)
	client := sharedClient(t, process.address)
	pcm := sharedPCM(t, model, "0.wav", "7d93384ca14702cc584a7a33fe2fed92e89e708549161cb12ea38c916882103b")[:64000]
	aCtx, stopA := context.WithCancel(ctx)
	defer stopA()
	a, err := client.StreamingRecognize(aCtx)
	if err != nil {
		t.Fatal(err)
	}
	b, err := client.StreamingRecognize(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range []asrv1.ASRService_StreamingRecognizeClient{a, b} {
		if err := sendSharedPCM(s, pcm); err != nil {
			t.Fatal(err)
		}
		for {
			r, err := s.Recv()
			if err != nil {
				t.Fatal(err)
			}
			if r.Text != "" {
				break
			}
		}
	}
	waitSharedSessions(t, ctx, url, 2)
	third, err := client.StreamingRecognize(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := third.Recv(); status.Code(err) != codes.ResourceExhausted {
		t.Fatal("third RPC was not rejected", err)
	}
	stopA()
	// Drain any transport-buffered snapshots before observing cancellation.
	for {
		_, err := a.Recv()
		if err != nil {
			if status.Code(err) != codes.Canceled {
				t.Fatal(err)
			}
			break
		}
	}
	waitSharedSessions(t, ctx, url, 1)
	// Retained native slots and outer RPC admission have separate release points.
	// Polling is test observation only: the product does not transparently retry.
	retries := 0
	for {
		c, err := client.StreamingRecognize(ctx)
		if err != nil {
			t.Fatal(err)
		}
		sendErr := sendSharedPCM(c, make([]byte, 32000))
		closeErr := c.CloseSend()
		finals := 0
		for {
			r, err := c.Recv()
			if status.Code(err) == codes.ResourceExhausted {
				retries++
				break
			}
			if err == io.EOF {
				if finals != 1 || sendErr != nil || closeErr != nil {
					t.Fatal(finals, sendErr, closeErr)
				}
				goto replaced
			}
			if err != nil {
				t.Fatal(err)
			}
			if r.Text != "" {
				t.Fatal("replacement inherited canceled text")
			}
			if r.IsFinal {
				finals++
			}
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(time.Millisecond):
		}
	}
replaced:
	finishSharedRPC(t, b, false)
	waitSharedSessions(t, ctx, url, 0)
	process.stop(t)
	data, err := os.ReadFile(filepath.Join(out, "server.log"))
	if err != nil {
		t.Fatal(err)
	}
	events := residentLogEvents(t, data)
	if len(events["model_created"]) != 1 || len(events["model_closed"]) != 1 || events["listening"][0]["max_sessions"] != float64(2) {
		t.Fatalf("shared lifetime mismatch: %s", data)
	}
	writeGatewayJSON(t, filepath.Join(out, "summary.json"), map[string]any{"simultaneous_sessions": 2, "excess_rpc": "ResourceExhausted", "canceled_rpc": "Canceled", "replacement_silent": true, "replacement_admission_polls": retries, "model_creations": 1, "model_closes": 1})
	t.Log("two real streams, full rejection, cancel/replacement, startup rollback and model close verified")
}

// sharedReferenceStream runs the unchanged direct native Engine through the
// same Worker mapper, preserving every partial, final and input anchor.
type sharedReferenceStream struct {
	grpc.ServerStream
	ctx     context.Context
	pcm     []byte
	results []wsprotocol.SequencedResultMessage
}

func (s *sharedReferenceStream) Context() context.Context { return s.ctx }
func (s *sharedReferenceStream) Recv() (*asrv1.StreamingRecognizeRequest, error) {
	if len(s.pcm) == 0 {
		return nil, io.EOF
	}
	n := min(3200, len(s.pcm))
	r := &asrv1.StreamingRecognizeRequest{Data: s.pcm[:n]}
	s.pcm = s.pcm[n:]
	return r, nil
}
func (s *sharedReferenceStream) Send(r *asrv1.StreamingRecognizeResponse) error {
	if r.Progress != nil || r.InputAnchor == nil {
		return fmt.Errorf("unexpected reference response")
	}
	s.results = append(s.results, wsprotocol.SequencedResultMessage{Type: wsprotocol.MessageTypeResult, Seq: uint64(len(s.results) + 1), SegmentID: r.SegmentId, Text: r.Text, IsFinal: r.IsFinal, InputAnchor: &wsprotocol.ResultInputAnchor{EndOffset: r.InputAnchor.EndOffset, Origin: r.InputAnchor.Origin.String()}})
	return nil
}

// sharedGatedPCM holds both RPCs open after a two-second prefix; cancellation
// and Close unblock Read. The gate does not block the native executor.
type sharedGatedPCM struct {
	reader *bytes.Reader
	read   int
	gate   <-chan struct{}
	closed chan struct{}
	once   sync.Once
	ctx    context.Context
}

func (s *sharedGatedPCM) Read(p []byte) (int, error) {
	if s.read >= 64000 {
		select {
		case <-s.gate:
		case <-s.closed:
			return 0, io.ErrClosedPipe
		case <-s.ctx.Done():
			return 0, s.ctx.Err()
		}
	}
	n, err := s.reader.Read(p)
	s.read += n
	return n, err
}
func (s *sharedGatedPCM) Close() error { s.once.Do(func() { close(s.closed) }); return nil }

// sharedCutProxy drops one original audio block and closes that connection.
// Wire messages and recovery credentials remain in memory, never in logs.
func sharedCutProxy(t *testing.T, ctx context.Context, target string) string {
	t.Helper()
	var cut atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		front, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer front.CloseNow()
		back, _, err := websocket.Dial(ctx, target, nil)
		if err != nil {
			return
		}
		defer back.CloseNow()
		group, streamCtx := errgroup.WithContext(ctx)
		group.Go(func() error {
			for {
				typ, data, err := front.Read(streamCtx)
				if err != nil {
					return err
				}
				if typ == websocket.MessageBinary {
					input, err := wsprotocol.DecodeV2Audio(data)
					if err != nil {
						return err
					}
					if input.Offset == 6400 && cut.CompareAndSwap(false, true) {
						return io.ErrUnexpectedEOF
					}
				}
				if err := back.Write(streamCtx, typ, data); err != nil {
					return err
				}
			}
		})
		group.Go(func() error {
			for {
				typ, data, err := back.Read(streamCtx)
				if err != nil {
					return err
				}
				if err := front.Write(streamCtx, typ, data); err != nil {
					return err
				}
			}
		})
		_ = group.Wait()
	}))
	t.Cleanup(server.Close)
	return "ws" + strings.TrimPrefix(server.URL, "http")
}

func TestRealSharedGatewayV2(t *testing.T) {
	bin, model, out := sharedRealPaths(t)
	inputs := [][]byte{
		sharedPCM(t, model, "0.wav", "7d93384ca14702cc584a7a33fe2fed92e89e708549161cb12ea38c916882103b")[:320000],
		sharedPCM(t, model, "1.wav", "8bfb42c963e623ebab31b81ff4404867d07d3102507c87ac14577c4c61663b8c"),
	}
	for _, segment := range []int{0, 32000} {
		t.Run(fmt.Sprintf("segment_%d", segment), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			cfg := config{model: native.Config{ModelDir: model, Threads: 2}, segmentAudioBytes: segment, resultInputAnchors: true}
			reference, _, err := configuredWorker(cfg, slog.New(slog.NewTextHandler(io.Discard, nil)))
			if err != nil {
				t.Fatal(err)
			}
			refs := make([][]wsprotocol.SequencedResultMessage, 2)
			for i, pcm := range inputs {
				s := &sharedReferenceStream{ctx: ctx, pcm: pcm}
				if err := reference.StreamingRecognize(s); err != nil {
					t.Fatal(err)
				}
				refs[i] = s.results
			}
			dir := filepath.Join(out, fmt.Sprint(segment))
			if err := os.Mkdir(dir, 0700); err != nil {
				t.Fatal(err)
			}
			process := startRealWorkerProcess(t, bin, model, dir, "-model-lifecycle=shared", "-max-sessions=2", fmt.Sprintf("-segment-audio-bytes=%d", segment), "-result-input-anchors", "-metrics-listen=127.0.0.1:0")
			rpc := &gatewayObservedClient{client: sharedClient(t, process.address)}
			pool, err := workerpool.NewCapacityRoundRobin([]workerpool.WorkerCapacity{{Worker: workerpool.Worker{ID: "shared", Client: rpc}, Limit: 2}})
			if err != nil {
				t.Fatal(err)
			}
			g, err := gateway.NewWithAllocator(ctx, pool, gateway.Config{MaxSessions: 3, V2: &gateway.V2Config{}})
			if err != nil {
				t.Fatal(err)
			}
			httpServer := httptest.NewServer(http.HandlerFunc(g.ServeV2HTTP))
			defer httpServer.Close()
			url := "ws" + strings.TrimPrefix(httpServer.URL, "http")
			proxyURL := sharedCutProxy(t, ctx, url)
			gate := make(chan struct{})
			var release sync.Once
			defer release.Do(func() { close(gate) })
			first := make(chan int, 2)
			type outcome struct {
				index    int
				result   wsclient.V2RunResult
				messages []wsprotocol.SequencedResultMessage
				err      error
			}
			done := make(chan outcome, 2)
			for i, pcm := range inputs {
				go func() {
					o := outcome{index: i}
					seen := false
					clientURL := url
					if i == 0 {
						clientURL = proxyURL
					}
					client, err := wsclient.NewV2(wsclient.V2Config{URL: clientURL, ChunkBytes: 3200, Resume: &wsclient.V2ResumeConfig{}, ObserveResultLatencies: true, OnResult: func(_ context.Context, r wsprotocol.SequencedResultMessage, _ time.Time) error {
						o.messages = append(o.messages, r)
						if !seen && r.Text != "" {
							seen = true
							first <- i
						}
						return nil
					}})
					if err != nil {
						o.err = err
						done <- o
						return
					}
					o.result, o.err = client.Run(ctx, &sharedGatedPCM{reader: bytes.NewReader(pcm), gate: gate, closed: make(chan struct{}), ctx: ctx})
					done <- o
				}()
			}
			for range 2 {
				select {
				case <-first:
				case o := <-done:
					t.Fatal("stream ended before gate", o.index, o.err)
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
			}
			waitSharedSessions(t, ctx, sharedMetricsURL(t, dir), 2)
			extra, _ := wsclient.NewV2(wsclient.V2Config{URL: url})
			_, entryErr := extra.Run(ctx, io.NopCloser(bytes.NewReader(make([]byte, 3200))))
			var entry *wsclient.V2EntryError
			if !errors.As(entryErr, &entry) || entry.Code != wsprotocol.V2ErrorWorkerUnavailable {
				t.Fatalf("Gateway local capacity not enforced: %v (%+v)", entryErr, entry)
			}
			release.Do(func() { close(gate) })
			for range 2 {
				var o outcome
				select {
				case o = <-done:
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
				if o.err != nil || !o.result.Completed || !o.result.CompletionAckWritten || o.result.FinalOffset != uint64(len(inputs[o.index])) {
					t.Fatal(o.index, o.err, o.result)
				}
				if (o.index == 0 && o.result.ResumedConnections != 1) || (o.index == 1 && o.result.ResumedConnections != 0) {
					t.Fatal("unexpected recovery count", o.index, o.result.ResumedConnections)
				}
				if !reflect.DeepEqual(o.messages, refs[o.index]) {
					writeGatewayJSON(t, filepath.Join(dir, fmt.Sprintf("mismatch-%d.json", o.index)), map[string]any{"shared": o.messages, "reference": refs[o.index]})
					t.Fatal("shared snapshots differ from direct single stream", o.index)
				}
				l := o.result.ResultLatencies
				if l == nil || l.ResultsSeen != uint64(len(o.messages)) || l.DroppedResults != 0 {
					t.Fatal("lost anchor measurements")
				}
				for _, sample := range l.Samples {
					if sample.Seconds == nil {
						t.Fatal("uncorrelated anchor", sample)
					}
				}
				writeGatewayJSON(t, filepath.Join(dir, fmt.Sprintf("case-%d.json", o.index)), map[string]any{"input_bytes": len(inputs[o.index]), "input_sha256": fmt.Sprintf("%x", sha256.Sum256(inputs[o.index])), "reference": refs[o.index], "shared": o.messages, "client": o.result})
			}
			g.StopAccepting()
			if err := g.Wait(ctx); err != nil {
				t.Fatal(err)
			}
			traces := rpc.traces()
			if len(traces) != 2 {
				t.Fatal("resume opened another Worker RPC", len(traces))
			}
			seenSHA := make(map[string]bool)
			for _, trace := range traces {
				s := trace.snapshot()
				if !s.HalfClosed || s.Terminal != "EOF" {
					t.Fatal("RPC did not finish", s.Terminal)
				}
				seenSHA[s.AudioSHA] = true
			}
			for _, pcm := range inputs {
				if !seenSHA[fmt.Sprintf("%x", sha256.Sum256(pcm))] {
					t.Fatal("lost or duplicated audio during resume")
				}
			}
			leases := make([]*workerpool.WorkerLease, 2)
			for i := range leases {
				leases[i], err = pool.TryAcquire()
				if err != nil {
					t.Fatal("Gateway leaked lease", err)
				}
			}
			for _, l := range leases {
				l.Release()
			}
			waitSharedSessions(t, ctx, sharedMetricsURL(t, dir), 0)
			process.stop(t)
			data, err := os.ReadFile(filepath.Join(dir, "server.log"))
			if err != nil {
				t.Fatal(err)
			}
			events := residentLogEvents(t, data)
			if len(events["model_created"]) != 1 || len(events["model_closed"]) != 1 {
				t.Fatal("shared model lifetime", string(data))
			}
			t.Log("both real Gateway streams match all direct snapshots, finals and anchors; leases and native sessions released")
		})
	}
}
