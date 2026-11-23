package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime/debug"
	"strings"
	"sync"
	"testing"
	"time"

	sherpa "github.com/k2-fsa/sherpa-onnx-go-macos"
	"github.com/secacy/tide-artisan/internal/gateway"
	"github.com/secacy/tide-artisan/internal/realasr"
	"github.com/secacy/tide-artisan/internal/streamtrace"
	"github.com/secacy/tide-artisan/internal/workerpool"
	"github.com/secacy/tide-artisan/internal/wsclient"
	"github.com/secacy/tide-artisan/internal/wsprotocol"
	asrv1 "github.com/secacy/tide-artisan/proto/tide/asr/v1"
	"github.com/secacy/tide-artisan/workers/sherpa/internal/native"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// diagnosticTrace uses a fixed event count and writes only after the case ends.
type diagnosticTrace struct {
	mu       sync.Mutex
	events   []streamtrace.Event
	overflow bool
}

func (r *diagnosticTrace) observe(event streamtrace.Event) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.events) == 50000 {
		r.overflow = true
		return
	}
	event.Tokens = append([]string(nil), event.Tokens...)
	event.TokenTimes = append([]float32(nil), event.TokenTimes...)
	r.events = append(r.events, event)
}

// diagnosticServerStream associates actual server I/O with byte ranges and
// result ordinals; it does not add fields to the ASR protocol.
type diagnosticServerStream struct {
	grpc.ServerStream
	ctx         context.Context
	offset, seq uint64
}

func (s *diagnosticServerStream) Context() context.Context { return s.ctx }
func (s *diagnosticServerStream) RecvMsg(msg any) error {
	start := streamtrace.Now(s.ctx)
	err := s.ServerStream.RecvMsg(msg)
	if request, ok := msg.(*asrv1.StreamingRecognizeRequest); ok && err == nil {
		streamtrace.Emit(s.ctx, streamtrace.Event{Kind: "worker.audio_receive", StartedAt: start, Offset: s.offset, Bytes: len(request.Data)})
		s.offset += uint64(len(request.Data))
	} else if err == io.EOF {
		streamtrace.Emit(s.ctx, streamtrace.Event{Kind: "worker.end_receive", StartedAt: start, Offset: s.offset})
	}
	return err
}
func (s *diagnosticServerStream) SendMsg(msg any) error {
	start := streamtrace.Now(s.ctx)
	err := s.ServerStream.SendMsg(msg)
	if response, ok := msg.(*asrv1.StreamingRecognizeResponse); ok && response.Progress == nil {
		s.seq++
		streamtrace.Emit(s.ctx, streamtrace.Event{Kind: "worker.result_send", StartedAt: start, Seq: s.seq, Text: response.Text, Offset: response.GetInputAnchor().GetEndOffset(), Failed: err != nil})
	}
	return err
}

type diagnosticClient struct{ asrv1.ASRServiceClient }

func (c diagnosticClient) StreamingRecognize(ctx context.Context, opts ...grpc.CallOption) (asrv1.ASRService_StreamingRecognizeClient, error) {
	s, err := c.ASRServiceClient.StreamingRecognize(ctx, opts...)
	if err != nil {
		return nil, err
	}
	return &diagnosticClientStream{ASRService_StreamingRecognizeClient: s, ctx: ctx}, nil
}

type diagnosticClientStream struct {
	asrv1.ASRService_StreamingRecognizeClient
	ctx         context.Context
	offset, seq uint64
}

func (s *diagnosticClientStream) Send(request *asrv1.StreamingRecognizeRequest) error {
	start := streamtrace.Now(s.ctx)
	err := s.ASRService_StreamingRecognizeClient.Send(request)
	streamtrace.Emit(s.ctx, streamtrace.Event{Kind: "gateway.grpc_send", StartedAt: start, Offset: s.offset, Bytes: len(request.Data), Failed: err != nil})
	s.offset += uint64(len(request.Data))
	return err
}
func (s *diagnosticClientStream) Recv() (*asrv1.StreamingRecognizeResponse, error) {
	response, err := s.ASRService_StreamingRecognizeClient.Recv()
	if err == nil && response.Progress == nil {
		s.seq++
		streamtrace.Emit(s.ctx, streamtrace.Event{Kind: "gateway.result_receive", Seq: s.seq, Text: response.Text, Offset: response.GetInputAnchor().GetEndOffset()})
	}
	return response, err
}

func (s *diagnosticClientStream) CloseSend() error {
	start := streamtrace.Now(s.ctx)
	err := s.ASRService_StreamingRecognizeClient.CloseSend()
	streamtrace.Emit(s.ctx, streamtrace.Event{Kind: "gateway.grpc_close_send", StartedAt: start, Offset: s.offset, Failed: err != nil})
	return err
}

func diagnosticSamples(pcm []byte) []float32 {
	samples := make([]float32, len(pcm)/2)
	for i := range samples {
		samples[i] = float32(int16(binary.LittleEndian.Uint16(pcm[2*i:]))) / 32768
	}
	return samples
}
func diagnosticVAD(t *testing.T, path string, pcm []byte) [][2]int {
	t.Helper()
	cfg := sherpa.VadModelConfig{
		SileroVad:  sherpa.SileroVadModelConfig{Model: path, Threshold: .5, WindowSize: 512, MinSpeechDuration: .25, MinSilenceDuration: .25, MaxSpeechDuration: 30},
		SampleRate: 16000, NumThreads: 1, Provider: "cpu",
	}
	vad := sherpa.NewVoiceActivityDetector(&cfg, 40)
	if vad == nil {
		t.Fatal("VAD initialization failed")
	}
	defer sherpa.DeleteVoiceActivityDetector(vad)
	samples := diagnosticSamples(pcm)
	for pos := 0; pos < len(samples); pos += 512 {
		chunk := make([]float32, 512)
		copy(chunk, samples[pos:min(pos+512, len(samples))])
		vad.AcceptWaveform(chunk)
	}
	vad.Flush()
	var intervals [][2]int
	for !vad.IsEmpty() {
		segment := vad.Front()
		intervals = append(intervals, [2]int{segment.Start, segment.Start + len(segment.Samples)})
		vad.Pop()
	}
	return intervals
}

func TestRealFirstTextDiagnostic(t *testing.T) {
	out, modelDir, input, vadPath := os.Getenv("TIDE_FIRST_TEXT_OUTPUT"), os.Getenv("TIDE_SHERPA_MODEL_DIR"), os.Getenv("TIDE_FIRST_TEXT_PCM"), os.Getenv("TIDE_FIRST_TEXT_VAD")
	if out == "" {
		t.Skip("explicit first-text diagnostic")
	}
	if err := os.Mkdir(out, 0700); err != nil {
		t.Fatal(err)
	}
	pcm, err := os.ReadFile(input)
	if err != nil || len(pcm) != 640000 {
		t.Fatal("expected fixed 20-second PCM", err)
	}
	sum := sha256.Sum256(pcm)
	if hex.EncodeToString(sum[:]) != "f51ebd66caf66c5b51d58386ab9611e9653d6b9f34b0c41c810265a150e045d9" {
		t.Fatal("unexpected input hash")
	}
	prefixed := append(make([]byte, 16000), pcm...)
	intervals := diagnosticVAD(t, vadPath, pcm)
	shifted := diagnosticVAD(t, vadPath, prefixed)
	info, _ := debug.ReadBuildInfo()
	writeGatewayJSON(t, filepath.Join(out, "conditions.json"), map[string]any{
		"pcm_sha256": hex.EncodeToString(sum[:]), "sample_rate": 16000, "chunk_bytes": 3200,
		"leading_padding_samples": 4800, "trailing_padding_samples": 9600,
		"vad_intervals_samples": intervals, "prefixed_vad_intervals_samples": shifted,
		"vad_threshold": .5, "vad_window_samples": 512, "vad_min_speech_seconds": .25, "vad_min_silence_seconds": .25,
		"prefix_samples": 8000, "build_info": info.String(),
		"clock": "one process monotonic clock; actual WebSocket and TCP gRPC",
	})
	model, err := native.NewResidentModel(context.Background(), native.Config{ModelDir: modelDir, Threads: 2})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := model.Close(); err != nil {
			t.Error(err)
		}
	}()
	cases := []struct {
		name            string
		realtime, trace bool
		data            []byte
	}{
		{"realtime-control", true, false, pcm},
		{"realtime-1", true, true, pcm}, {"realtime-2", true, true, pcm}, {"realtime-3", true, true, pcm},
		{"offline", false, true, pcm}, {"offline-prefix-500ms", false, true, prefixed},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) { runFirstTextCase(t, out, c.name, c.data, c.realtime, c.trace, model) })
		if t.Failed() {
			break
		}
	}
}

func runFirstTextCase(t *testing.T, out, name string, pcm []byte, realtime, trace bool, model *native.ResidentModel) {
	runStreamDiagnosticCase(t, out, name, pcm, realtime, trace, model, false, 0)
}

// runStreamDiagnosticCase shares the actual network/lifecycle fixture. Measurement
// options only enable input anchors and optionally choose fixed-length segments.
func runStreamDiagnosticCase(t *testing.T, out, name string, pcm []byte, realtime, trace bool, model *native.ResidentModel, measure bool, segmentBytes int) {
	t.Helper()
	recorder := &diagnosticTrace{events: make([]streamtrace.Event, 0, 4096)}
	base := context.Background()
	if trace {
		base = streamtrace.WithObserver(base, recorder.observe)
	}
	ctx, cancel := context.WithTimeout(base, 45*time.Second)
	defer cancel()
	limits := realasr.Config{EmitInputAnchors: measure}
	var worker *realasr.Worker
	var err error
	if segmentBytes == 0 {
		worker, err = realasr.New(limits, func(ctx context.Context) (realasr.Engine, error) { return model.OpenStream(ctx) })
	} else {
		worker, err = realasr.NewSegmented(limits, segmentBytes, model.OpenStream)
	}
	if err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer(grpc.WaitForHandlers(true), grpc.StreamInterceptor(func(srv any, stream grpc.ServerStream, _ *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		workerCtx := stream.Context()
		if trace {
			workerCtx = streamtrace.WithObserver(workerCtx, recorder.observe)
		}
		return handler(srv, &diagnosticServerStream{ServerStream: stream, ctx: workerCtx})
	}))
	asrv1.RegisterASRServiceServer(server, worker)
	serveDone := make(chan error, 1)
	go func() { serveDone <- server.Serve(listener) }()
	defer func() { server.Stop(); <-serveDone }()
	conn, err := grpc.NewClient("passthrough:///"+listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	pool, err := workerpool.NewRoundRobin([]workerpool.Worker{{ID: "diagnostic", Client: diagnosticClient{asrv1.NewASRServiceClient(conn)}}})
	if err != nil {
		t.Fatal(err)
	}
	g, err := gateway.New(ctx, pool, gateway.Config{V2: &gateway.V2Config{}})
	if err != nil {
		t.Fatal(err)
	}
	httpServer := httptest.NewServer(http.HandlerFunc(g.ServeV2HTTP))
	defer httpServer.Close()
	client, err := wsclient.NewV2(wsclient.V2Config{
		URL:      "ws" + strings.TrimPrefix(httpServer.URL, "http") + "/v2/asr",
		Realtime: realtime, ObserveTimings: true, MaxReplayBytes: 2 << 20, MaxReplayChunks: 1024,
		ObserveResultLatencies: measure,
		OnResult: func(_ context.Context, result wsprotocol.SequencedResultMessage, receivedAt time.Time) error {
			streamtrace.Emit(ctx, streamtrace.Event{Kind: "client.result_receive", At: receivedAt, Seq: result.Seq, Text: result.Text})
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	result, runErr := client.Run(ctx, ioNopReader{bytes.NewReader(pcm)})
	g.StopAccepting()
	waitErr := g.Wait(ctx)
	// Join the RPC handlers before archiving, including native stream cleanup.
	server.GracefulStop()
	summary := map[string]any{"name": name, "realtime": realtime, "traced": trace, "input_bytes": len(pcm),
		"completed": result.Completed, "final_offset": result.FinalOffset, "audio_write_samples": result.Timings.AudioWriteSamples,
		"run_ns": time.Since(start).Nanoseconds(), "first_text_ns": result.Timings.FirstTextAt.Sub(result.Timings.RunStartedAt).Nanoseconds(),
		"max_audio_write_lag_ns": result.Timings.MaxAudioWriteLag.Nanoseconds(), "gateway_active": g.Snapshot().ActiveSessions,
	}
	if measure {
		summary["result_latencies"] = result.ResultLatencies
		summary["applied_seq"] = result.AppliedSeq
		summary["completion_ack_written"] = result.CompletionAckWritten
		summary["resume_attempts"] = result.ResumeAttempts
		summary["segment_bytes"] = segmentBytes
	}
	if runErr != nil {
		summary["error"] = runErr.Error()
	}
	if waitErr != nil {
		summary["cleanup_error"] = waitErr.Error()
	}
	recorder.mu.Lock()
	defer recorder.mu.Unlock()
	summary["overflow"] = recorder.overflow
	writeGatewayJSON(t, filepath.Join(out, name+"-summary.json"), summary)
	events := make([]map[string]any, 0, len(recorder.events))
	for _, event := range recorder.events {
		row := map[string]any{"kind": event.Kind, "at_ns": event.At.Sub(start).Nanoseconds(), "offset": event.Offset, "bytes": event.Bytes, "seq": event.Seq, "ready": event.Ready, "failed": event.Failed}
		if !event.StartedAt.IsZero() {
			row["start_ns"] = event.StartedAt.Sub(start).Nanoseconds()
		}
		if !event.PlannedAt.IsZero() {
			row["planned_ns"] = event.PlannedAt.Sub(start).Nanoseconds()
		}
		if event.Kind == "native.result" {
			row["text"] = event.Text
			row["tokens"] = event.Tokens
			row["token_times"] = event.TokenTimes
		}
		if strings.Contains(event.Kind, "result") && event.Kind != "gateway.result_write" {
			row["nonempty"] = event.Text != ""
		}
		events = append(events, row)
	}
	writeGatewayJSON(t, filepath.Join(out, name+"-events.json"), events)
	if runErr != nil || waitErr != nil || !result.Completed || result.FinalOffset != uint64(len(pcm)) || g.Snapshot().ActiveSessions != 0 || recorder.overflow {
		t.Fatalf("invalid diagnostic: %v %v %+v", runErr, waitErr, result)
	}
	t.Logf("%s: first=%s events=%d", name, result.Timings.FirstTextAt.Sub(result.Timings.RunStartedAt), len(events))
}

type ioNopReader struct{ *bytes.Reader }

func (ioNopReader) Close() error { return nil }

// TestDiagnosticTraceBoundsAndCopies ensures instrumentation cannot grow forever
// and retains a snapshot rather than a caller-owned token slice.
func TestDiagnosticTraceBoundsAndCopies(t *testing.T) {
	recorder := &diagnosticTrace{}
	tokens := []string{"a"}
	times := []float32{.1}
	recorder.observe(streamtrace.Event{Tokens: tokens, TokenTimes: times})
	tokens[0] = "changed"
	times[0] = 9
	for i := 0; i < 50000; i++ {
		recorder.observe(streamtrace.Event{Kind: "probe"})
	}
	if !recorder.overflow || len(recorder.events) != 50000 || recorder.events[0].Tokens[0] != "a" || recorder.events[0].TokenTimes[0] != .1 {
		t.Fatal("trace failed its copy/budget contract")
	}
}
