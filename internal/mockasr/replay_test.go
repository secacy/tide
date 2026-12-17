package mockasr

import (
	"context"
	"io"
	"testing"
	"time"

	asrv1 "github.com/secacy/tide-artisan/proto/tide/asr/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type fakeReplayServerStream struct {
	grpc.ServerStream
	ctx  context.Context
	in   []*asrv1.StreamingRecognizeRequest
	pos  int
	sent []*asrv1.StreamingRecognizeResponse
}

func (f *fakeReplayServerStream) Context() context.Context { return f.ctx }

func (f *fakeReplayServerStream) Recv() (*asrv1.StreamingRecognizeRequest, error) {
	if f.pos >= len(f.in) {
		return nil, io.EOF
	}
	req := f.in[f.pos]
	f.pos++
	return req, nil
}

func (f *fakeReplayServerStream) Send(r *asrv1.StreamingRecognizeResponse) error {
	f.sent = append(f.sent, r)
	return nil
}

func TestReplayModeSegmentsFencesAnchorsAndStats(t *testing.T) {
	w, err := New(Config{
		EnableReplay:  true,
		ReplayProfile: "mock-prof",
		SegmentBytes:  6400, // 200ms 一段，方便测试跨段
		MaxAudioBytes: 32000,
		PartialEvery:  100 * time.Millisecond, // 3200B 一次 partial
		ResponseDelay: 0,
	})
	if err != nil {
		t.Fatal(err)
	}

	chunk := make([]byte, 3200)
	stream := &fakeReplayServerStream{
		ctx: context.Background(),
		in: []*asrv1.StreamingRecognizeRequest{
			{Start: &asrv1.ReplayStart{Profile: "mock-prof", BaseOffset: 0, SegmentBytes: 6400}},
			{Data: chunk}, // 3200 -> seg1 partial
			{Fence: &asrv1.ReplayFence{Id: 1, EndOffset: 3200}},
			{Data: chunk}, // 6400 -> seg1 segment_end final
			{Data: chunk}, // 9600 -> seg2 partial, then EOF -> seg2 input_end final
		},
	}

	if err := w.StreamingRecognize(stream); err != nil {
		t.Fatalf("StreamingRecognize replay failed: %v", err)
	}
	if len(stream.sent) != 6 {
		t.Fatalf("expected 6 responses (ready + partial1 + fenceAck + seg1Final + partial2 + inputEndFinal), got %d: %+v", len(stream.sent), stream.sent)
	}
	if stream.sent[0].GetReady() == nil || stream.sent[0].GetReady().Profile != "mock-prof" {
		t.Fatalf("unexpected ready frame: %+v", stream.sent[0])
	}
	if stream.sent[1].GetInputAnchor().GetOrigin() != asrv1.ResultInputAnchor_AUDIO_CHUNK || stream.sent[1].GetSegmentId() != "1" || stream.sent[1].GetRevision() != 1 {
		t.Fatalf("unexpected seg1 partial: %+v", stream.sent[1])
	}
	if stream.sent[1].GetTiming().GetDecodeCount() != 1 {
		t.Fatalf("expected timing on partial: %+v", stream.sent[1].GetTiming())
	}
	if stream.sent[2].GetFenceAck().GetId() != 1 || stream.sent[2].GetFenceAck().GetEndOffset() != 3200 {
		t.Fatalf("unexpected fence ack: %+v", stream.sent[2])
	}
	if !stream.sent[3].GetIsFinal() || stream.sent[3].GetInputAnchor().GetOrigin() != asrv1.ResultInputAnchor_SEGMENT_END || stream.sent[3].GetInputAnchor().GetEndOffset() != 6400 {
		t.Fatalf("unexpected seg1 final: %+v", stream.sent[3])
	}
	if stream.sent[4].GetSegmentId() != "2" || stream.sent[4].GetRevision() != 1 {
		t.Fatalf("unexpected seg2 partial: %+v", stream.sent[4])
	}
	if !stream.sent[5].GetIsFinal() || stream.sent[5].GetSegmentId() != "2" || stream.sent[5].GetInputAnchor().GetOrigin() != asrv1.ResultInputAnchor_INPUT_END {
		t.Fatalf("unexpected input_end final: %+v", stream.sent[5])
	}

	stats := w.StatsSnapshot()
	if stats.ActiveStreams != 0 || stats.TotalStreams != 1 || stats.ChunksProcessed != 3 || stats.FencesProcessed != 1 {
		t.Fatalf("unexpected mock stats: %+v", stats)
	}
	// EOF final 在无新 decode 时不应携带空 WorkerTiming（与 realasr 保持一致）。
	if stream.sent[5].GetTiming() != nil {
		t.Fatalf("expected nil timing on EOF final without new decode, got %+v", stream.sent[5].GetTiming())
	}
}

func TestReplayModeProtocolAlignmentWithRealASR(t *testing.T) {
	w, err := New(Config{
		EnableReplay:  true,
		ReplayProfile: "mock-prof",
		SegmentBytes:  6400,
		MaxAudioBytes: 12800,
		PartialEvery:  100 * time.Millisecond,
		ResponseDelay: 0,
	})
	if err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name string
		in   []*asrv1.StreamingRecognizeRequest
		want codes.Code
	}{
		{
			name: "base_offset_equals_max_audio",
			in: []*asrv1.StreamingRecognizeRequest{
				{Start: &asrv1.ReplayStart{Profile: "mock-prof", BaseOffset: 12800, SegmentBytes: 6400}},
			},
			want: codes.InvalidArgument,
		},
		{
			name: "zero_fence_id",
			in: []*asrv1.StreamingRecognizeRequest{
				{Start: &asrv1.ReplayStart{Profile: "mock-prof", BaseOffset: 0, SegmentBytes: 6400}},
				{Fence: &asrv1.ReplayFence{Id: 0, EndOffset: 0}},
			},
			want: codes.InvalidArgument,
		},
		{
			name: "non_monotonic_fence_id",
			in: []*asrv1.StreamingRecognizeRequest{
				{Start: &asrv1.ReplayStart{Profile: "mock-prof", BaseOffset: 0, SegmentBytes: 6400}},
				{Fence: &asrv1.ReplayFence{Id: 2, EndOffset: 0}},
				{Fence: &asrv1.ReplayFence{Id: 2, EndOffset: 0}},
			},
			want: codes.InvalidArgument,
		},
		{
			name: "empty_audio_chunk",
			in: []*asrv1.StreamingRecognizeRequest{
				{Start: &asrv1.ReplayStart{Profile: "mock-prof", BaseOffset: 0, SegmentBytes: 6400}},
				{Data: nil},
			},
			want: codes.InvalidArgument,
		},
		{
			name: "oversized_audio_chunk",
			in: []*asrv1.StreamingRecognizeRequest{
				{Start: &asrv1.ReplayStart{Profile: "mock-prof", BaseOffset: 0, SegmentBytes: 6400}},
				{Data: make([]byte, 3202)},
			},
			want: codes.ResourceExhausted,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			stream := &fakeReplayServerStream{ctx: context.Background(), in: tc.in}
			err := w.StreamingRecognize(stream)
			if status.Code(err) != tc.want {
				t.Fatalf("got code=%v (%v), want %v", status.Code(err), err, tc.want)
			}
		})
	}
}
