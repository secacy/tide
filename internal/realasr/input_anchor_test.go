package realasr

import (
	"context"
	"errors"
	"reflect"
	"testing"

	asrv1 "github.com/secacy/tide-artisan/proto/tide/asr/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type expectedInputAnchor struct {
	offset uint64
	origin asrv1.ResultInputAnchor_Origin
	final  bool
}

// assertInputAnchors checks every emitted result, including empty final and
// flush-time partials. Input anchors never masquerade as AudioProgress.
func assertInputAnchors(t *testing.T, responses []*asrv1.StreamingRecognizeResponse, expected []expectedInputAnchor) {
	t.Helper()
	if len(responses) != len(expected) {
		t.Fatalf("got %d responses, want %d", len(responses), len(expected))
	}
	for i, response := range responses {
		anchor := response.InputAnchor
		if anchor == nil || anchor.EndOffset != expected[i].offset || anchor.Origin != expected[i].origin ||
			response.IsFinal != expected[i].final || response.Progress != nil {
			t.Fatalf("result %d: %v, want %+v", i, response, expected[i])
		}
		if i > 0 && anchor == responses[i-1].InputAnchor {
			t.Fatal("mutable anchor shared between results")
		}
	}
}

func TestInputAnchorsSingleInputAndTail(t *testing.T) {
	e := newWorkerTestEngine("first", "second", "tail")
	w := newWorkerTestWorker(t, Config{EmitInputAnchors: true}, func(context.Context) (Engine, error) { return e, nil })
	stream := &workerTestStream{ctx: context.Background(), requests: workerTestRequests(make([]byte, 4), nil, make([]byte, 6))}
	var originals []*asrv1.ResultInputAnchor
	stream.onSend = func(response *asrv1.StreamingRecognizeResponse) error {
		originals = append(originals, response.InputAnchor)
		return nil
	}
	if err := w.StreamingRecognize(stream); err != nil {
		t.Fatal(err)
	}
	assertInputAnchors(t, stream.responses, []expectedInputAnchor{
		{4, asrv1.ResultInputAnchor_AUDIO_CHUNK, false},
		{10, asrv1.ResultInputAnchor_AUDIO_CHUNK, false},
		{10, asrv1.ResultInputAnchor_INPUT_END, false},
		{10, asrv1.ResultInputAnchor_INPUT_END, true},
	})
	// The stream fixture clones messages; inspect original pointers as well.
	if len(originals) != 4 || originals[0].EndOffset != 4 || originals[0].Origin != asrv1.ResultInputAnchor_AUDIO_CHUNK {
		t.Fatal("later input changed an earlier anchor", originals)
	}
	for i := 1; i < len(originals); i++ {
		if originals[i] == originals[i-1] {
			t.Fatal("emitted results share mutable anchor storage")
		}
	}
	assertWorkerTestCleaned(t, w, e)
}

func TestInputAnchorsMultipleDecodesAndDedup(t *testing.T) {
	e := newWorkerTestEngine("a", "b", "b", "b")
	e.stepsPerAccept = 2
	e.tailSteps = 0
	w := newWorkerTestWorker(t, Config{EmitInputAnchors: true}, func(context.Context) (Engine, error) { return e, nil })
	stream := &workerTestStream{ctx: context.Background(), requests: workerTestRequests(make([]byte, 2), make([]byte, 4))}
	if err := w.StreamingRecognize(stream); err != nil {
		t.Fatal(err)
	}
	assertInputAnchors(t, stream.responses, []expectedInputAnchor{
		{2, asrv1.ResultInputAnchor_AUDIO_CHUNK, false},
		{2, asrv1.ResultInputAnchor_AUDIO_CHUNK, false},
		{6, asrv1.ResultInputAnchor_INPUT_END, true},
	})
}

func TestInputAnchorsSilenceAndDisabled(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		e := newWorkerTestEngine("")
		w := newWorkerTestWorker(t, Config{EmitInputAnchors: enabled}, func(context.Context) (Engine, error) { return e, nil })
		stream := &workerTestStream{ctx: context.Background(), requests: workerTestRequests(make([]byte, 4))}
		if err := w.StreamingRecognize(stream); err != nil {
			t.Fatal(err)
		}
		if len(stream.responses) != 1 || !stream.responses[0].IsFinal || stream.responses[0].Text != "" {
			t.Fatal(stream.responses)
		}
		if enabled {
			assertInputAnchors(t, stream.responses, []expectedInputAnchor{{4, asrv1.ResultInputAnchor_INPUT_END, true}})
		} else if stream.responses[0].InputAnchor != nil {
			t.Fatal("default emitted an input anchor")
		}
	}
}

func TestInputAnchorsSegmentBoundaries(t *testing.T) {
	for _, tc := range []struct {
		name     string
		chunks   [][]byte
		expected []expectedInputAnchor
	}{
		{"within_request", [][]byte{make([]byte, 10)}, []expectedInputAnchor{
			{4, asrv1.ResultInputAnchor_AUDIO_CHUNK, false}, {4, asrv1.ResultInputAnchor_SEGMENT_END, false}, {4, asrv1.ResultInputAnchor_SEGMENT_END, true},
			{8, asrv1.ResultInputAnchor_AUDIO_CHUNK, false}, {8, asrv1.ResultInputAnchor_SEGMENT_END, false}, {8, asrv1.ResultInputAnchor_SEGMENT_END, true},
			{10, asrv1.ResultInputAnchor_AUDIO_CHUNK, false}, {10, asrv1.ResultInputAnchor_INPUT_END, false}, {10, asrv1.ResultInputAnchor_INPUT_END, true},
		}},
		{"cross_requests_exact_eof", [][]byte{make([]byte, 2), make([]byte, 6), nil}, []expectedInputAnchor{
			{2, asrv1.ResultInputAnchor_AUDIO_CHUNK, false},
			{4, asrv1.ResultInputAnchor_SEGMENT_END, false}, {4, asrv1.ResultInputAnchor_SEGMENT_END, true},
			{8, asrv1.ResultInputAnchor_AUDIO_CHUNK, false}, {8, asrv1.ResultInputAnchor_SEGMENT_END, false}, {8, asrv1.ResultInputAnchor_SEGMENT_END, true},
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newSegmentedTestEngine(false)
			w, err := NewSegmented(Config{EmitInputAnchors: true}, 4, func(context.Context) (SegmentedEngine, error) { return e, nil })
			if err != nil {
				t.Fatal(err)
			}
			stream := &workerTestStream{ctx: context.Background(), requests: workerTestRequests(tc.chunks...)}
			if err := w.StreamingRecognize(stream); err != nil {
				t.Fatal(err)
			}
			assertInputAnchors(t, stream.responses, tc.expected)
			var finals []string
			for _, response := range stream.responses {
				if response.IsFinal {
					finals = append(finals, response.SegmentId)
				}
			}
			want := []string{"1", "2"}
			if tc.name == "within_request" {
				want = append(want, "3")
			}
			if !reflect.DeepEqual(finals, want) {
				t.Fatalf("boundary EOF duplicated/created final: %v", finals)
			}
		})
	}
}

func TestInputAnchorsFailedAcceptAndCancellation(t *testing.T) {
	for _, canceled := range []bool{false, true} {
		ctx, cancel := context.WithCancel(context.Background())
		e := newWorkerTestEngine("accepted")
		accepts := 0
		e.hook = func(name string) error {
			if name == "accept" {
				accepts++
				if accepts == 2 {
					if canceled {
						cancel()
						return nil
					}
					return errors.New("controlled Accept failure")
				}
			}
			return nil
		}
		w := newWorkerTestWorker(t, Config{EmitInputAnchors: true}, func(context.Context) (Engine, error) { return e, nil })
		stream := &workerTestStream{ctx: ctx, requests: workerTestRequests(make([]byte, 2), make([]byte, 4))}
		err := w.StreamingRecognize(stream)
		cancel()
		want := codes.Internal
		if canceled {
			want = codes.Canceled
		}
		if status.Code(err) != want {
			t.Fatalf("got %v, want %v", err, want)
		}
		assertInputAnchors(t, stream.responses, []expectedInputAnchor{{2, asrv1.ResultInputAnchor_AUDIO_CHUNK, false}})
		assertWorkerTestCleaned(t, w, e)
	}
}
