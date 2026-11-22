package native

import (
	"context"
	"errors"
	"os"
	"reflect"
	"testing"

	"github.com/secacy/tide-artisan/internal/realasr"
)

// TestRealResidentIsolation explicitly checks actual model reuse and fresh state.
func TestRealResidentIsolation(t *testing.T) {
	dir := os.Getenv("TIDE_SHERPA_MODEL_DIR")
	if dir == "" {
		t.Skip("set TIDE_SHERPA_MODEL_DIR")
	}
	model, err := NewResidentModel(context.Background(), Config{ModelDir: dir, Threads: 2})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := model.Close(); err != nil {
			t.Error(err)
		}
	}()
	factory, err := NewSegmentedFactory(Config{ModelDir: dir, Threads: 2})
	if err != nil {
		t.Fatal(err)
	}
	recognize := func(e realasr.SegmentedEngine, samples []float32) []string {
		t.Helper()
		result := []string{}
		drain := func() {
			for {
				ready, err := e.Ready()
				if err != nil {
					t.Fatal(err)
				}
				if !ready {
					break
				}
				if err := e.Decode(); err != nil {
					t.Fatal(err)
				}
				text, err := e.Result()
				if err != nil {
					t.Fatal(err)
				}
				result = append(result, text)
			}
		}
		for pos := 0; pos < len(samples); pos += 1600 {
			if err := e.Accept(samples[pos:min(pos+1600, len(samples))]); err != nil {
				t.Fatal(err)
			}
			drain()
		}
		if err := e.Finish(); err != nil {
			t.Fatal(err)
		}
		drain()
		return result
	}
	// Speech, silence, different speech, and repeated speech reveal cross-stream state.
	for _, name := range []string{"0", "silence", "1", "0"} {
		samples, _, err := multiInput(dir, name)
		if err != nil {
			t.Fatal(err)
		}
		reference, err := factory(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		expected := func() []string { defer reference.Close(); return recognize(reference, samples) }()
		stream, err := model.OpenStream(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		func() {
			defer stream.Close()
			if actual := recognize(stream, samples); !reflect.DeepEqual(actual, expected) {
				t.Fatalf("%s snapshots differ", name)
			}
			stream.ReleaseSegment()
			if _, err := model.OpenStream(context.Background()); !errors.Is(err, ErrResidentBusy) {
				t.Fatal("segment release returned session reservation", err)
			}
			if err := stream.StartSegment(); err != nil {
				t.Fatal(err)
			}
			if actual := recognize(stream, samples); !reflect.DeepEqual(actual, expected) {
				t.Fatal("new segment inherited state")
			}
		}()
	}
	ctx, cancel := context.WithCancel(context.Background())
	stream, err := model.OpenStream(ctx)
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	if err := stream.Accept(make([]float32, 1600)); err != nil {
		stream.Close()
		cancel()
		t.Fatal(err)
	}
	cancel()
	if err := stream.Decode(); !errors.Is(err, context.Canceled) {
		stream.Close()
		t.Fatal(err)
	}
	stream.Close()
	next, err := model.OpenStream(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer next.Close()
	if actual := recognize(next, make([]float32, 32000)); len(actual) == 0 {
		t.Fatal("missing silent decode")
	} else {
		for _, text := range actual {
			if text != "" {
				t.Fatal("cancel polluted next stream")
			}
		}
	}
}
