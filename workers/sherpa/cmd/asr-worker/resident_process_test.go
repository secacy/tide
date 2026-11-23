package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	asrv1 "github.com/secacy/tide-artisan/proto/tide/asr/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// TestRealResidentProcess checks the public process entry and startup rollback.
// Explicit model/bin variables keep native loads out of ordinary regression.
func TestRealResidentProcess(t *testing.T) {
	bin, dir := os.Getenv("TIDE_SHERPA_WORKER_BIN"), os.Getenv("TIDE_SHERPA_MODEL_DIR")
	if bin == "" || dir == "" {
		t.Skip("set real model and Worker binary")
	}
	for _, failure := range [][]string{{"-listen=bad::address"}, {"-metrics-listen=bad::address"}} {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		command := exec.CommandContext(ctx, bin, append([]string{"-model-dir=" + dir, "-model-lifecycle=resident", "-listen=127.0.0.1:0"}, failure...)...)
		log, err := command.CombinedOutput()
		cancel()
		if err == nil {
			t.Fatal("invalid startup succeeded")
		}
		kinds := residentLogEvents(t, log)
		if len(kinds["model_created"]) != 1 || len(kinds["model_closed"]) != 1 || len(kinds["listening"]) != 0 {
			t.Fatalf("startup failed without model rollback: %s", log)
		}
	}
	out := t.TempDir()
	process := startRealWorkerProcess(t, bin, dir, out, "-model-lifecycle=resident", "-result-input-anchors")
	conn, err := grpc.NewClient("passthrough:///"+process.address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	client := asrv1.NewASRServiceClient(conn)
	for i := 0; i < 2; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		stream, err := client.StreamingRecognize(ctx)
		if err != nil {
			cancel()
			t.Fatal(err)
		}
		// Offline short silence exercises the real RPC lifecycle without a capacity claim.
		for j := 0; j < 10; j++ {
			if err := stream.Send(&asrv1.StreamingRecognizeRequest{Data: make([]byte, 3200)}); err != nil {
				cancel()
				t.Fatal(err)
			}
		}
		if err := stream.CloseSend(); err != nil {
			cancel()
			t.Fatal(err)
		}
		finals := 0
		for {
			result, err := stream.Recv()
			if err == io.EOF {
				break
			}
			if err != nil {
				cancel()
				t.Fatal(err)
			}
			if result.Text != "" {
				cancel()
				t.Fatal("silent stream inherited text")
			}
			if result.IsFinal {
				finals++
				if result.InputAnchor == nil || result.InputAnchor.EndOffset != 32000 ||
					result.InputAnchor.Origin != asrv1.ResultInputAnchor_INPUT_END || result.Progress != nil {
					cancel()
					t.Fatalf("incorrect resident input anchor: %v", result)
				}
			}
		}
		cancel()
		if finals != 1 {
			t.Fatal(finals)
		}
	}
	process.stop(t)
	log, err := os.ReadFile(filepath.Join(out, "server.log"))
	if err != nil {
		t.Fatal(err)
	}
	kinds := residentLogEvents(t, log)
	if len(kinds["model_created"]) != 1 || len(kinds["model_closed"]) != 1 ||
		len(kinds["stream_created"]) != 2 || len(kinds["stream_closed"]) != 2 ||
		len(kinds["listening"]) != 1 || kinds["listening"][0]["model_loaded"] != true {
		t.Fatalf("unexpected resident process events: %s", log)
	}
}

func residentLogEvents(t *testing.T, raw []byte) map[string][]map[string]any {
	t.Helper()
	kinds := make(map[string][]map[string]any)
	for _, line := range bytes.Split(raw, []byte{'\n'}) {
		var event map[string]any
		if json.Unmarshal(line, &event) == nil {
			if kind, ok := event["msg"].(string); ok {
				kinds[kind] = append(kinds[kind], event)
			}
		}
	}
	return kinds
}
