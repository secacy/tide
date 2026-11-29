package main

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"

	asrv1 "github.com/secacy/tide-artisan/proto/tide/asr/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// This fixture verifies rebuilding, not product failover. No protocol fields,
// result revisions, failures or readiness acknowledgements are synthesized.
type replayJob struct {
	Name         string `json:"name"`
	Seconds      int    `json:"seconds"`
	Pattern      []int  `json:"pattern"`
	RequestedCut int    `json:"requested_cut"`
	Base         int    `json:"base"`
	Realtime     bool   `json:"realtime"`
	Silence      bool   `json:"silence"`
	HoldFinal    bool   `json:"hold_final"`
	Busy         bool   `json:"busy"`
}
type replayPlan struct {
	Rounds int         `json:"rounds"`
	Jobs   []replayJob `json:"jobs"`
}
type replayChunk struct {
	Offset int `json:"offset"`
	Bytes  int `json:"bytes"`
}

// replayChunks retains original request boundaries. The first request may be
// clipped at a segment start, exactly as the old Worker split that request.
func replayChunks(total int, pattern []int, base int) ([]replayChunk, error) {
	if total <= 0 || total%2 != 0 || base < 0 || base >= total || base%640000 != 0 || len(pattern) == 0 {
		return nil, fmt.Errorf("invalid replay range")
	}
	for _, n := range pattern {
		if n <= 0 || n > 3200 || n%2 != 0 {
			return nil, fmt.Errorf("invalid chunk pattern")
		}
	}
	var chunks []replayChunk
	for off, i := 0, 0; off < total; i++ {
		end := min(total, off+pattern[i%len(pattern)])
		if end > base {
			chunks = append(chunks, replayChunk{max(off, base), end - max(off, base)})
		}
		off = end
	}
	return chunks, nil
}

type replayResponse struct {
	Segment  string `json:"segment"`
	Text     string `json:"text"`
	Final    bool   `json:"final"`
	End      uint64 `json:"end"`
	Origin   string `json:"origin"`
	Progress bool   `json:"progress"`
	AtNS     int64  `json:"at_ns"`
}
type replayWrite struct {
	replayChunk
	StartNS   int64  `json:"start_ns"`
	EndNS     int64  `json:"end_ns"`
	PlannedNS *int64 `json:"planned_ns,omitempty"`
}
type replayRecord struct {
	ID              string           `json:"id"`
	Worker          int              `json:"worker"`
	Base            int              `json:"base"`
	StartedAt       time.Time        `json:"started_at"`
	FinishedAt      time.Time        `json:"finished_at"`
	InputBytes      int              `json:"input_bytes"`
	InputSHA        string           `json:"input_sha256"`
	Writes          []replayWrite    `json:"writes"`
	Results         []replayResponse `json:"results"`
	Prefix          bool             `json:"prefix"`
	HoldFinal       bool             `json:"hold_final"`
	ExpectedResults int              `json:"expected_results"`
	Realtime        bool             `json:"realtime"`
	FastPrefix      int              `json:"fast_prefix"`
	HalfClosed      bool             `json:"half_closed"`
	Terminal        string           `json:"terminal"`
	Error           string           `json:"error,omitempty"`
}

// runReplayRPC uses one sender and one receiver; return joins the receiver.
// Prefix waits for a known reference output count, NOT proof of model progress.
// For silent prefixes there may be zero outputs; that limitation is archived.
func runReplayRPC(parent context.Context, client asrv1.ASRServiceClient, id string, worker int, pcm []byte, chunks []replayChunk, base, cut, expected int, realtime, hold bool, fastPrefix int, first chan<- struct{}) (replayRecord, error) {
	row := replayRecord{ID: id, Worker: worker, Base: base, Prefix: cut > 0, HoldFinal: hold, ExpectedResults: expected, Realtime: realtime, FastPrefix: fastPrefix, StartedAt: time.Now(), Results: []replayResponse{}, Writes: []replayWrite{}}
	ctx, cancel := context.WithTimeout(parent, 90*time.Second)
	defer cancel()
	stream, err := client.StreamingRecognize(ctx)
	if err != nil {
		return row, err
	}
	origin := time.Now()
	var mu sync.Mutex
	changed := make(chan struct{}, 1)
	done := make(chan struct{})
	var recvErr error
	go func() {
		defer close(done)
		for {
			r, e := stream.Recv()
			if e != nil {
				if e == io.EOF {
					row.Terminal = "EOF"
				} else {
					row.Terminal = status.Code(e).String()
				}
				recvErr = e
				return
			}
			got := replayResponse{Segment: r.SegmentId, Text: r.Text, Final: r.IsFinal, Progress: r.Progress != nil, AtNS: time.Since(origin).Nanoseconds()}
			if a := r.InputAnchor; a != nil {
				got.End = a.EndOffset
				got.Origin = a.Origin.String()
			}
			mu.Lock()
			row.Results = append(row.Results, got)
			n := len(row.Results)
			mu.Unlock()
			if first != nil {
				select {
				case first <- struct{}{}:
				default:
				}
			}
			select {
			case changed <- struct{}{}:
			default:
			}
			if hold && n >= expected {
				row.Terminal = "withheld_eof"
				return
			}
		}
	}()
	finish := func(e error) (replayRecord, error) {
		cancel()
		<-done
		row.FinishedAt = time.Now()
		if e != nil {
			row.Error = e.Error()
		}
		return row, e
	}
	var sent []byte
	var paceStart time.Time
	wait := func(at time.Time) error {
		timer := time.NewTimer(max(0, time.Until(at)))
		defer timer.Stop()
		select {
		case <-timer.C:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	for _, ch := range chunks {
		if cut > 0 && ch.Offset+ch.Bytes > cut {
			break
		}
		var planned *int64
		if realtime && ch.Offset >= fastPrefix {
			if paceStart.IsZero() {
				paceStart = time.Now()
			}
			at := paceStart.Add(time.Duration(ch.Offset-fastPrefix) * time.Second / 32000)
			if e := wait(at); e != nil {
				return finish(e)
			}
			ns := at.Sub(origin).Nanoseconds()
			planned = &ns
		}
		start := time.Since(origin).Nanoseconds()
		e := stream.Send(&asrv1.StreamingRecognizeRequest{Data: pcm[ch.Offset : ch.Offset+ch.Bytes]})
		if e != nil {
			return finish(e)
		}
		row.Writes = append(row.Writes, replayWrite{ch, start, time.Since(origin).Nanoseconds(), planned})
		sent = append(sent, pcm[ch.Offset:ch.Offset+ch.Bytes]...)
	}
	row.InputBytes = len(sent)
	row.InputSHA = fmt.Sprintf("%x", sha256.Sum256(sent))
	if cut > 0 {
		for {
			mu.Lock()
			n := len(row.Results)
			mu.Unlock()
			if n >= expected {
				break
			}
			select {
			case <-changed:
			case <-done:
				return finish(fmt.Errorf("prefix ended before reference frontier: %v", recvErr))
			case <-ctx.Done():
				return finish(ctx.Err())
			}
		}
		return finish(nil)
	}
	if realtime && !paceStart.IsZero() {
		if e := wait(paceStart.Add(time.Duration(len(pcm)-fastPrefix) * time.Second / 32000)); e != nil {
			return finish(e)
		}
	}
	if e := stream.CloseSend(); e != nil {
		return finish(e)
	}
	row.HalfClosed = true
	<-done
	row.FinishedAt = time.Now()
	cancel()
	if recvErr != io.EOF {
		row.Error = fmt.Sprintf("unexpected terminal: %v", recvErr)
		return row, fmt.Errorf("%s", row.Error)
	}
	return row, nil
}

// waitReplayIdle observes actual executor state, not a fixed release sleep.
func waitReplayIdle(url, path string) error {
	deadline := time.Now().Add(8 * time.Second)
	client := &http.Client{Timeout: time.Second}
	for {
		response, err := client.Get(url)
		if err == nil {
			data, e := io.ReadAll(io.LimitReader(response.Body, 1<<20))
			response.Body.Close()
			if e == nil && response.StatusCode == 200 {
				zero := true
				for _, name := range []string{"sessions", "queued_commands", "running_commands", "retained_sample_bytes"} {
					v, ok := loadMetric(data, "tide_asr_executor_"+name)
					zero = zero && ok && v == 0
				}
				if zero {
					return os.WriteFile(path, data, 0600)
				}
			}
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("executor did not return to idle")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestRealSegmentReplayContract(t *testing.T) {
	out := os.Getenv("TIDE_REPLAY_CONTRACT_OUTPUT")
	if out == "" {
		t.Skip("explicit real replay contract probe only")
	}
	raw, e := os.ReadFile(os.Getenv("TIDE_REPLAY_CONTRACT_PLAN"))
	if e != nil {
		t.Fatal(e)
	}
	var plan replayPlan
	if e = json.Unmarshal(raw, &plan); e != nil {
		t.Fatal(e)
	}
	if plan.Rounds != 2 || len(plan.Jobs) != 8 {
		t.Fatal("unexpected bounded contract plan")
	}
	base, e := os.ReadFile(os.Getenv("TIDE_SOAK_PCM"))
	if e != nil || len(base) != 640000 {
		t.Fatal("pinned 20-second input required")
	}
	if e = os.Mkdir(out, 0700); e != nil {
		t.Fatal(e)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	var processes []*realWorkerProcess
	var clients []asrv1.ASRServiceClient
	var urls []string
	var meta []map[string]any
	for i := 0; i < 2; i++ {
		dir := filepath.Join(out, fmt.Sprintf("worker-%02d", i))
		if e = os.Mkdir(dir, 0700); e != nil {
			t.Fatal(e)
		}
		p := startRealWorkerProcess(t, os.Getenv("TIDE_SHERPA_WORKER_BIN"), os.Getenv("TIDE_SHERPA_MODEL_DIR"), dir, "-model-lifecycle=shared", "-max-sessions=2", "-threads=2", "-fuse-accept-ready=false", "-max-audio-bytes=3840000", "-segment-audio-bytes=640000", "-result-input-anchors", "-metrics-listen=127.0.0.1:0")
		processes = append(processes, p)
		urls = append(urls, sharedMetricsURL(t, dir))
		conn, err := grpc.NewClient("passthrough:///"+p.address, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		clients = append(clients, asrv1.NewASRServiceClient(conn))
		meta = append(meta, map[string]any{"worker": i, "pid": p.cmd.Process.Pid, "address": p.address})
	}
	writeGatewayJSON(t, filepath.Join(out, "workers.json"), meta)
	for round := 0; round < plan.Rounds; round++ {
		a, b := round, 1-round
		for _, job := range plan.Jobs {
			t.Logf("round %d %s", round, job.Name)
			if job.Seconds < 1 || job.Seconds > 42 {
				t.Fatal("invalid finite duration")
			}
			pcm := soakPCM(base, job.Seconds)
			if job.Name == "short-tail" {
				pcm = pcm[:233600]
			}
			if job.Name == "silence" {
				pcm = make([]byte, 169600)
			}
			chunks, err := replayChunks(len(pcm), job.Pattern, 0)
			if err != nil {
				t.Fatal(err)
			}
			id := fmt.Sprintf("r%d-%s", round, job.Name)
			run := func(suffix string, w int, data []byte, cs []replayChunk, start, cut, n int, rt, hold bool, fast int) replayRecord {
				row, err := runReplayRPC(ctx, clients[w], id+"-"+suffix, w, data, cs, start, cut, n, rt, hold, fast, nil)
				writeGatewayJSON(t, filepath.Join(out, row.ID+".json"), row)
				if err != nil {
					t.Fatal(err)
				}
				return row
			}
			reference := run("reference", a, pcm, chunks, 0, 0, 0, false, false, 0)
			cut := 0
			for _, ch := range chunks {
				end := ch.Offset + ch.Bytes
				if end <= job.RequestedCut {
					cut = end
				}
			}
			if cut <= job.Base {
				t.Fatal("cut does not follow replay start")
			}
			expected := 0
			for _, r := range reference.Results {
				if int(r.End) <= cut && (r.Origin != "INPUT_END" || job.HoldFinal) {
					expected++
				}
			}
			prefix := run("prefix", a, pcm, chunks, 0, cut, expected, job.Realtime, job.HoldFinal, 0)
			_ = prefix
			if err := waitReplayIdle(urls[a], filepath.Join(out, id+"-source-idle.prom")); err != nil {
				t.Fatal(err)
			}
			var healthy <-chan replayRecord
			if job.Busy {
				healthyPCM := soakPCM(append(append([]byte{}, base[32000:]...), base[:32000]...), 40)
				hchunks, _ := replayChunks(len(healthyPCM), []int{3200}, 0)
				run("healthy-reference", a, healthyPCM, hchunks, 0, 0, 0, false, false, 0)
				ready := make(chan struct{}, 1)
				done := make(chan replayRecord, 1)
				healthy = done
				go func() {
					row, err := runReplayRPC(ctx, clients[b], id+"-healthy", b, healthyPCM, hchunks, 0, 0, 0, true, false, 0, ready)
					if err != nil {
						row.Error = err.Error()
					}
					done <- row
				}()
				select {
				case <-ready:
				case row := <-done:
					writeGatewayJSON(t, filepath.Join(out, row.ID+".json"), row)
					t.Fatalf("healthy stream ended before overlap: %s", row.Error)
				case <-time.After(10 * time.Second):
					t.Fatal("healthy stream did not produce a first response")
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
			}
			rebuilt, err := replayChunks(len(pcm), job.Pattern, job.Base)
			if err != nil {
				t.Fatal(err)
			}
			run("rebuilt", b, pcm, rebuilt, job.Base, 0, 0, job.Realtime, false, cut)
			if healthy != nil {
				row := <-healthy
				writeGatewayJSON(t, filepath.Join(out, row.ID+".json"), row)
				if row.Error != "" {
					t.Fatal(row.Error)
				}
			}
			for w, url := range urls {
				if err := waitReplayIdle(url, filepath.Join(out, id+"-idle-"+strconv.Itoa(w)+".prom")); err != nil {
					t.Fatal(err)
				}
			}
		}
	}
	for _, p := range processes {
		p.stop(t)
	}
	writeGatewayJSON(t, filepath.Join(out, "completion.json"), map[string]any{"rounds": plan.Rounds, "jobs": len(plan.Jobs), "workers_exited": 2})
}

func TestReplayChunksPreserveSegmentSplit(t *testing.T) {
	chunks, err := replayChunks(1344000, []int{2400, 3200}, 640000)
	if err != nil {
		t.Fatal(err)
	}
	if chunks[0].Offset != 640000 || chunks[0].Bytes != 800 {
		t.Fatalf("lost original split: %+v", chunks[0])
	}
	total := 0
	for _, ch := range chunks {
		if ch.Offset != 640000+total {
			t.Fatal("gap")
		}
		total += ch.Bytes
	}
	if total != 704000 {
		t.Fatal(total)
	}
	for _, pattern := range [][]int{nil, {0}, {3}, {3202}} {
		if _, err := replayChunks(640000, pattern, 0); err == nil {
			t.Fatal("invalid pattern accepted")
		}
	}
	if _, err := replayChunks(640000, []int{3200}, 100); err == nil {
		t.Fatal("non-segment base accepted")
	}
}
