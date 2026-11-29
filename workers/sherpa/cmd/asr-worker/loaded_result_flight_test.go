package main

import (
	"encoding/json"
	"github.com/secacy/tide-artisan/internal/wsprotocol"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func loadedHealthyRealtime(phase string, variant int, realtime bool) bool {
	return realtime && (phase != "formal" || variant != 0 && variant != 6)
}
func TestLoadedResultFlightUsesFirstWriteAndActualReceive(t *testing.T) {
	epoch := time.Now()
	r := &pacingRecorder{epoch: epoch, records: []pacingRecord{{Kind: "client.audio_write", Offset: 0, Bytes: 3200, StartNS: 10}, {Kind: "client.audio_write", Offset: 0, Bytes: 3200, StartNS: 90_000_000}}}
	m := wsprotocol.SequencedResultMessage{Seq: 75, SegmentID: "1", InputAnchor: &wsprotocol.ResultInputAnchor{EndOffset: 3200, Origin: wsprotocol.InputOriginAudioChunk}}
	if resultTrigger("formal-01", m, epoch.Add(100*time.Millisecond+10*time.Nanosecond), r) != nil {
		t.Fatal("threshold or callback used")
	}
	info := resultTrigger("formal-01", m, epoch.Add(150*time.Millisecond), r)
	if info == nil || info["lag_ns"] != int64(149999990) {
		t.Fatal(info)
	}
	r.records[0].Failed = true
	if resultTrigger("x", m, epoch.Add(time.Second), r) != nil {
		t.Fatal("failed first write replaced")
	}
	r.records[0].Failed = false
	m.IsFinal = true
	if resultTrigger("x", m, epoch.Add(time.Second), r) != nil {
		t.Fatal("final trigger")
	}
	m.IsFinal = false
	m.InputAnchor.Origin = wsprotocol.InputOriginSegmentEnd
	if resultTrigger("x", m, epoch.Add(time.Second), r) != nil {
		t.Fatal("segment trigger")
	}

	for _, tc := range []struct {
		phase          string
		variant        int
		realtime, want bool
	}{
		{"normal-long", 0, true, true}, {"normal-mixed", 6, true, true}, {"formal", 0, true, false}, {"formal", 6, true, false}, {"formal", 1, true, true}, {"probe", 1, false, false}, {"normal-long", 1, false, false},
	} {
		if got := loadedHealthyRealtime(tc.phase, tc.variant, tc.realtime); got != tc.want {
			t.Fatal(tc, got)
		}
	}

}
func TestLoadedFlightsHaveIndependentBudgetsAndSerializeSnapshots(t *testing.T) {
	out := t.TempDir()
	epoch := time.Now()
	d := newLoadedPacingBudget(t, out, epoch, 16384)
	d.enableResults(t)
	if d.flight.writeMu == nil || d.flight.writeMu != d.resultFlight.writeMu {
		t.Fatal("WriteTo not serialized")
	}
	d.flight.capture(map[string]any{"case": "pacing", "offset": uint64(0)})
	r := &pacingRecorder{epoch: epoch, records: []pacingRecord{{Kind: "client.audio_write", Bytes: 3200, StartNS: 0}}}
	m := wsprotocol.SequencedResultMessage{Seq: 1, SegmentID: "1", InputAnchor: &wsprotocol.ResultInputAnchor{EndOffset: 3200, Origin: wsprotocol.InputOriginAudioChunk}}
	d.resultReceived("unmatched", m, epoch.Add(time.Second), nil)
	if d.resultMissingWrites.Load() != 1 {
		t.Fatal("missing write evidence hidden")
	}
	d.resultReceived("healthy", m, epoch.Add(150*time.Millisecond), r)
	d.resultReceived("later", m, epoch.Add(time.Second), r)
	d.close(t)
	for _, dir := range []string{out, filepath.Join(out, "result-anomaly")} {
		data, err := os.ReadFile(filepath.Join(dir, "anomaly.json"))
		if err != nil {
			t.Fatal(err)
		}
		var info map[string]any
		if err := json.Unmarshal(data, &info); err != nil || info["error"] != "" {
			t.Fatal(string(data), err)
		}
		if dir != out && (info["case"] != "healthy" || info["trigger_kind"] != "healthy_partial") {
			t.Fatal(info)
		}
	}
}
