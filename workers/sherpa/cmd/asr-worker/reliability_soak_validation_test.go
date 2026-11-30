package main

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"io"
	"testing"
	"time"

	asrv1 "github.com/secacy/tide-artisan/proto/tide/asr/v1"
)

func TestReliabilityPCMMatchesBoundariesAndPartitions(t *testing.T) {
	base := make([]byte, soakSegment)
	for i := range base {
		base[i] = byte(i%251 + 1)
	}
	for variant := 0; variant < 10; variant++ {
		silent := 0
		for segment := 0; segment < 90; segment++ {
			if reliabilitySilence(segment, variant) {
				silent++
			}
		}
		if silent != 18 {
			t.Fatal("silent segment count", variant, silent)
		}
		for _, start := range []int{0, soakSegment - 127, 9*soakSegment - 127, 12*soakSegment - 127, 15*soakSegment - 127} {
			r := &reliabilityPCM{base: base, variant: variant, pos: start, total: 16 * soakSegment, digest: sha256.New()}
			out := make([]byte, 1023)
			if n, err := io.ReadFull(r, out); n != len(out) || err != nil {
				t.Fatal(n, err)
			}
			for i, v := range out {
				pos := start + i
				want := byte(0)
				if !reliabilitySilence(pos/soakSegment, variant) {
					want = base[(pos+variant*32000)%soakSegment]
				}
				if v != want {
					t.Fatal("partition/sample mismatch", variant, pos)
				}
			}
		}
	}
	a := &reliabilityPCM{base: base, variant: 4, total: 16 * soakSegment, digest: sha256.New()}
	b := &reliabilityPCM{base: base, variant: 4, total: a.total, digest: sha256.New()}
	if _, err := io.CopyBuffer(io.Discard, a, make([]byte, 3200)); err != nil {
		t.Fatal(err)
	}
	if _, err := io.CopyBuffer(io.Discard, b, make([]byte, 12345)); err != nil {
		t.Fatal(err)
	}
	if a.pos != a.total || !bytes.Equal(a.digest.Sum(nil), b.digest.Sum(nil)) {
		t.Fatal("read partition changed input digest")
	}
}

type soakFakeStream struct {
	asrv1.ASRService_StreamingRecognizeClient
	next    *asrv1.StreamingRecognizeResponse
	sendErr error
}

func (s *soakFakeStream) Send(*asrv1.StreamingRecognizeRequest) error      { return s.sendErr }
func (s *soakFakeStream) Recv() (*asrv1.StreamingRecognizeResponse, error) { return s.next, nil }
func TestReliabilitySoakRPCKeepsBoundedFenceEvidence(t *testing.T) {
	record := &soakRPC{pending: map[uint64]time.Time{}, digest: sha256.New()}
	log := &soakRPCs{epoch: time.Now(), records: []*soakRPC{record}}
	peer := &soakFakeStream{}
	s := &soakObservedStream{ASRService_StreamingRecognizeClient: peer, log: log, r: record}
	if err := s.Send(&asrv1.StreamingRecognizeRequest{Start: &asrv1.ReplayStart{BaseOffset: 640000}}); err != nil {
		t.Fatal(err)
	}
	if err := s.Send(&asrv1.StreamingRecognizeRequest{Data: []byte{1, 0}}); err != nil {
		t.Fatal(err)
	}
	if err := s.Send(&asrv1.StreamingRecognizeRequest{Fence: &asrv1.ReplayFence{Id: 1, EndOffset: 640002}}); err != nil {
		t.Fatal(err)
	}
	peer.next = &asrv1.StreamingRecognizeResponse{FenceAck: &asrv1.ReplayFence{Id: 1, EndOffset: 640002}}
	if _, err := s.Recv(); err != nil {
		t.Fatal(err)
	}
	rows, dropped := log.snapshot(true)
	if dropped != 0 || rows[0].Bytes != 2 || rows[0].Base != 640000 || rows[0].FenceSent != 1 || rows[0].FenceCount != 1 || rows[0].PendingFences != 0 || len(rows[0].FenceWaits) != 1 {
		t.Fatal(rows, dropped)
	}
	rows[0].FenceWaits[0] = 999
	if current, _ := log.snapshot(true); current[0].FenceWaits[0] == 999 {
		t.Fatal("mutable fence snapshot")
	}
	peer.sendErr = errors.New("send failure")
	if s.Send(&asrv1.StreamingRecognizeRequest{Data: []byte{2, 0}}) == nil {
		t.Fatal("transport failure lost")
	}
	if rows, _ := log.snapshot(false); rows[0].Bytes != 2 || len(rows[0].FenceWaits) != 0 {
		t.Fatal(rows)
	}
	record.FenceWaits = make([]float64, 8192)
	record.pending[2] = time.Now()
	peer.next = &asrv1.StreamingRecognizeResponse{FenceAck: &asrv1.ReplayFence{Id: 2}}
	if _, err := s.Recv(); err != nil {
		t.Fatal("observer changed RPC", err)
	}
	if rows, dropped := log.snapshot(true); len(rows[0].FenceWaits) != 8192 || dropped != 1 {
		t.Fatal(len(rows[0].FenceWaits), dropped)
	}
}

func TestReliabilitySoakResourceEvidenceGate(t *testing.T) {
	valid := func() soakSample {
		row := soakSample{BeginNS: 1_000_000_000, EndNS: 1_050_000_000, WallNS: 2_000_000_000, State: soakStatus{Trace: &evaluationObservation{}}, RSS: make([]int64, 6)}
		for _, target := range []string{"driver", "gateway", "worker-00", "worker-01", "worker-02", "worker-03", "worker-04", "worker-05"} {
			row.Scrapes = append(row.Scrapes, soakScrape{Target: target, BeginNS: row.BeginNS, EndNS: row.EndNS, Data: "process_resident_memory_bytes 1024\nprocess_cpu_seconds_total 1\n"})
		}
		return row
	}
	if reason := soakEvidenceError(valid(), 0, 1_000_000_000); reason != "" {
		t.Fatal(reason)
	}
	for _, change := range []func(*soakSample){func(r *soakSample) { r.EndNS += 300_000_000 }, func(r *soakSample) { r.WallNS += 200_000_000 }, func(r *soakSample) { r.State.Trace.Dropped = 1 }, func(r *soakSample) { r.Scrapes[0].Data = "" }, func(r *soakSample) {
		r.Scrapes[0].Data = "process_resident_memory_bytes NaN\nprocess_cpu_seconds_total 1\n"
	}, func(r *soakSample) { r.RSS[0] = -1 }, func(r *soakSample) { r.Scrapes[0].Target = "unknown" }} {
		row := valid()
		change(&row)
		if soakEvidenceError(row, 0, 1_000_000_000) == "" {
			t.Fatal("invalid evidence accepted", row)
		}
	}
}
