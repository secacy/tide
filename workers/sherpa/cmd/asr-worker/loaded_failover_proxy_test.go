package main

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"time"

	"github.com/coder/websocket"
	"github.com/secacy/tide-artisan/internal/wsprotocol"
	"golang.org/x/sync/errgroup"
)

type loadedProxyData struct {
	ResumeGateBeginNS int64          `json:"resume_gate_begin_ns"`
	ResumeGateEndNS   int64          `json:"resume_gate_end_ns"`
	ResumeGateError   string         `json:"resume_gate_error,omitempty"`
	ReleaseBeginNS    int64          `json:"release_begin_ns"`
	ReleaseEndNS      int64          `json:"release_end_ns"`
	ReleaseError      bool           `json:"release_error"`
	InitialGeneration uint64         `json:"initial_generation"`
	ResumeGeneration  uint64         `json:"resume_generation"`
	ReadyWriteBeginNS int64          `json:"ready_write_begin_ns"`
	ReadyWriteEndNS   int64          `json:"ready_write_end_ns"`
	WitnessNS         int64          `json:"witness_ns"`
	PermitNS          int64          `json:"permit_ns"`
	AppliedSeq        uint64         `json:"applied_seq"`
	WitnessKind       string         `json:"witness_kind"`
	Dropped           int            `json:"dropped"`
	Events            []overlapEvent `json:"events"`
	CutNS             int64          `json:"cut_ns"`
	ReadyNS           int64          `json:"ready_ns"`
	Refused           int            `json:"refused"`
	Connections       int            `json:"connections"`
	SameIdentity      bool           `json:"same_identity"`
}
type loadedProxy struct {
	evaluationResume bool // Immutable before the first client connects.
	cutOffset        uint64
	resumeRelease    chan struct{}
	resumeOnce       sync.Once
	epoch            time.Time
	controlled       bool
	permit           chan struct{}
	permitOnce       sync.Once
	mu               sync.Mutex
	data             loadedProxyData
	until            time.Time
	identity         string
	server           *httptest.Server
	cancel           context.CancelFunc
	wg               sync.WaitGroup
}

func newLoadedProxy(parent context.Context, target string, epoch time.Time, trigger chan<- struct{}) *loadedProxy {
	ctx, cancel := context.WithCancel(parent)
	p := &loadedProxy{cancel: cancel, epoch: epoch, cutOffset: 256000}
	p.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p.wg.Add(1)
		defer p.wg.Done()
		p.mu.Lock()
		waiting := p.controlled && p.data.CutNS > 0
		p.mu.Unlock()
		if waiting {
			p.mu.Lock()
			p.eventLocked("handshake_wait", epoch)
			p.mu.Unlock()
			select {
			case <-p.permit:
			case <-ctx.Done():
				return
			case <-r.Context().Done():
				return
			}
		}
		p.mu.Lock()
		if !p.controlled && time.Now().Before(p.until) {
			p.data.Refused++
			p.eventLocked("refused", epoch)
			p.mu.Unlock()
			http.Error(w, "injected outage", 503)
			return
		}
		p.data.Connections++
		connectionNumber := p.data.Connections
		p.eventLocked("connection", epoch)
		p.mu.Unlock()
		front, e := websocket.Accept(w, r, nil)
		if e != nil {
			return
		}
		defer front.CloseNow()
		back, _, e := websocket.Dial(ctx, target, nil)
		if e != nil {
			p.mu.Lock()
			p.eventLocked("backend_dial_failed", epoch)
			p.mu.Unlock()
			return
		}
		defer back.CloseNow()
		type connectionProof struct {
			resume, ready, written bool
			upNS                   int64
			kind                   string
		}
		proof := &connectionProof{}
		witness := func() {
			if proof.resume && proof.ready && proof.written && proof.upNS > 0 && p.data.WitnessNS == 0 {
				p.data.WitnessNS = proof.upNS
				p.data.WitnessKind = proof.kind
				p.eventLocked("witness", epoch)
			}
		}
		group, c := errgroup.WithContext(ctx)
		group.Go(func() error {
			for {
				typ, data, err := front.Read(c)
				if err != nil {
					return err
				}
				if typ == websocket.MessageText {
					var h struct {
						Type, SessionID string
						AppliedSeq      uint64 `json:"appliedSeq,string"`
					}
					if json.Unmarshal(data, &h) == nil && h.Type == "resume" {
						if p.evaluationResume {
							p.evaluationResumeGate(c, trigger)
						}
						p.mu.Lock()
						proof.resume = h.SessionID != "" && h.SessionID == p.identity
						p.data.AppliedSeq = h.AppliedSeq
						p.mu.Unlock()
					}
				}
				validKind := ""
				if typ == websocket.MessageBinary {
					if a, e := wsprotocol.DecodeV2Audio(data); e == nil && len(a.Payload) > 0 {
						validKind = "audio"
					}
				}
				if typ == websocket.MessageText {
					if input, e := wsprotocol.DecodeV2Control(data); e == nil {
						switch input.Kind {
						case wsprotocol.V2InputResultAck:
							validKind = "result_ack"
						case wsprotocol.V2InputEnd:
							validKind = "end"
						}
					}
				}
				p.mu.Lock()
				if validKind != "" && proof.ready && proof.upNS == 0 {
					proof.upNS = time.Since(epoch).Nanoseconds()
					proof.kind = validKind
					witness()
				}
				p.mu.Unlock()
				if typ == websocket.MessageBinary {
					a, err := wsprotocol.DecodeV2Audio(data)
					if err != nil {
						return err
					}
					p.mu.Lock()
					cut := a.Offset == p.cutOffset && p.data.CutNS == 0
					if cut {
						p.data.CutNS = time.Since(epoch).Nanoseconds()
						p.eventLocked("cut", epoch)
						p.until = time.Now().Add(5 * time.Second)
						if p.evaluationResume {
							p.until = time.Now()
						}
					}
					p.mu.Unlock()
					if cut {
						if p.evaluationResume {
							return io.ErrUnexpectedEOF
						}
						select {
						case trigger <- struct{}{}:
						case <-c.Done():
						}
						return io.ErrUnexpectedEOF
					}
				}
				if err = back.Write(c, typ, data); err != nil {
					return err
				}
			}
		})
		group.Go(func() error {
			for {
				typ, data, err := back.Read(c)
				if err != nil {
					return err
				}
				if typ == websocket.MessageText {
					var v wsprotocol.ReadyMessage
					if json.Unmarshal(data, &v) == nil && v.Type == wsprotocol.MessageTypeReady {
						p.mu.Lock()
						if p.identity == "" {
							p.identity = v.SessionID
							p.data.InitialGeneration = v.Generation
						} else {
							p.data.ReadyNS = time.Since(epoch).Nanoseconds()
							p.data.ResumeGeneration = v.Generation
							proof.ready = proof.resume && v.SessionID == p.identity && v.Generation > p.data.InitialGeneration
							if proof.ready {
								p.data.ReadyWriteBeginNS = time.Since(epoch).Nanoseconds()
								p.eventLocked("ready_write_begin", epoch)
							}
							p.data.SameIdentity = v.SessionID != "" && v.SessionID == p.identity
						}
						p.mu.Unlock()
					}
				}
				if err = front.Write(c, typ, data); err != nil {
					return err
				}
				p.mu.Lock()
				if proof.ready && !proof.written {
					proof.written = true
					p.data.ReadyWriteEndNS = time.Since(epoch).Nanoseconds()
					p.eventLocked("ready_written", epoch)
					witness()
				}
				p.mu.Unlock()
			}
		})
		relayErr := group.Wait()
		p.mu.Lock()
		n := len(p.data.Events)
		p.eventLocked("connection_closed", epoch)
		if len(p.data.Events) > n {
			p.data.Events[n].Connection = connectionNumber
			p.data.Events[n].Code = int(websocket.CloseStatus(relayErr))
		}
		p.mu.Unlock()
	}))
	return p
}
func (p *loadedProxy) url() string { return strings.Replace(p.server.URL, "http://", "ws://", 1) }
func (p *loadedProxy) snapshot() loadedProxyData {
	p.mu.Lock()
	defer p.mu.Unlock()
	v := p.data
	v.Events = append([]overlapEvent(nil), v.Events...)
	return v
}
func (p *loadedProxy) eventLocked(kind string, epoch time.Time) {
	if len(p.data.Events) >= 128 {
		p.data.Dropped++
		return
	}
	p.data.Events = append(p.data.Events, overlapEvent{Kind: kind, AtNS: time.Since(epoch).Nanoseconds()})
}
func (p *loadedProxy) allow() {
	p.permitOnce.Do(func() {
		p.mu.Lock()
		p.data.PermitNS = time.Since(p.epoch).Nanoseconds()
		p.mu.Unlock()
		close(p.permit)
	})
}
func (p *loadedProxy) close() { p.cancel(); p.server.Close(); p.wg.Wait() }

func (p *loadedProxy) releaseMark(done bool, failed bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if done {
		p.data.ReleaseEndNS = time.Since(p.epoch).Nanoseconds()
		p.data.ReleaseError = failed
	} else {
		p.data.ReleaseBeginNS = time.Since(p.epoch).Nanoseconds()
	}
}
