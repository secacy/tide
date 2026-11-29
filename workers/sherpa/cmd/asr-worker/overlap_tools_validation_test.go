package main

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/coder/websocket"
	"github.com/secacy/tide-artisan/internal/wsprotocol"
)

func TestOverlapReadyBarrierOwnershipDeadlineAndCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		epoch := time.Now()
		g := &overlapGate{}
		if g.register(4, 2, "formal") {
			t.Fatal("unarmed")
		}
		g.arm(epoch)
		if g.register(0, 2, "formal") || g.register(4, 2, "probe") || !g.register(4, 2, "formal") {
			t.Fatal("wrong candidate filter")
		}
		results := make(chan error, 2)
		go func() { results <- g.wait(t.Context(), 4, 2, epoch) }()
		go func() { results <- g.wait(t.Context(), 5, 2, epoch) }()
		synctest.Wait()
		if len(g.snapshot().Entries) != 2 {
			t.Fatal("missing both holders")
		}
		g.allow(epoch)
		if err := <-results; err != nil {
			t.Fatal(err)
		}
		if err := <-results; err != nil {
			t.Fatal(err)
		}
		for _, e := range g.snapshot().Entries {
			if !e.Delivered {
				t.Fatal(e)
			}
		}
	})
	for _, cancelled := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			g := &overlapGate{}
			epoch := time.Now()
			g.arm(epoch)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if cancelled {
				cancel()
				close(g.release) // Cancellation wins even when release is also ready.
			}
			err := g.wait(ctx, 4, 2, epoch)
			if err == nil || g.snapshot().Entries[0].Delivered {
				t.Fatal("invalid success")
			}
		})
	}
	g := &overlapGate{}
	g.mu.Lock()
	for i := 0; i < 129; i++ {
		g.event("test", 0, 0, time.Now())
	}
	g.mu.Unlock()
	if g.snapshot().Dropped != 1 || len(g.snapshot().Events) != 128 {
		t.Fatal("event cap")
	}
}

func TestOverlapProxyCausalWitnessAndDroppedBlock(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	var connections, audio atomic.Int32
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer c.CloseNow()
		generation := connections.Add(1)
		if _, _, err = c.Read(ctx); err != nil {
			return
		}
		data, _ := json.Marshal(wsprotocol.ReadyMessage{Type: wsprotocol.MessageTypeReady, SessionID: "identity", Generation: uint64(generation), NextOffset: 256000})
		if err = c.Write(ctx, websocket.MessageText, data); err != nil {
			return
		}
		for {
			typ, data, err := c.Read(ctx)
			if err != nil {
				return
			}
			if typ == websocket.MessageBinary {
				if _, err := wsprotocol.DecodeV2Audio(data); err == nil {
					audio.Add(1)
				}
			}
		}
	}))
	defer backend.Close()
	trigger := make(chan struct{}, 1)
	p := newLoadedProxy(ctx, "ws"+strings.TrimPrefix(backend.URL, "http"), time.Now(), trigger)
	p.controlled = true
	p.permit = make(chan struct{})
	defer p.close()
	write := func(c *websocket.Conn, v any) {
		data, _ := json.Marshal(v)
		if err := c.Write(ctx, websocket.MessageText, data); err != nil {
			t.Fatal(err)
		}
	}
	c, _, err := websocket.Dial(ctx, p.url(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer c.CloseNow()
	write(c, map[string]string{"type": "start"})
	if _, _, err := c.Read(ctx); err != nil {
		t.Fatal(err)
	}
	data := make([]byte, 10)
	binary.BigEndian.PutUint64(data, 256000)
	if err := c.Write(ctx, websocket.MessageBinary, data); err != nil {
		t.Fatal(err)
	}
	select {
	case <-trigger:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if _, _, err := c.Read(ctx); err == nil {
		t.Fatal("cut not observed")
	}
	nextCh := make(chan *websocket.Conn, 1)
	errCh := make(chan error, 1)
	go func() {
		next, _, err := websocket.Dial(ctx, p.url(), nil)
		if err != nil {
			errCh <- err
		} else {
			nextCh <- next
		}
	}()
	for {
		s := p.snapshot()
		waiting := false
		for _, e := range s.Events {
			waiting = waiting || e.Kind == "handshake_wait"
		}
		if waiting {
			if s.Connections != 1 || s.WitnessNS != 0 {
				t.Fatal(s)
			}
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(time.Millisecond):
		}
	}
	p.allow()
	var next *websocket.Conn
	select {
	case next = <-nextCh:
	case err := <-errCh:
		t.Fatal(err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	defer next.CloseNow()
	write(next, map[string]string{"type": "resume", "sessionId": "identity", "appliedSeq": "0"})
	if _, _, err := next.Read(ctx); err != nil {
		t.Fatal(err)
	}
	if p.snapshot().WitnessNS != 0 {
		t.Fatal("Ready forwarding alone is not client witness")
	}
	if err := next.Write(ctx, websocket.MessageBinary, data); err != nil {
		t.Fatal(err)
	}
	for p.snapshot().WitnessNS == 0 || audio.Load() != 1 {
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(time.Millisecond):
		}
	}
	s := p.snapshot()
	if !s.SameIdentity || s.InitialGeneration != 1 || s.ResumeGeneration != 2 || s.WitnessKind != "audio" || s.Dropped != 0 {
		t.Fatal(s)
	}
	if s.WitnessNS < s.ReadyWriteBeginNS || s.ReadyWriteEndNS < s.ReadyWriteBeginNS {
		t.Fatal("invalid causal clocks")
	}
}
