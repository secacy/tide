package main

import (
	"context"
	"fmt"
	"sync"
	"time"
)

// overlapGate is a test transport barrier, not Worker admission or product state.
// Arm after the original ten RPCs are live; only later formal RPCs can enter.
type overlapGate struct {
	mu       sync.Mutex
	armed    bool
	release  chan struct{}
	released bool
	entries  map[string]*overlapGateEntry
	events   []overlapEvent
	dropped  int
	err      string
}
type overlapEvent struct {
	Connection  int    `json:"connection,omitempty"`
	Code        int    `json:"code,omitempty"`
	Kind        string `json:"kind"`
	AtNS        int64  `json:"at_ns"`
	Worker, RPC int
}
type overlapGateEntry struct {
	Worker, RPC    int
	BeginNS, EndNS int64
	Delivered      bool
	Error          string
}
type overlapGateSnapshot struct {
	Armed   bool
	Entries []overlapGateEntry
	Events  []overlapEvent
	Dropped int
	Error   string
}

func (g *overlapGate) event(kind string, w, r int, epoch time.Time) {
	if len(g.events) >= 128 {
		g.dropped++
		g.err = "gate event budget"
		return
	}
	g.events = append(g.events, overlapEvent{Kind: kind, AtNS: time.Since(epoch).Nanoseconds(), Worker: w, RPC: r})
}
func (g *overlapGate) arm(epoch time.Time) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.armed {
		g.err = "duplicate arm"
		return
	}
	g.armed = true
	g.release = make(chan struct{})
	g.entries = map[string]*overlapGateEntry{}
	g.event("armed", 0, 0, epoch)
}
func (g *overlapGate) register(w, r int, phase string) bool {
	if g == nil {
		return false
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.armed && phase == "formal" && w != 0
}
func (g *overlapGate) snapshot() *overlapGateSnapshot {
	if g == nil {
		return nil
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	s := &overlapGateSnapshot{Armed: g.armed, Events: append([]overlapEvent(nil), g.events...), Dropped: g.dropped, Error: g.err}
	for _, e := range g.entries {
		s.Entries = append(s.Entries, *e)
	}
	return s
}
func (g *overlapGate) allow(epoch time.Time) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if !g.armed || g.released || len(g.entries) != 2 {
		g.err = "invalid gate release"
		return
	}
	g.released = true
	g.event("release", 0, 0, epoch)
	close(g.release)
}
func (g *overlapGate) wait(ctx context.Context, w, r int, epoch time.Time) error {
	g.mu.Lock()
	key := bindingKey(w, r)
	if len(g.entries) >= 2 || g.entries[key] != nil {
		g.err = "unexpected replacement Ready"
		g.mu.Unlock()
		return fmt.Errorf("unexpected replacement Ready")
	}
	e := &overlapGateEntry{Worker: w, RPC: r, BeginNS: time.Since(epoch).Nanoseconds()}
	g.entries[key] = e
	g.event("held", w, r, epoch)
	release := g.release
	deadline := time.Now().Add(time.Second)
	g.mu.Unlock()
	timer := time.NewTimer(time.Until(deadline))
	defer timer.Stop()
	var err error
	select {
	case <-ctx.Done():
		err = ctx.Err()
	case <-timer.C:
		err = fmt.Errorf("Ready hold deadline")
	case <-release:
		if !time.Now().Before(deadline) {
			err = fmt.Errorf("late Ready release")
		}
	}
	if ctx.Err() != nil {
		err = ctx.Err()
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	e.EndNS = time.Since(epoch).Nanoseconds()
	e.Delivered = err == nil
	if err != nil {
		e.Error = err.Error()
		g.err = e.Error
	}
	g.event("delivered", w, r, epoch)
	return err
}
