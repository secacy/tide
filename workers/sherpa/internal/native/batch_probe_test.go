package native

// Explicit native-only diagnostic. One goroutine owns recognizer and streams;
// this fixture never changes the product executor or enables concurrent SDK use.
import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	sherpa "github.com/k2-fsa/sherpa-onnx-go-macos"
)

// batchProbeConfig freezes one diagnostic's grouping; Inputs retain stream order.
// Limit is a maximum native batch size, not admission capacity or a wait budget.
type batchProbeConfig struct {
	Mode    string   `json:"mode"`
	Limit   int      `json:"limit"`
	Reverse bool     `json:"reverse"`
	Cancel  bool     `json:"cancel"`
	Inputs  []string `json:"inputs"`
}

// batchConfig accepts only preregistered modes and returns independent input IDs.
func batchConfig(mode string) (batchProbeConfig, error) {
	c := batchProbeConfig{Mode: mode, Limit: 1, Inputs: []string{"0", "1", "silence", "0"}}
	switch mode {
	case "serial", "serial_cancel":
	case "batch1":
	case "batch2":
		c.Limit = 2
	case "batch4", "batch4_reverse", "batch4_identical", "batch4_cancel":
		c.Limit = 4
	default:
		return batchProbeConfig{}, fmt.Errorf("unknown batch probe mode %q", mode)
	}
	c.Reverse = mode == "batch4_reverse"
	c.Cancel = strings.HasSuffix(mode, "_cancel")
	if mode == "batch4_identical" {
		c.Inputs = []string{"0", "0", "0", "0"}
	}
	return c, nil
}

// batchGroups copies and partitions the ready IDs; no empty/duplicate members.
// Reversal changes only call membership/order, never stream identity or input.
func batchGroups(ids []string, limit int, reverse bool) ([][]string, error) {
	if limit < 1 || limit > 4 {
		return nil, errors.New("invalid batch limit")
	}
	seen := make(map[string]bool)
	for _, id := range ids {
		if id == "" || seen[id] {
			return nil, errors.New("invalid ready member")
		}
		seen[id] = true
	}
	ordered := slices.Clone(ids)
	if reverse {
		slices.Reverse(ordered)
	}
	var groups [][]string
	for len(ordered) > 0 {
		n := min(limit, len(ordered))
		groups = append(groups, slices.Clone(ordered[:n]))
		ordered = ordered[n:]
	}
	return groups, nil
}

// batchProbeCall records one wrapper/native/control call on the sole owner.
// Tick/Round identify the input step and ready-set round, not wall-time periods.
type batchProbeCall struct {
	Kind            string   `json:"kind"`
	IDs             []string `json:"ids"`
	Tick, Round     int
	Start, Duration int64
	Samples         int   `json:"samples,omitempty"`
	Ready           *bool `json:"ready,omitempty"`
}

// batchProbeStep is a copied result after one decode; Samples excludes padding,
// Step counts native advances, and Times are model timestamps, not I/O timings.
type batchProbeStep struct {
	Samples, Step int
	Finished      bool
	Text          string
	Tokens        []string
	Times         []float32
	Tick, Round   int
	Members       []string
}

// batchProbeTick captures the fully drained input step for legacy comparison.
type batchProbeTick struct {
	Samples, Step int
	Finished      bool
	Text          string
}

// batchProbeStream owns a borrowed-model engine and its independent raw samples.
// State is running/completed/canceled; lowercase fields never enter the archive.
type batchProbeStream struct {
	ID, Input, Hash, State  string
	Total, Submitted, Steps int
	Snapshots               []batchProbeStep
	Ticks                   []batchProbeTick
	e                       *engine
	cancel                  context.CancelFunc
	samples                 []float32
}

// batchProbeRound freezes the complete ready set before any decode in that round.
type batchProbeRound struct {
	Tick, Round int
	IDs         []string
}

// batchProbe is single-goroutine state; owner outlives all per-stream engines.
type batchProbe struct {
	Schema      string
	Config      batchProbeConfig
	Calls       []batchProbeCall
	Rounds      []batchProbeRound
	Streams     []*batchProbeStream
	Failure     string `json:"failure,omitempty"`
	start       time.Time
	dir         string
	owner       *engine
	tick, round int
}

// invoke records nonoverlapping real native/wrapper calls. Duration is wall
// time; it is not CPU, service latency, or a real-time capacity measurement.
func (p *batchProbe) invoke(kind string, ids []string, f func() error) error {
	if len(p.Calls) >= 20000 && kind != "close_stream" && kind != "close_model" {
		return errors.New("batch probe call budget exhausted")
	}
	at := time.Now()
	err := f()
	p.Calls = append(p.Calls, batchProbeCall{Kind: kind, IDs: slices.Clone(ids), Tick: p.tick, Round: p.round, Start: at.Sub(p.start).Nanoseconds(), Duration: time.Since(at).Nanoseconds()})
	return err
}

// open creates a distinct stream; closing it must never destroy the shared model.
func (p *batchProbe) open(id, input string) error {
	samples, hash, err := multiInput(p.dir, input)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(context.Background())
	s := &batchProbeStream{ID: id, Input: input, Hash: hash, Total: len(samples), State: "running", samples: samples, cancel: cancel}
	s.e = &engine{ctx: ctx, recognizer: p.owner.recognizer, retainRecognizer: true}
	if err := p.invoke("open", []string{id}, s.e.StartSegment); err != nil {
		cancel()
		s.e.Close()
		return err
	}
	p.Streams = append(p.Streams, s)
	return nil
}

// closeStream performs actual per-stream release once, including canceled streams.
func (p *batchProbe) closeStream(s *batchProbeStream) error {
	if s.e.closed {
		return nil
	}
	return p.invoke("close_stream", []string{s.ID}, func() error { s.e.Close(); s.cancel(); return nil })
}

// cleanup releases streams before the recognizer, also on a failed bounded probe.
func (p *batchProbe) cleanup() {
	for _, s := range p.Streams {
		_ = p.closeStream(s)
	}
	if p.owner != nil && !p.owner.closed {
		_ = p.invoke("close_model", []string{"model"}, func() error { p.owner.Close(); return nil })
	}
}

// drain advances each ready stream once per round, varying only native grouping.
// It does not queue network traffic, wait for peers or use parallel Go callers.
func (p *batchProbe) drain() error {
	byID := make(map[string]*batchProbeStream)
	for _, s := range p.Streams {
		byID[s.ID] = s
	}
	for round := 0; round < 1000; round++ {
		p.round = round
		var ids []string
		for _, s := range p.Streams {
			if s.State != "running" {
				continue
			}
			var ready bool
			if err := p.invoke("ready", []string{s.ID}, func() error { var err error; ready, err = s.e.Ready(); return err }); err != nil {
				return err
			}
			p.Calls[len(p.Calls)-1].Ready = &ready
			if ready {
				ids = append(ids, s.ID)
			}
		}
		p.Rounds = append(p.Rounds, batchProbeRound{Tick: p.tick, Round: round, IDs: slices.Clone(ids)})
		if len(ids) == 0 {
			return nil
		}
		groups, err := batchGroups(ids, p.Config.Limit, p.Config.Reverse)
		if err != nil {
			return err
		}
		for _, group := range groups {
			kind := "decode_batch"
			if strings.HasPrefix(p.Config.Mode, "serial") {
				kind = "decode"
			}
			if err := p.invoke(kind, group, func() error {
				if kind == "decode" {
					return byID[group[0]].e.Decode()
				}
				native := make([]*sherpa.OnlineStream, len(group))
				for i, id := range group {
					s := byID[id]
					if err := s.e.checkStream(); err != nil {
						return err
					}
					if s.e.recognizer != p.owner.recognizer {
						return errors.New("batch across recognizers")
					}
					native[i] = s.e.stream
				}
				p.owner.recognizer.DecodeStreams(native)
				return nil
			}); err != nil {
				return err
			}
			for _, id := range group {
				s := byID[id]
				s.Steps++
				if err := p.invoke("step_result", []string{id}, func() error {
					r := p.owner.recognizer.GetResult(s.e.stream)
					s.Snapshots = append(s.Snapshots, batchProbeStep{Samples: s.Submitted, Step: s.Steps, Finished: s.e.finished, Text: r.Text, Tokens: slices.Clone(r.Tokens), Times: slices.Clone(r.Timestamps), Tick: p.tick, Round: round, Members: slices.Clone(group)})
					return nil
				}); err != nil {
					return err
				}
			}
		}
	}
	return errors.New("batch probe decode round budget exhausted")
}

// run feeds fixed chunks as fast as possible; deferred cleanup precedes output.
func (p *batchProbe) run() (err error) {
	defer p.cleanup()
	if err := p.invoke("create_model", []string{"model"}, func() error {
		var err error
		p.owner, err = newRecognizer(context.Background(), Config{ModelDir: p.dir, Threads: 2})
		return err
	}); err != nil {
		return err
	}
	for i, input := range p.Config.Inputs {
		if err := p.open(fmt.Sprint(i), input); err != nil {
			return err
		}
	}
	for tick := 0; tick < 300; tick++ {
		p.tick, p.round = tick, 0
		active := false
		for _, s := range p.Streams {
			if s.State != "running" {
				continue
			}
			active = true
			if s.Submitted < s.Total {
				end := min(s.Submitted+1600, s.Total)
				n := end - s.Submitted
				if err := p.invoke("accept", []string{s.ID}, func() error { return s.e.Accept(s.samples[s.Submitted:end]) }); err != nil {
					return err
				}
				p.Calls[len(p.Calls)-1].Samples = n
				s.Submitted = end
			} else if !s.e.finished {
				if err := p.invoke("finish", []string{s.ID}, s.e.Finish); err != nil {
					return err
				}
			}
		}
		if !active {
			return nil
		}
		if err := p.drain(); err != nil {
			return err
		}
		for _, s := range p.Streams {
			if s.State != "running" {
				continue
			}
			if err := p.invoke("tick_result", []string{s.ID}, func() error {
				text, err := s.e.Result()
				if err == nil {
					s.Ticks = append(s.Ticks, batchProbeTick{Samples: s.Submitted, Step: s.Steps, Finished: s.e.finished, Text: text})
				}
				return err
			}); err != nil {
				return err
			}
			if s.e.finished {
				s.State = "completed"
			}
		}
		victim := p.Streams[0]
		if p.Config.Cancel && victim.State == "running" && victim.Submitted >= 16000 && victim.Steps > 0 {
			if err := p.invoke("cancel", []string{victim.ID}, func() error {
				victim.cancel()
				victim.State = "canceled"
				return nil
			}); err != nil {
				return err
			}
			if err := p.closeStream(victim); err != nil {
				return err
			}
			if err := p.open("replacement", "0"); err != nil {
				return err
			}
		}
	}
	return errors.New("batch probe input budget exhausted")
}

func TestRealBatchDecodeIsolation(t *testing.T) {
	mode := os.Getenv("TIDE_BATCH_MODE")
	if mode == "" {
		t.Skip("explicit batch isolation probe")
	}
	cfg, err := batchConfig(mode)
	if err != nil {
		t.Fatal(err)
	}
	p := &batchProbe{Schema: "tide.batch-isolation.v1", Config: cfg, start: time.Now(), dir: os.Getenv("TIDE_SHERPA_MODEL_DIR")}
	if err := p.run(); err != nil {
		p.Failure = err.Error()
	}
	data, err := json.MarshalIndent(p, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(filepath.Join(os.Getenv("TIDE_BATCH_OUTPUT"), "summary.json"), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		t.Fatal(err)
	}
	_, writeErr := f.Write(append(data, '\n'))
	closeErr := f.Close()
	if writeErr != nil || closeErr != nil {
		t.Fatal(writeErr, closeErr)
	}
	if p.Failure != "" {
		t.Fatal(p.Failure)
	}
}

func TestBatchProbeGrouping(t *testing.T) {
	ids := []string{"0", "1", "2", "3"}
	groups, err := batchGroups(ids, 2, true)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(groups[0], []string{"3", "2"}) || !slices.Equal(groups[1], []string{"1", "0"}) || !slices.Equal(ids, []string{"0", "1", "2", "3"}) {
		t.Fatal("membership/order changed")
	}
	groups[0][0] = "changed"
	if ids[3] != "3" {
		t.Fatal("group aliases input")
	}
	for _, invalid := range [][]string{{"0", "0"}, {""}} {
		if _, err := batchGroups(invalid, 2, false); err == nil {
			t.Fatal("invalid members accepted")
		}
	}
	if _, err := batchGroups(ids, 0, false); err == nil {
		t.Fatal("invalid limit accepted")
	}
	if groups, err := batchGroups(nil, 4, false); err != nil || len(groups) != 0 {
		t.Fatal("empty ready set created call")
	}
	if _, err := batchConfig("unknown"); err == nil {
		t.Fatal("unknown mode accepted")
	}
}
