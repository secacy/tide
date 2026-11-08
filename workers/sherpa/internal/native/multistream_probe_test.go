package native

// This explicit diagnostic stays outside the product execution model. Every
// native call is made by one goroutine; this does NOT test concurrent SDK use.
import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	sherpa "github.com/k2-fsa/sherpa-onnx-go-macos"
)

type multiCall struct {
	Kind       string   `json:"kind"`
	IDs        []string `json:"ids"`
	StartNS    int64    `json:"start_ns"`
	DurationNS int64    `json:"duration_ns"`
	Samples    int      `json:"samples,omitempty"`
	Ready      *bool    `json:"ready,omitempty"`
}

type multiSnapshot struct {
	Samples int    `json:"samples"`
	Text    string `json:"text"`
}

type multiStream struct {
	ID        string          `json:"id"`
	Input     string          `json:"input"`
	PCMHash   string          `json:"pcm_sha256"`
	Total     int             `json:"total_samples"`
	Submitted int             `json:"submitted_samples"`
	Steps     int             `json:"decode_steps"`
	State     string          `json:"state"`
	Text      string          `json:"text"`
	Snapshots []multiSnapshot `json:"snapshots"`
	e         *engine
	cancel    context.CancelFunc
	samples   []float32
	finished  bool
}

type multiStage struct {
	Name     string `json:"name"`
	AtNS     int64  `json:"at_ns"`
	RSSKiB   uint64 `json:"rss_kib"`
	UserUS   int64  `json:"user_us"`
	SystemUS int64  `json:"system_us"`
}

type multiProbe struct {
	Schema  string         `json:"schema"`
	Mode    string         `json:"mode"`
	Threads int            `json:"threads_per_recognizer"`
	Calls   []multiCall    `json:"calls"`
	Streams []*multiStream `json:"streams"`
	Stages  []multiStage   `json:"stages"`
	Failure string         `json:"failure,omitempty"`
	start   time.Time
	dir     string
	owners  []*engine
}

// TestRealMultistreamFeasibility loads weights only through the dedicated runner.
// The output directory must already exist and summary.json must not exist.
func TestRealMultistreamFeasibility(t *testing.T) {
	mode := os.Getenv("TIDE_MULTISTREAM_MODE")
	if mode == "" {
		t.Skip("explicit multistream feasibility probe")
	}
	if runtime.GOOS != "darwin" || runtime.GOARCH != "arm64" {
		t.Fatal("probe requires macOS arm64")
	}
	p := &multiProbe{Schema: "tide.multistream-probe.v1", Mode: mode, Threads: 2,
		start: time.Now(), dir: os.Getenv("TIDE_SHERPA_MODEL_DIR")}
	err := p.run()
	// run's deferred cleanup executes even when a native wrapper returns an error.
	if err != nil {
		p.Failure = err.Error()
	}
	data, marshalErr := json.MarshalIndent(p, "", "  ")
	if marshalErr != nil {
		t.Fatal(marshalErr)
	}
	f, writeErr := os.OpenFile(filepath.Join(os.Getenv("TIDE_MULTISTREAM_OUTPUT"), "summary.json"), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if writeErr != nil {
		t.Fatal(writeErr)
	}
	_, writeErr = f.Write(append(data, '\n'))
	closeErr := f.Close()
	if writeErr != nil || closeErr != nil {
		t.Fatalf("write=%v close=%v", writeErr, closeErr)
	}
	if err != nil {
		t.Fatal(err)
	}
}

func (p *multiProbe) call(kind string, ids []string, f func() error) error {
	start := time.Now()
	err := f()
	p.Calls = append(p.Calls, multiCall{Kind: kind, IDs: ids, StartNS: start.Sub(p.start).Nanoseconds(), DurationNS: time.Since(start).Nanoseconds()})
	return err
}

func (p *multiProbe) stage(name string) error {
	// Checkpoints are outside native call timings. RSS includes runtime, input,
	// trace storage and allocator retention, not just recognizer-owned memory.
	b, err := exec.Command("/bin/ps", "-o", "rss=", "-p", strconv.Itoa(os.Getpid())).Output()
	if err != nil {
		return err
	}
	rss, err := strconv.ParseUint(strings.TrimSpace(string(b)), 10, 64)
	if err != nil || rss == 0 {
		return fmt.Errorf("invalid RSS %q: %v", b, err)
	}
	var ru syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &ru); err != nil {
		return err
	}
	p.Stages = append(p.Stages, multiStage{Name: name, AtNS: time.Since(p.start).Nanoseconds(), RSSKiB: rss,
		UserUS: ru.Utime.Sec*1_000_000 + int64(ru.Utime.Usec), SystemUS: ru.Stime.Sec*1_000_000 + int64(ru.Stime.Usec)})
	return nil
}

func multiInput(dir, name string) ([]float32, string, error) {
	var pcm []byte
	if name == "silence" {
		pcm = make([]byte, 65120)
	} else {
		b, err := os.ReadFile(filepath.Join(dir, "test_wavs", name+".wav"))
		if err != nil {
			return nil, "", err
		}
		// These are two hash-pinned fixtures with a known 44-byte header, NOT a
		// general WAV reader. Reject any replacement before passing data to C.
		want := map[string]string{"0": "7d93384ca14702cc584a7a33fe2fed92e89e708549161cb12ea38c916882103b", "1": "8bfb42c963e623ebab31b81ff4404867d07d3102507c87ac14577c4c61663b8c"}[name]
		sum := sha256.Sum256(b)
		if want == "" || hex.EncodeToString(sum[:]) != want {
			return nil, "", errors.New("unexpected pinned WAV")
		}
		pcm = b[44:]
	}
	sum := sha256.Sum256(pcm)
	samples := make([]float32, len(pcm)/2)
	for i := range samples {
		samples[i] = float32(int16(binary.LittleEndian.Uint16(pcm[2*i:]))) / 32768
	}
	return samples, hex.EncodeToString(sum[:]), nil
}

func (p *multiProbe) create(id, input string, shared *sherpa.OnlineRecognizer) (*multiStream, error) {
	samples, hash, err := multiInput(p.dir, input)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	s := &multiStream{ID: id, Input: input, PCMHash: hash, Total: len(samples), State: "running", samples: samples, cancel: cancel}
	if shared == nil {
		err = p.call("create_model_and_stream", []string{id}, func() error {
			var createErr error
			s.e, createErr = newEngine(ctx, Config{ModelDir: p.dir, Threads: p.Threads})
			return createErr
		})
		if err == nil {
			p.owners = append(p.owners, s.e)
		}
	} else {
		s.e = &engine{ctx: ctx, recognizer: shared}
		err = p.call("create_stream", []string{id}, s.e.StartSegment)
	}
	if err != nil {
		cancel()
		return nil, err
	}
	p.Streams = append(p.Streams, s)
	return s, nil
}

func (p *multiProbe) release(s *multiStream) error {
	if s.e.stream == nil {
		return nil
	}
	return p.call("release_stream", []string{s.ID}, func() error { s.e.ReleaseSegment(); return nil })
}

func (p *multiProbe) cleanup() {
	for _, s := range p.Streams {
		_ = p.release(s)
		s.cancel()
	}
	for i, e := range p.owners {
		if e.closed {
			continue
		}
		_ = p.call("close_model", []string{fmt.Sprint(i)}, func() error { e.Close(); return nil })
	}
}

func (p *multiProbe) drain(streams []*multiStream, batch bool) error {
	for step := 0; step < 1000; step++ {
		var ready []*multiStream
		for _, s := range streams {
			if s.State != "running" {
				continue
			}
			var yes bool
			err := p.call("ready", []string{s.ID}, func() error { var err error; yes, err = s.e.Ready(); return err })
			p.Calls[len(p.Calls)-1].Ready = &yes
			if err != nil {
				return err
			}
			if yes {
				ready = append(ready, s)
			}
		}
		if len(ready) == 0 {
			return nil
		}
		if batch {
			ids := make([]string, len(ready))
			nativeStreams := make([]*sherpa.OnlineStream, len(ready))
			rec := ready[0].e.recognizer
			for i, s := range ready {
				if s.e.recognizer != rec {
					return errors.New("batch across recognizers")
				}
				ids[i], nativeStreams[i] = s.ID, s.e.stream
			}
			// Never call DecodeStreams with an empty list: Go binding indexes [0].
			if err := p.call("decode_batch", ids, func() error { rec.DecodeStreams(nativeStreams); return nil }); err != nil {
				return err
			}
			for _, s := range ready {
				s.Steps++
			}
		} else {
			for _, s := range ready {
				if err := p.call("decode", []string{s.ID}, s.e.Decode); err != nil {
					return err
				}
				s.Steps++
			}
		}
	}
	return errors.New("decode step safety budget exhausted")
}

func (p *multiProbe) group(streams []*multiStream, batch, lifecycle bool) error {
	for tick := 0; tick < 300; tick++ {
		active := false
		for _, s := range streams {
			if s.State != "running" {
				continue
			}
			active = true
			if s.Submitted < s.Total {
				end := min(s.Submitted+1600, s.Total)
				if err := p.call("accept", []string{s.ID}, func() error { return s.e.Accept(s.samples[s.Submitted:end]) }); err != nil {
					return err
				}
				p.Calls[len(p.Calls)-1].Samples = end - s.Submitted
				s.Submitted = end
			} else if !s.finished {
				if err := p.call("finish", []string{s.ID}, s.e.Finish); err != nil {
					return err
				}
				s.finished = true
			}
		}
		if !active {
			return nil
		}
		if err := p.drain(streams, batch); err != nil {
			return err
		}
		for _, s := range streams {
			if s.State != "running" {
				continue
			}
			if err := p.call("result", []string{s.ID}, func() error { var err error; s.Text, err = s.e.Result(); return err }); err != nil {
				return err
			}
			s.Snapshots = append(s.Snapshots, multiSnapshot{s.Submitted, s.Text})
			if s.finished {
				s.State = "completed"
			}
		}
		victim := streams[0]
		if lifecycle && victim.State == "running" && victim.Submitted >= 16000 && victim.Steps > 0 {
			// Cooperative cancellation BETWEEN native calls, not hard interruption.
			victim.cancel()
			victim.State = "canceled"
			if err := p.release(victim); err != nil {
				return err
			}
			if err := p.stage("after_cancel_release"); err != nil {
				return err
			}
			replacement, err := p.create("replacement", "0", victim.e.recognizer)
			if err != nil {
				return err
			}
			streams = append(streams, replacement)
		}
	}
	return errors.New("input tick safety budget exhausted")
}

func (p *multiProbe) run() (err error) {
	defer func() {
		p.cleanup()
		if stageErr := p.stage("after_cleanup"); err == nil {
			err = stageErr
		}
	}()
	if err := p.stage("before_models"); err != nil {
		return err
	}
	inputs := []string{"0", "1", "silence"}
	if p.Mode == "solo" || p.Mode == "reuse" {
		var rec *sherpa.OnlineRecognizer
		for i, input := range inputs {
			s, err := p.create(fmt.Sprint(i), input, rec)
			if err != nil {
				return err
			}
			if p.Mode == "reuse" {
				rec = s.e.recognizer
			}
			if err := p.stage("loaded_" + s.ID); err != nil {
				return err
			}
			if err := p.group([]*multiStream{s}, false, false); err != nil {
				return err
			}
			if err := p.stage("processed_" + s.ID); err != nil {
				return err
			}
			if err := p.release(s); err != nil {
				return err
			}
			if p.Mode == "solo" {
				p.cleanup()
			}
		}
		return nil
	}
	valid := map[string]bool{"independent": true, "shared_serial": true, "shared_batch": true, "cancel_serial": true, "cancel_batch": true}
	if !valid[p.Mode] {
		return fmt.Errorf("unknown probe mode %q", p.Mode)
	}
	var streams []*multiStream
	var rec *sherpa.OnlineRecognizer
	for i, input := range inputs {
		s, err := p.create(fmt.Sprint(i), input, rec)
		if err != nil {
			return err
		}
		streams = append(streams, s)
		if p.Mode != "independent" {
			rec = s.e.recognizer
		}
	}
	if err := p.stage("all_streams_loaded"); err != nil {
		return err
	}
	if err := p.group(streams, strings.HasSuffix(p.Mode, "batch"), strings.HasPrefix(p.Mode, "cancel_")); err != nil {
		return err
	}
	return p.stage("all_streams_processed")
}
