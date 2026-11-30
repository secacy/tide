package main

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

type timingTransport func(*http.Request) (*http.Response, error)

func (f timingTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

type timingBody struct {
	io.Reader
	read, close time.Duration
}

func (b *timingBody) Read(p []byte) (int, error) {
	time.Sleep(b.read)
	b.read = 0
	return b.Reader.Read(p)
}
func (b *timingBody) Close() error { time.Sleep(b.close); return nil }

type timingFile struct {
	write, close time.Duration
	err          error
	closed       bool
}

func (f *timingFile) Write(p []byte) (int, error) {
	time.Sleep(f.write)
	if f.err != nil {
		return 0, f.err
	}
	return len(p), nil
}
func (f *timingFile) Close() error { time.Sleep(f.close); f.closed = true; return nil }

func TestResourceTimingAttributesControlledDelays(t *testing.T) {
	for _, name := range []string{"http_headers", "http_body_read", "http_body_close", "file_open", "file_write", "file_close", "rss_query", "coordination"} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				epoch := time.Now()
				delay := func(key string) time.Duration {
					if key == name {
						return 400 * time.Millisecond
					}
					return 0
				}
				file := &timingFile{write: delay("file_write"), close: delay("file_close")}
				ops := resourceTimingOps{client: &http.Client{Transport: timingTransport(func(*http.Request) (*http.Response, error) {
					time.Sleep(delay("http_headers"))
					return &http.Response{StatusCode: 200, Body: &timingBody{Reader: strings.NewReader("metrics"), read: delay("http_body_read"), close: delay("http_body_close")}, Header: make(http.Header)}, nil
				})},
					open: func(string) (io.WriteCloser, error) { time.Sleep(delay("file_open")); return file, nil }, rss: func([]int) ([]int64, error) { time.Sleep(delay("rss_query")); return []int64{1}, nil }, afterTasks: func() { time.Sleep(delay("coordination")) }}
				row, err := timedResourceSample(t.Context(), "unused", epoch, map[string]string{"gateway": "http://diagnostic"}, nil, ops)
				if err != nil {
					t.Fatal(err)
				}
				var selected int64
				for _, task := range row.Tasks {
					if task.DispatchedNS > task.StartedNS || task.StartedNS > task.FinishedNS {
						t.Fatal("task order")
					}
					for _, p := range task.Phases {
						if p.Name == name {
							selected = p.EndNS - p.BeginNS
						} else if p.EndNS != p.BeginNS {
							t.Fatal("delay incorrectly attributed", p)
						}
					}
				}
				if name == "coordination" {
					selected = row.CoordinationNS
				}
				if selected != int64(400*time.Millisecond) {
					t.Fatal("missing injected delay", name, selected)
				}
				if name != "coordination" && row.CoordinationNS != 0 {
					t.Fatal("operation mistaken for coordination")
				}
			})
		})
	}
}

func TestResourceTimingClosesFileAfterWriteFailure(t *testing.T) {
	f := &timingFile{err: errors.New("write failure")}
	ops := resourceTimingOps{client: &http.Client{Transport: timingTransport(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader("data")), Header: make(http.Header)}, nil
	})}, open: func(string) (io.WriteCloser, error) { return f, nil }, rss: func([]int) ([]int64, error) { return nil, nil }}
	r, e := timedResourceSample(context.Background(), "unused", time.Now(), map[string]string{"gateway": "http://diagnostic"}, nil, ops)
	if e == nil || !f.closed || !r.Tasks[0].Failed {
		t.Fatal("error or close lost")
	}
	for _, p := range r.Tasks[0].Phases {
		if p.Name == "file_write" && !p.Failed {
			t.Fatal("write failure flag missing")
		}
	}
}

func TestResourceTimingRealTCPAndRSS(t *testing.T) {
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, "process_resident_memory_bytes 1024\n")
	}))
	defer s.Close()
	dir := t.TempDir()
	row, e := timedResourceSample(t.Context(), dir, time.Now(), map[string]string{"gateway": s.URL, "driver": s.URL}, []int{os.Getpid()}, resourceTimingOps{})
	if e != nil || len(row.Tasks) != 3 {
		t.Fatal(e, row)
	}
	for _, task := range row.Tasks {
		if task.Target != "rss" && len(task.Phases) != 6 {
			t.Fatal("missing actual stage", task)
		}
	}
}

func TestResourceTimingConcurrentPhasesAreNotSummed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		epoch := time.Now()
		ops := resourceTimingOps{client: &http.Client{Transport: timingTransport(func(*http.Request) (*http.Response, error) {
			time.Sleep(400 * time.Millisecond)
			return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader("data")), Header: make(http.Header)}, nil
		})}, open: func(string) (io.WriteCloser, error) { return &timingFile{}, nil }, rss: func([]int) ([]int64, error) { time.Sleep(600 * time.Millisecond); return nil, nil }}
		row, err := timedResourceSample(t.Context(), "unused", epoch, map[string]string{"gateway": "http://one", "driver": "http://two"}, nil, ops)
		if err != nil {
			t.Fatal(err)
		}
		if got := row.EndNS - row.BeginNS; got != int64(600*time.Millisecond) {
			t.Fatal("parallel duration counted as sum", got)
		}
	})
}

func TestResourceTimingRejectsUnsafeTargetsBeforeStartingWork(t *testing.T) {
	for _, name := range []string{"../escape", ".", "rss", ""} {
		_, err := timedResourceSample(t.Context(), t.TempDir(), time.Now(), map[string]string{name: "http://unused"}, nil, resourceTimingOps{})
		if err == nil {
			t.Fatal("unsafe diagnostic target accepted", name)
		}
	}
}

func TestPhaseDiagnosticCannotSelectFaultInjection(t *testing.T) {
	p := loadedPlan{Workers: 6, Enabled: true, Window: "mid", Fault: "stop", ObserveCommands: true, ObservePacing: true, ResourceMode: "phase-diagnostic", Evaluation: &evaluationSettings{TrialID: "diagnostic", Fraction: .4, Sessions: 10, Baseline: true}}
	if err := p.validateEvaluation(); err != nil {
		t.Fatal(err)
	}
	p.Evaluation.Baseline = false
	if p.validateEvaluation() == nil {
		t.Fatal("diagnostic enabled real fault")
	}
	p.Evaluation = nil
	if p.validateEvaluation() == nil {
		t.Fatal("diagnostic accepted legacy plan")
	}
}
