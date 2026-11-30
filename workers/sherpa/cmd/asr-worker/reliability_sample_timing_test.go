package main

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"
)

// resourcePhase records one local monotonic interval. Missing phases are absent,
// rather than zero-duration placeholders; Error never includes response bodies.
type resourcePhase struct {
	Name    string `json:"name"`
	BeginNS int64  `json:"begin_ns"`
	EndNS   int64  `json:"end_ns"`
	Failed  bool   `json:"failed"`
}

// resourceTask distinguishes launch delay from actual operation intervals.
// Tasks run concurrently, so their durations must not be summed as wall time.
type resourceTask struct {
	Target       string          `json:"target"`
	DispatchedNS int64           `json:"dispatched_ns"`
	StartedNS    int64           `json:"started_ns"`
	FinishedNS   int64           `json:"finished_ns"`
	Phases       []resourcePhase `json:"phases"`
	Failed       bool            `json:"failed"`
}

// resourceTiming is one diagnostic sample, independent of the frozen collector.
// CoordinationNS includes bookkeeping and rescheduling, not pure scheduler time.
type resourceTiming struct {
	BeginNS        int64          `json:"begin_ns"`
	EndNS          int64          `json:"end_ns"`
	CoordinationNS int64          `json:"coordination_ns"`
	RSSBytes       []int64        `json:"rss_bytes"`
	Tasks          []resourceTask `json:"tasks"`
}

// resourceTimingOps are local test seams. Defaults preserve the RSS query and
// ordinary non-fsync file operations; none of these hooks affects old batches.
type resourceTimingOps struct {
	client     *http.Client
	open       func(string) (io.WriteCloser, error)
	rss        func([]int) ([]int64, error)
	afterTasks func() // Only used by deterministic coordination-delay tests.
}

// timedResourceSample joins all started tasks and creates no background work.
// At most eight named targets and one RSS task; HTTP bodies are limited to 4MiB.
// dir must already exist. Cancellation is passed to HTTP; RSS retains its existing
// one-second bound. This diagnostic does not decide whether a batch may continue.
func timedResourceSample(ctx context.Context, dir string, epoch time.Time, targets map[string]string, pids []int, ops resourceTimingOps) (resourceTiming, error) {
	var result resourceTiming
	if len(targets) == 0 || len(targets) > 8 {
		return result, fmt.Errorf("diagnostic target count")
	}
	keys := make([]string, 0, len(targets))
	for k := range targets {
		if k == "" || k == "." || k == ".." || filepath.Base(k) != k || k == "rss" {
			return result, fmt.Errorf("invalid diagnostic target")
		}
		keys = append(keys, k)
	}
	sort.Strings(keys)
	if ops.client == nil {
		ops.client = &http.Client{Timeout: time.Second}
	}
	if ops.open == nil {
		ops.open = func(name string) (io.WriteCloser, error) {
			return os.OpenFile(name, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
		}
	}
	if ops.rss == nil {
		ops.rss = loadedOSRSS
	}
	result.BeginNS = time.Since(epoch).Nanoseconds()
	result.Tasks = make([]resourceTask, len(keys)+1)
	var wg sync.WaitGroup
	launch := func(index int, name string, work func(*resourceTask)) {
		result.Tasks[index] = resourceTask{Target: name, DispatchedNS: time.Since(epoch).Nanoseconds()}
		wg.Add(1)
		go func() {
			defer wg.Done()
			task := &result.Tasks[index]
			task.StartedNS = time.Since(epoch).Nanoseconds()
			work(task)
			task.FinishedNS = time.Since(epoch).Nanoseconds()
		}()
	}
	phase := func(t *resourceTask, name string, fn func() error) error {
		p := resourcePhase{Name: name, BeginNS: time.Since(epoch).Nanoseconds()}
		err := fn()
		p.EndNS = time.Since(epoch).Nanoseconds()
		p.Failed = err != nil
		t.Failed = t.Failed || p.Failed
		t.Phases = append(t.Phases, p)
		return err
	}
	for i, key := range keys {
		launch(i, key, func(t *resourceTask) {
			var response *http.Response
			if phase(t, "http_headers", func() error {
				req, e := http.NewRequestWithContext(ctx, http.MethodGet, targets[key], nil)
				if e != nil {
					return e
				}
				response, e = ops.client.Do(req)
				return e
			}) != nil {
				return
			}
			var data []byte
			readErr := phase(t, "http_body_read", func() error {
				var e error
				data, e = io.ReadAll(io.LimitReader(response.Body, (4<<20)+1))
				if e == nil && (response.StatusCode != 200 || len(data) > 4<<20) {
					e = fmt.Errorf("metrics status/budget")
				}
				return e
			})
			closeErr := phase(t, "http_body_close", response.Body.Close)
			if readErr != nil || closeErr != nil {
				return
			}
			var file io.WriteCloser
			if phase(t, "file_open", func() error { var e error; file, e = ops.open(filepath.Join(dir, key+".prom")); return e }) != nil {
				return
			}
			_ = phase(t, "file_write", func() error {
				n, e := file.Write(data)
				if e == nil && n != len(data) {
					e = io.ErrShortWrite
				}
				return e
			})
			_ = phase(t, "file_close", file.Close)
		})
	}
	launch(len(keys), "rss", func(t *resourceTask) {
		_ = phase(t, "rss_query", func() error { var e error; result.RSSBytes, e = ops.rss(pids); return e })
	})
	wg.Wait()
	if ops.afterTasks != nil {
		ops.afterTasks()
	}
	result.EndNS = time.Since(epoch).Nanoseconds()
	last := result.BeginNS
	failed := false
	for _, t := range result.Tasks {
		last = max(last, t.FinishedNS)
		failed = failed || t.Failed
	}
	result.CoordinationNS = result.EndNS - last
	if failed {
		return result, fmt.Errorf("diagnostic operation failed; see phase flags")
	}
	return result, nil
}
