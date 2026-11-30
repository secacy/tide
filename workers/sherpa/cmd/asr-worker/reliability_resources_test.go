package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// sampleEvaluationLoaded keeps the original evidence limits and file schema.
// Independent HTTP/RSS operations overlap; only source-worker reads serialize
// with injection. A failed evidence sample is written before aborting the run.
func sampleEvaluationLoaded(ctx context.Context, out string, epoch time.Time, targets map[string]string, sourceMu *sync.Mutex, faulted *bool, pids []int, abort context.CancelFunc) error {
	dir := filepath.Join(out, "resources")
	if err := os.Mkdir(dir, 0700); err != nil {
		return err
	}
	f, err := os.Create(filepath.Join(dir, "samples.jsonl"))
	if err != nil {
		return err
	}
	defer f.Close()
	encoder := json.NewEncoder(f)
	client := http.Client{Timeout: time.Second}
	keys := make([]string, 0, len(targets))
	for k := range targets {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	tick := time.NewTicker(250 * time.Millisecond)
	defer tick.Stop()
	var previous time.Time
	for seq := 0; ; seq++ {
		begin := time.Now()
		row := loadedResourceRow{loadSample: loadSample{ElapsedNS: begin.Sub(epoch).Nanoseconds(), WallNS: begin.UnixNano()}}
		row.Scrapes = make([]loadScrape, len(keys))
		var wg sync.WaitGroup
		var rssErr error
		for i, name := range keys {
			wg.Add(1)
			go func(i int, name string) {
				defer wg.Done()
				s := loadScrape{Target: name, AtNS: time.Since(epoch).Nanoseconds(), File: fmt.Sprintf("%04d-%s.prom", seq, name)}
				defer func() { row.Scrapes[i] = s }()
				if name == "worker-00" {
					sourceMu.Lock()
					defer sourceMu.Unlock()
					s.AtNS = time.Since(epoch).Nanoseconds()
					if *faulted {
						s.Error = "expected_unavailable_after_injection"
						s.File = ""
						return
					}
				}
				req, e := http.NewRequestWithContext(ctx, http.MethodGet, targets[name], nil)
				if e == nil {
					var response *http.Response
					response, e = client.Do(req)
					if e == nil {
						var data []byte
						data, e = io.ReadAll(io.LimitReader(response.Body, (4<<20)+1))
						response.Body.Close()
						if response.StatusCode != 200 || len(data) > 4<<20 {
							e = fmt.Errorf("metrics HTTP/budget")
						}
						if e == nil {
							e = os.WriteFile(filepath.Join(dir, s.File), data, 0600)
						}
					}
				}
				if e != nil {
					s.Error = e.Error()
				}
			}(i, name)
		}
		wg.Add(1)
		go func() { defer wg.Done(); row.OSWorkerRSS, rssErr = loadedOSRSS(pids) }()
		wg.Wait()
		if ctx.Err() != nil {
			return nil
		}
		row.SpanNS = time.Since(epoch).Nanoseconds() - row.ElapsedNS
		if err = encoder.Encode(row); err != nil {
			abort()
			return err
		}
		reason := ""
		if rssErr != nil {
			reason = "OS RSS unavailable"
		}
		var rss int64
		for i, v := range row.OSWorkerRSS {
			if v < 0 {
				sourceMu.Lock()
				expected := i == 0 && *faulted
				sourceMu.Unlock()
				if !expected {
					reason = "live worker missing"
				}
			} else {
				rss += v
			}
		}
		for _, s := range row.Scrapes {
			if s.Error != "" && s.Error != "expected_unavailable_after_injection" {
				reason = "metrics scrape unavailable"
			}
		}
		if row.SpanNS > 250_000_000 || !previous.IsZero() && begin.Sub(previous) > time.Second {
			reason = "resource timing invalid"
		}
		if d := begin.UnixNano() - epoch.UnixNano() - begin.Sub(epoch).Nanoseconds(); d > 100_000_000 || d < -100_000_000 {
			reason = "resource clock drift"
		}
		if rss > 8<<30 {
			reason = "Worker RSS guard"
		}
		if seq >= 4096 {
			reason = "resource sample budget"
		}
		if reason != "" {
			abort()
			return fmt.Errorf("%s", reason)
		}
		if seq%20 == 0 {
			var size int64
			e := filepath.Walk(out, func(_ string, info os.FileInfo, e error) error {
				if e == nil && !info.IsDir() {
					size += info.Size()
				}
				return e
			})
			if e != nil || size > 8<<30 {
				abort()
				return fmt.Errorf("output guard: %v", e)
			}
		}
		previous = begin
		select {
		case <-ctx.Done():
			return nil
		case <-tick.C:
		}
	}
}

func TestReliabilityResourcesOverlapIndependentScrapes(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var entered atomic.Int32
	gate := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if entered.Add(1) == 2 {
			close(gate)
		}
		select {
		case <-gate:
			fmt.Fprint(w, "process_resident_memory_bytes 1024\nprocess_cpu_seconds_total 1\n")
		case <-r.Context().Done():
		}
	}))
	defer server.Close()
	out := t.TempDir()
	var mu sync.Mutex
	faulted := false
	result := make(chan error, 1)
	go func() {
		result <- sampleEvaluationLoaded(ctx, out, time.Now(), map[string]string{"driver": server.URL, "gateway": server.URL}, &mu, &faulted, []int{os.Getpid()}, cancel)
	}()
	deadline := time.Now().Add(2 * time.Second)
	for {
		data, _ := os.ReadFile(filepath.Join(out, "resources/samples.jsonl"))
		var row loadedResourceRow
		if json.Unmarshal(bytes.TrimSpace(data), &row) == nil && len(row.Scrapes) == 2 {
			break
		}
		select {
		case err := <-result:
			t.Fatal("collector ended before complete evidence", err)
		default:
		}
		if time.Now().After(deadline) {
			t.Fatal("independent requests did not overlap")
		}
		time.Sleep(time.Millisecond)
	}
	cancel()
	if err := <-result; err != nil {
		t.Fatal(err)
	}
}
