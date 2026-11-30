package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"
)

// samplePhaseDiagnostic opts a separate no-fault cohort into operation timings.
// Original evidence gates are unchanged. The frozen 400-point build cannot call
// this function; missing/failed operations and partial samples remain on disk.
func samplePhaseDiagnostic(ctx context.Context, out string, epoch time.Time, targets map[string]string, _ *sync.Mutex, _ *bool, pids []int, abort context.CancelFunc) error {
	dir := filepath.Join(out, "resources")
	if err := os.Mkdir(dir, 0700); err != nil {
		return err
	}
	raw, err := os.Create(filepath.Join(dir, "samples.jsonl"))
	if err != nil {
		return err
	}
	defer raw.Close()
	detail, err := os.Create(filepath.Join(dir, "operation-timings.jsonl"))
	if err != nil {
		return err
	}
	defer detail.Close()
	oldEncoder, newEncoder := json.NewEncoder(raw), json.NewEncoder(detail)
	tick := time.NewTicker(250 * time.Millisecond)
	defer tick.Stop()
	var previous int64
	for seq := 0; ; seq++ {
		start := time.Now()
		diag, e := timedResourceSample(ctx, dir, epoch, targets, pids, resourceTimingOps{open: func(name string) (io.WriteCloser, error) {
			return os.OpenFile(filepath.Join(dir, fmt.Sprintf("%04d-%s", seq, filepath.Base(name))), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
		}})
		if ctx.Err() != nil {
			return nil
		}
		row := loadedResourceRow{loadSample: loadSample{ElapsedNS: diag.BeginNS, WallNS: start.UnixNano() + diag.BeginNS - start.Sub(epoch).Nanoseconds(), SpanNS: diag.EndNS - diag.BeginNS}, OSWorkerRSS: diag.RSSBytes}
		for _, task := range diag.Tasks {
			if task.Target == "rss" {
				continue
			}
			s := loadScrape{Target: task.Target, AtNS: task.StartedNS, File: fmt.Sprintf("%04d-%s.prom", seq, task.Target)}
			if task.Failed {
				s.Error = "diagnostic operation failed"
			}
			row.Scrapes = append(row.Scrapes, s)
		}
		if err = newEncoder.Encode(diag); err != nil {
			abort()
			return err
		}
		if err = oldEncoder.Encode(row); err != nil {
			abort()
			return err
		}
		if e == nil && (row.SpanNS > 250_000_000 || previous > 0 && row.ElapsedNS-previous > 1_000_000_000) {
			e = fmt.Errorf("resource timing invalid")
		}
		if d := row.WallNS - epoch.UnixNano() - row.ElapsedNS; d > 100_000_000 || d < -100_000_000 {
			e = fmt.Errorf("resource clock drift")
		}
		var rss int64
		for _, v := range diag.RSSBytes {
			if v < 0 {
				e = fmt.Errorf("live worker missing")
			}
			rss += v
		}
		if len(diag.RSSBytes) != len(pids) {
			e = fmt.Errorf("RSS denominator")
		}
		if rss > 8<<30 {
			e = fmt.Errorf("Worker RSS guard")
		}
		if seq >= 4096 {
			e = fmt.Errorf("sample budget")
		}
		if seq%20 == 0 {
			var size int64
			walkErr := filepath.Walk(out, func(_ string, info os.FileInfo, err error) error {
				if err == nil && !info.IsDir() {
					size += info.Size()
				}
				return err
			})
			if walkErr != nil || size > 8<<30 {
				e = fmt.Errorf("output guard")
			}
		}
		if e != nil {
			abort()
			return e
		}
		previous = row.ElapsedNS
		select {
		case <-ctx.Done():
			return nil
		case <-tick.C:
		}
	}
}
