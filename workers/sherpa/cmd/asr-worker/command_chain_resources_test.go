package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"time"
)

// sampleChainResources is a finite, test-only collector. It samples immediately
// and once after cancellation so CPU deltas bracket the formal wave. All file
// and HTTP work runs outside the native owner. Errors remain in raw evidence.
func sampleChainResources(ctx context.Context, out string, urls []string) error {
	dir := filepath.Join(out, "resources")
	if err := os.Mkdir(dir, 0700); err != nil {
		return err
	}
	file, err := os.Create(filepath.Join(dir, "samples.jsonl"))
	if err != nil {
		return err
	}
	defer file.Close()
	origin := time.Now()
	enc := json.NewEncoder(file)
	client := &http.Client{Timeout: time.Second}
	tick := time.NewTicker(500 * time.Millisecond)
	defer tick.Stop()
	finished := false
	for n := 0; ; n++ {
		row := loadSample{ElapsedNS: time.Since(origin).Nanoseconds(), WallNS: time.Now().UnixNano()}
		for i, url := range urls {
			item := loadScrape{Target: fmt.Sprintf("worker-%02d", i), File: fmt.Sprintf("%04d-%02d.prom", n, i), AtNS: time.Since(origin).Nanoseconds()}
			resp, err := client.Get(url)
			if err == nil {
				data, readErr := io.ReadAll(io.LimitReader(resp.Body, (1<<20)+1))
				resp.Body.Close()
				err = readErr
				if resp.StatusCode != http.StatusOK || len(data) > 1<<20 {
					err = fmt.Errorf("invalid metrics response: status %d, bytes %d", resp.StatusCode, len(data))
				}
				if err == nil {
					err = os.WriteFile(filepath.Join(dir, item.File), data, 0600)
				}
			}
			if err != nil {
				item.Error = err.Error()
			}
			row.Scrapes = append(row.Scrapes, item)
		}
		row.SpanNS = time.Since(origin).Nanoseconds() - row.ElapsedNS
		if err := enc.Encode(row); err != nil {
			return err
		}
		if finished {
			return nil
		}
		select {
		case <-ctx.Done():
			finished = true
		case <-tick.C:
		}
	}
}
