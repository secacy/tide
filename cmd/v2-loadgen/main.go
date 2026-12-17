// v2-loadgen sends a finite, optionally staggered v2 batch or rolling steady-state load and publishes client timings.
package main

import (
	"context"
	"errors"
	"flag"
	"io"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/secacy/tide-artisan/internal/loadgen"
)

func parseFlags(args []string, stderr io.Writer) (loadgen.Config, error) {
	c := loadgen.DefaultConfig()
	fs := flag.NewFlagSet("v2-loadgen", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.StringVar(&c.URL, "url", c.URL, "v2 WebSocket URL")
	fs.StringVar(&c.MetricsListen, "metrics-listen", c.MetricsListen, "Prometheus scrape address")
	fs.StringVar(&c.AudioPath, "pcm", c.AudioPath, "16 kHz mono S16LE raw PCM input; empty generates silence of -audio-seconds")
	fs.IntVar(&c.Sessions, "sessions", c.Sessions, "number of planned session attempts (batch mode)")
	fs.DurationVar(&c.Interval, "interval", c.Interval, "time between scheduled starts (batch mode)")
	fs.DurationVar(&c.Timeout, "timeout", c.Timeout, "deadline per session, including setup and completion")
	fs.DurationVar(&c.StartDelay, "start-delay", c.StartDelay, "wait for an initial scrape before starting the batch")
	fs.DurationVar(&c.ScrapeLinger, "scrape-linger", c.ScrapeLinger, "keep serving metrics after the batch finishes")
	fs.BoolVar(&c.Resume, "resume", c.Resume, "enable finite same-session recovery")
	fs.BoolVar(&c.ResultLatencies, "result-latencies", c.ResultLatencies, "associate each unique result with its Worker input anchor; requires Worker result-input-anchors")
	fs.BoolVar(&c.RecordTranscripts, "record-transcripts", c.RecordTranscripts, "include ordered transcript updates in per-session JSON report for I1 verification")
	fs.IntVar(&c.MaxTimingChunks, "max-timing-chunks", c.MaxTimingChunks, "maximum original audio write timestamps per session")
	fs.IntVar(&c.MaxTimingResults, "max-timing-results", c.MaxTimingResults, "maximum unique result measurements per session")
	fs.IntVar(&c.SteadyConcurrency, "steady-concurrency", c.SteadyConcurrency, "if > 0, maintain N concurrent rolling sessions over ramp+steady window")
	fs.DurationVar(&c.RampDuration, "ramp-duration", c.RampDuration, "staggered ramp duration in steady mode")
	fs.DurationVar(&c.SteadyDuration, "steady-duration", c.SteadyDuration, "steady-state measurement duration in steady mode")
	fs.IntVar(&c.AudioSeconds, "audio-seconds", c.AudioSeconds, "generated silence length in seconds when -pcm is empty")
	fs.Float64Var(&c.CancelRate, "cancel-rate", c.CancelRate, "fraction [0,1] of steady-mode sessions canceled mid-stream")
	fs.Uint64Var(&c.Seed, "seed", c.Seed, "deterministic PRNG seed for steady-mode cancel injection")
	fs.StringVar(&c.SummaryOut, "summary-out", c.SummaryOut, "path to write steady-mode JSON summary")
	fs.BoolVar(&c.Quiet, "quiet", c.Quiet, "suppress stdout JSON output in steady mode")
	if err := fs.Parse(args); err != nil {
		return loadgen.Config{}, err
	}
	if fs.NArg() != 0 {
		return loadgen.Config{}, errors.New("unexpected positional arguments")
	}
	if err := c.Validate(); err != nil {
		return loadgen.Config{}, err
	}
	return c, nil
}

func main() {
	cfg, err := parseFlags(os.Args[1:], os.Stderr)
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			os.Exit(0)
		}
		log.Fatal(err)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := loadgen.Run(ctx, cfg, os.Stdout); err != nil {
		log.Fatal(err)
	}
}
