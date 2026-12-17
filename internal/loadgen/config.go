package loadgen

import (
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/secacy/tide-artisan/internal/audio"
)

// Config 描述一次 v2 压测运行的全部参数（支持 batch 与 steady 两种模式）。
type Config struct {
	URL               string
	MetricsListen     string
	AudioPath         string
	Sessions          int
	Interval          time.Duration
	Timeout           time.Duration
	StartDelay        time.Duration
	ScrapeLinger      time.Duration
	Resume            bool
	ResultLatencies   bool
	RecordTranscripts bool
	MaxTimingChunks   int
	MaxTimingResults  int
	SteadyConcurrency int
	RampDuration      time.Duration
	SteadyDuration    time.Duration
	AudioSeconds      int
	CancelRate        float64
	Seed              uint64
	SummaryOut        string
	Quiet             bool
}

// DefaultConfig 返回与 cmd/v2-loadgen CLI 默认值一致的配置。
func DefaultConfig() Config {
	return Config{
		URL:              "ws://127.0.0.1:8080/v2/asr",
		MetricsListen:    "127.0.0.1:9092",
		Sessions:         1,
		Timeout:          time.Minute,
		StartDelay:       5 * time.Second,
		ScrapeLinger:     10 * time.Second,
		MaxTimingChunks:  4096,
		MaxTimingResults: 4096,
		RampDuration:     20 * time.Second,
		SteadyDuration:   120 * time.Second,
		AudioSeconds:     6,
		Seed:             42,
	}
}

// Validate 校验配置合法性。
func (c Config) Validate() error {
	if c.URL == "" || c.MetricsListen == "" {
		return errors.New("invalid load configuration: url and metrics-listen are required")
	}
	if c.Sessions <= 0 || c.Interval < 0 || c.Timeout <= 0 || c.ScrapeLinger < 0 || c.StartDelay < 0 ||
		c.MaxTimingChunks < 0 || c.MaxTimingResults < 0 || c.SteadyConcurrency < 0 ||
		c.RampDuration < 0 || c.SteadyDuration < 0 || c.AudioSeconds <= 0 ||
		c.CancelRate < 0 || c.CancelRate > 1 {
		return errors.New("invalid load configuration")
	}
	return nil
}

func loadPCM(audioPath string, audioSeconds int) ([]byte, error) {
	if audioSeconds <= 0 {
		audioSeconds = 6
	}
	if audioPath == "" {
		return make([]byte, audioSeconds*audio.BytesPerSecond), nil
	}
	info, err := os.Stat(audioPath)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() || info.Size() <= 0 || info.Size()%audio.BytesDepth != 0 {
		return nil, fmt.Errorf("PCM input must be a nonempty, %d-byte sample-aligned regular file", audio.BytesDepth)
	}
	return os.ReadFile(audioPath)
}
