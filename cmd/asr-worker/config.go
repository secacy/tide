package main

import (
	"flag"
	"fmt"
	"strings"
	"time"

	"github.com/secacy/tide-artisan/internal/mockasr"
)

// workerConfig 描述 Worker 的启动配置。
// 监听地址由命令运行层使用，Mock 描述音频处理与响应行为。
type workerConfig struct {
	MetricsListenAddr         string         // 空字符串关闭 Prometheus 抓取入口。
	ListenAddr                string         // gRPC TCP 监听地址，不能为空。
	DebugListenAddr           string         // HTTP 状态查询监听地址；空字符串表示关闭。
	GRPCMaxConcurrentStreams  uint           // gRPC 单连接最大并发流上限；0 使用 gRPC 默认值。
	GRPCInitialWindowSize     int            // gRPC 单流初始流控窗口（字节）；0 使用默认值。
	GRPCInitialConnWindowSize int            // gRPC 单连接初始流控窗口（字节）；0 使用默认值。
	Mock                      mockasr.Config // 传给 mockasr.New 的行为配置。
}

// parseWorkerConfig 将命令行参数转换成 Worker 启动配置。
// args 不包含程序名；本函数不创建 Worker、不监听端口、不退出进程。
// 请求帮助时返回 flag.ErrHelp，由 main 决定正常退出。
func parseWorkerConfig(args []string) (workerConfig, error) {
	cfg := workerConfig{
		ListenAddr: ":50051",
		Mock: mockasr.Config{
			PartialEvery:  500 * time.Millisecond,
			ResponseDelay: 50 * time.Millisecond,
			PartialTexts: []string{
				"今", "今天", "今天天气", "今天天气不错",
			},
			FinalText: "今天天气不错",
		},
	}

	fs := flag.NewFlagSet("asr-worker", flag.ContinueOnError)
	fs.StringVar(&cfg.MetricsListenAddr, "metrics-listen", "", "Prometheus scrape address; empty disables it")

	fs.StringVar(
		&cfg.ListenAddr,
		"listen",
		cfg.ListenAddr,
		"TCP listen address",
	)
	fs.IntVar(
		&cfg.Mock.ProcessingConcurrency,
		"processing-concurrency",
		cfg.Mock.ProcessingConcurrency,
		"maximum number of audio chunks processed concurrently; 0 disables the shared limit",
	)
	fs.DurationVar(
		&cfg.Mock.ProcessingDelay,
		"processing-delay",
		cfg.Mock.ProcessingDelay,
		"processing delay for each valid audio chunk",
	)
	fs.DurationVar(
		&cfg.Mock.ResponseDelay,
		"response-delay",
		cfg.Mock.ResponseDelay,
		"delay before sending ASR responses",
	)
	fs.StringVar(
		&cfg.DebugListenAddr,
		"debug-listen",
		cfg.DebugListenAddr,
		"HTTP status query listen address; empty disables it (for example 127.0.0.1:50081)",
	)
	fs.BoolVar(&cfg.Mock.EnableReplay, "enable-replay", false, "enable segmented replay protocol mode (ReplayStart/Ready/Fence/Timing)")
	fs.StringVar(&cfg.Mock.ReplayProfile, "replay-profile", "", "replay profile identifier in replay mode")
	fs.Uint64Var(&cfg.Mock.SegmentBytes, "segment-audio-bytes", 0, "replay segment bytes; 0 uses default 640000")
	fs.Uint64Var(&cfg.Mock.MaxAudioBytes, "max-audio-bytes", 0, "replay max audio bytes per session; 0 uses default 19200000")
	fs.BoolVar(&cfg.Mock.EmitInputAnchors, "result-input-anchors", false, "emit InputAnchor on partial/final responses in non-replay mode")
	fs.DurationVar(&cfg.Mock.PartialEvery, "partial-every", cfg.Mock.PartialEvery, "audio duration interval between partial responses")
	fs.UintVar(&cfg.GRPCMaxConcurrentStreams, "grpc-max-concurrent-streams", 0, "gRPC server MaxConcurrentStreams; 0 uses gRPC default")
	fs.IntVar(&cfg.GRPCInitialWindowSize, "grpc-initial-window-size", 0, "gRPC server InitialWindowSize in bytes; 0 uses default")
	fs.IntVar(&cfg.GRPCInitialConnWindowSize, "grpc-initial-conn-window-size", 0, "gRPC server InitialConnWindowSize in bytes; 0 uses default")

	if err := fs.Parse(args); err != nil {
		return workerConfig{}, err
	}

	if fs.NArg() != 0 {
		return workerConfig{}, fmt.Errorf("unexpected positional arguments: %v", fs.Args())
	}

	if strings.TrimSpace(cfg.ListenAddr) == "" {
		return workerConfig{}, fmt.Errorf("missing listen address")
	}

	if cfg.DebugListenAddr != "" && strings.TrimSpace(cfg.DebugListenAddr) == "" {
		return workerConfig{}, fmt.Errorf("debug-listen must not contain only whitespace")
	}

	if cfg.Mock.ProcessingDelay < 0 {
		return workerConfig{}, fmt.Errorf("processing-delay must be >= 0")
	}

	if cfg.Mock.ResponseDelay < 0 {
		return workerConfig{}, fmt.Errorf("response-delay must be >= 0")
	}

	return cfg, nil
}
