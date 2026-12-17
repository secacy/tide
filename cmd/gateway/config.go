package main

import (
	"encoding/hex"
	"flag"
	"fmt"
	"strings"

	"github.com/secacy/tide-artisan/internal/gateway"
	"github.com/secacy/tide-artisan/internal/workerpool"
)

const (
	workerStrategyRoundRobin         = "round_robin"
	workerStrategyWeightedRoundRobin = "weighted_round_robin"
	workerStrategySWRR               = "swrr"
	workerStrategyP2CEWMA            = "p2c_ewma"
	workerStrategyFullScanEWMA       = "fullscan_ewma"
)

// gatewayConfig 描述 Gateway 进程的启动配置。
type gatewayConfig struct {
	Failover       *gateway.FailoverConfig   // nil keeps the old routing and RPC semantics.
	Adaptive       workerpool.AdaptiveConfig // failover 模式下的统一选路与慢态恢复配置。
	WorkerCapacity int                       // local per-instance slots in explicit failover mode.
	WorkerAddrs    []string                  // 有序后端地址；顺序决定选择顺序，加权策略按相同位置对应权重。

	WorkerStrategy string  // 已校验的选择策略，默认为普通轮询。
	WorkerWeights  []int64 // 加权策略的正权重列表；普通轮询时为 nil。

	MetricsListenAddr         string         // 空字符串关闭 Prometheus 抓取入口。
	PprofListenAddr           string         // 空字符串关闭独立 pprof HTTP 入口。
	EnableDebugGC             bool           // 显式启用 POST /debug/gc 强制 GC 端点；默认关闭。
	MutexProfileFraction      int            // >0 时开启 runtime.SetMutexProfileFraction。
	BlockProfileRate          int            // >0 时开启 runtime.SetBlockProfileRate。
	GRPCInitialWindowSize     int            // gRPC 客户端单流初始窗口（字节）；0 使用默认。
	GRPCInitialConnWindowSize int            // gRPC 客户端单连接初始窗口（字节）；0 使用默认。
	GRPCConnsPerWorker        int            // 每个 Worker 的独立 gRPC 连接数；0 或 1 使用单连接。
	ListenAddr                string         // HTTP/WebSocket 监听地址，默认 :8080。
	Gateway                   gateway.Config // 会话处理与保护配置。
}

// parseGatewayConfig 解析启动参数，不创建连接或启动服务。
// 地址列表在此校验；音频预算等业务配置继续由 gateway.New 校验。
func parseGatewayConfig(args []string) (gatewayConfig, error) {
	cfg := gatewayConfig{
		WorkerAddrs:    []string{"localhost:50051"},
		WorkerStrategy: workerStrategyRoundRobin,
		Gateway:        gateway.Config{MaxMessageBytes: 1024 * 1024},
	}
	workerAddrs := strings.Join(cfg.WorkerAddrs, ",")
	var workerWeights string
	var enableV2, enableFailover bool
	var v2MaxHandshakes int
	var fc gateway.FailoverConfig
	fs := flag.NewFlagSet("gateway", flag.ContinueOnError)
	fs.StringVar(&cfg.ListenAddr, "listen", "", "HTTP/WebSocket listen address; empty uses :8080")
	fs.StringVar(&cfg.MetricsListenAddr, "metrics-listen", "", "Prometheus scrape address, e.g. 127.0.0.1:9091; empty disables it")
	fs.StringVar(&cfg.PprofListenAddr, "pprof-listen", "", "pprof HTTP listen address, e.g. 127.0.0.1:6060; empty disables it")
	fs.BoolVar(&cfg.EnableDebugGC, "enable-debug-gc", false, "opt in to POST /debug/gc forced-GC debug endpoint for soak verification")
	fs.IntVar(&cfg.MutexProfileFraction, "mutex-profile-fraction", 0, "runtime.SetMutexProfileFraction value; 0 disables it")
	fs.IntVar(&cfg.BlockProfileRate, "block-profile-rate", 0, "runtime.SetBlockProfileRate nanoseconds value; 0 disables it")
	fs.IntVar(&cfg.GRPCInitialWindowSize, "grpc-initial-window-size", 0, "gRPC client InitialWindowSize in bytes; 0 uses default")
	fs.IntVar(&cfg.GRPCInitialConnWindowSize, "grpc-initial-conn-window-size", 0, "gRPC client InitialConnWindowSize in bytes; 0 uses default")
	fs.IntVar(&cfg.GRPCConnsPerWorker, "grpc-conns-per-worker", 0, "number of independent gRPC connections per Worker; 0 or 1 uses single connection")
	fs.IntVar(&cfg.Gateway.MaxSessions, "max-sessions", 0, "logical session limit including detached retention; 0 uses Gateway default")
	fs.IntVar(&v2MaxHandshakes, "v2-max-handshakes", 0, "v2 concurrent handshake limit; 0 uses Gateway default (64)")
	fs.BoolVar(&enableFailover, "enable-worker-failover", false, "opt in to segmented Worker failover on v2")
	fs.IntVar(&cfg.WorkerCapacity, "worker-capacity", 2, "local slots per independent Worker in failover mode")
	fs.StringVar(&fc.Profile, "replay-profile", "", "matching Worker replay_profile SHA256")
	fs.Uint64Var(&fc.SegmentBytes, "replay-segment-bytes", 0, "fixed PCM segment bytes; must match Workers")
	fs.Uint64Var(&fc.MaxAudioBytes, "replay-max-audio-bytes", 0, "logical session PCM limit; must match Workers")
	fs.Uint64Var(&fc.MaxReplayBytes, "replay-max-bytes", 0, "per-session replay PCM retention cap in bytes; 0 uses default 2MiB")
	fs.Uint64Var(&fc.GlobalReplayBytes, "replay-global-bytes", 0, "global replay PCM retention cap in bytes; 0 uses default 64MiB")
	fs.DurationVar(&fc.FenceInterval, "replay-fence-interval", 0, "execution fence interval in failover mode; 0 uses default")
	fs.Uint64Var(&cfg.Adaptive.Seed, "adaptive-seed", 0, "P2C random seed in failover mode")
	fs.Float64Var(&cfg.Adaptive.AbsThresholdMs, "slow-abs-threshold-ms", 0, "absolute EWMA threshold (ms) to mark SlowDegraded")
	fs.Float64Var(&cfg.Adaptive.RelativeRatio, "slow-relative-ratio", 0, "relative ratio over healthy median to mark SlowDegraded")
	fs.DurationVar(&cfg.Adaptive.SustainedWindow, "slow-sustained-window", 0, "sustained breach duration before entering SlowDegraded")
	fs.DurationVar(&cfg.Adaptive.InitialCooldown, "slow-cooldown", 0, "initial SlowDegraded cooldown before HalfOpen")
	fs.DurationVar(&cfg.Adaptive.ProbeWindow, "slow-probe-window", 0, "continuous healthy duration required in HalfOpen")
	fs.Uint64Var(&cfg.Adaptive.ProbeMinSamples, "slow-probe-min-samples", 0, "minimum real Decode samples required in HalfOpen")
	fs.BoolVar(&fc.SlowMigration.Enabled, "enable-slow-migration", false, "enable proactive slow-node drain and soft-watermark pre-fuse migration")
	fs.Uint64Var(&fc.SlowMigration.BacklogHardBytes, "slow-backlog-hard-bytes", 0, "unacked PCM byte hard fuse watermark checked on FenceAck; 0 disables unless slow migration enabled")
	fs.Uint64Var(&fc.SlowMigration.BacklogSoftBytes, "slow-backlog-soft-bytes", 0, "unacked PCM byte soft watermark for pre-fuse migration")
	fs.DurationVar(&fc.SlowMigration.DrainDebounce, "slow-drain-debounce", 0, "debounce duration after SlowDegraded before proactive drain")
	fs.IntVar(&fc.SlowMigration.MaxConcurrentSlow, "slow-max-concurrent", 0, "maximum concurrent slow migrations")
	fs.DurationVar(&fc.SlowMigration.SessionCooldown, "slow-session-cooldown", 0, "per-session cooldown between slow migrations")
	fs.IntVar(&fc.SlowMigration.MaxSlowAttempts, "slow-max-attempts", 0, "maximum slow migrations per logical session")
	fs.Float64Var(&fc.SlowMigration.MinGainRatio, "slow-min-gain-ratio", 0, "required target_ewma / current_ewma improvement ratio for slow migration")
	fs.BoolVar(&enableV2, "enable-v2", true, "enable the resumable /v2/asr endpoint")
	fs.Int64Var(
		&cfg.Gateway.MaxPendingAudioBytes,
		"max-pending-audio-bytes",
		0,
		"maximum pending raw audio bytes; 0 disables the limit, positive values enable it, negative values are invalid",
	)
	fs.StringVar(
		&workerAddrs,
		"workers",
		workerAddrs,
		"comma-separated list of gRPC worker addresses; order determines worker selection order and corresponding weight positions",
	)
	fs.StringVar(
		&cfg.WorkerStrategy,
		"worker-strategy",
		workerStrategyRoundRobin,
		"worker selection strategy: round_robin, weighted_round_robin, swrr, p2c_ewma, or fullscan_ewma",
	)
	fs.StringVar(
		&workerWeights,
		"worker-weights",
		"",
		"comma-separated positive worker weights; required for weighted_round_robin",
	)

	if err := fs.Parse(args); err != nil {
		return gatewayConfig{}, err
	}

	if fs.NArg() != 0 {
		return gatewayConfig{}, fmt.Errorf("unexpected positional arguments: %v", fs.Args())
	}

	addrs, err := parseWorkerAddresses(workerAddrs)
	if err != nil {
		return gatewayConfig{}, err
	}

	weightsProvided := false
	fs.Visit(func(f *flag.Flag) {
		if f.Name == "worker-weights" {
			weightsProvided = true
		}
	})

	switch cfg.WorkerStrategy {
	case workerStrategyRoundRobin, workerStrategyP2CEWMA, workerStrategyFullScanEWMA:
		if weightsProvided {
			return gatewayConfig{}, fmt.Errorf("worker weights must not be provided for strategy %q", cfg.WorkerStrategy)
		}

	case workerStrategyWeightedRoundRobin:
		if !weightsProvided || workerWeights == "" {
			return gatewayConfig{}, fmt.Errorf("worker weights are required for strategy %q", workerStrategyWeightedRoundRobin)
		}
		weights, err := parseWorkerWeights(workerWeights, len(addrs))
		if err != nil {
			return gatewayConfig{}, err
		}
		cfg.WorkerWeights = weights

	case workerStrategySWRR:
		if weightsProvided {
			weights, err := parseWorkerWeights(workerWeights, len(addrs))
			if err != nil {
				return gatewayConfig{}, err
			}
			cfg.WorkerWeights = weights
		}

	default:
		return gatewayConfig{}, fmt.Errorf("unknown worker strategy %q", cfg.WorkerStrategy)
	}

	if enableFailover {
		digest, e := hex.DecodeString(fc.Profile)
		if !enableV2 || cfg.WorkerStrategy == workerStrategyWeightedRoundRobin || cfg.WorkerCapacity <= 0 || cfg.Gateway.MaxPendingAudioBytes != 0 || e != nil || len(digest) != 32 || fc.SegmentBytes == 0 || fc.SegmentBytes%2 != 0 || fc.MaxAudioBytes < fc.SegmentBytes || fc.MaxAudioBytes%2 != 0 {
			return gatewayConfig{}, fmt.Errorf("failover requires v2, compatible worker-strategy, positive worker-capacity, matching SHA256 profile/even PCM bounds and disabled processed-audio budget")
		}
		fc.Profile = hex.EncodeToString(digest)
		cfg.Failover = &fc
		switch cfg.WorkerStrategy {
		case workerStrategyRoundRobin:
			cfg.Adaptive.Strategy = workerpool.StrategyHealthyMaxFree
		case workerStrategySWRR:
			cfg.Adaptive.Strategy = workerpool.StrategySWRR
			cfg.Adaptive.Weights = cfg.WorkerWeights
		case workerStrategyP2CEWMA:
			cfg.Adaptive.Strategy = workerpool.StrategyP2CEWMA
		case workerStrategyFullScanEWMA:
			cfg.Adaptive.Strategy = workerpool.StrategyFullScanEWMA
		}
	} else {
		if cfg.WorkerStrategy == workerStrategySWRR || cfg.WorkerStrategy == workerStrategyP2CEWMA || cfg.WorkerStrategy == workerStrategyFullScanEWMA {
			return gatewayConfig{}, fmt.Errorf("strategy %q requires enable-worker-failover", cfg.WorkerStrategy)
		}
		invalid := false
		fs.Visit(func(f *flag.Flag) {
			if f.Name == "worker-capacity" || f.Name == "enable-slow-migration" || strings.HasPrefix(f.Name, "replay-") || strings.HasPrefix(f.Name, "adaptive-") || strings.HasPrefix(f.Name, "slow-") {
				invalid = true
			}
		})
		if invalid {
			return gatewayConfig{}, fmt.Errorf("replay/adaptive flags require enable-worker-failover")
		}
		cfg.WorkerCapacity = 0 // Preserve legacy configuration values when replay is off.
	}
	cfg.WorkerAddrs = addrs
	if enableV2 {
		cfg.Gateway.V2 = &gateway.V2Config{MaxHandshakes: v2MaxHandshakes}
	}
	return cfg, nil
}
