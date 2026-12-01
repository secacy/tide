package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/secacy/tide-artisan/internal/realasr"
	"github.com/secacy/tide-artisan/internal/telemetry"
	asrv1 "github.com/secacy/tide-artisan/proto/tide/asr/v1"
	"github.com/secacy/tide-artisan/workers/sherpa/internal/native"
	"google.golang.org/grpc"
)

type config struct {
	enableReplay       bool          // Explicit shared segmented replay handshake; default off.
	modelLifecycle       string                // per-session (default), resident or shared.
	metricsListenAddr    string                // 空字符串关闭 Prometheus 抓取入口。
	slowInjectListenAddr string                // 可选可控降速 HTTP 控制入口，仅 shared 模式允许；默认关闭。
	slowInjector         *realasr.SlowInjector // 由 run 按 slowInjectListenAddr 创建；默认 nil。
	listen               string                // 实际监听前仍由 net.Listen 校验地址。
	model              native.Config // 仅参数值；解析不加载模型或访问文件。
	maxAudioBytes      int           // 整场原始输入上限，默认 30 秒。
	segmentAudioBytes  int           // 0 使用单段模式，正偶数显式启用分段。
	resultInputAnchors bool          // 显式输出每条结果的输入位置和生成阶段。
	observeSegments    bool          // 显式实验观察；记录流边界和成功提交的样本摘要。
	maxSessions        int           // shared 模式的 RPC/执行器名额，其他模式仅支持 1。
	sharedSampleBytes  uint64        // shared float32 命令预算，0 使用 N*6400。
	fuseAcceptReady    bool          // 仅shared显式启用输入事务；默认false保持原路径。
}

// parseConfig 解析独立 Worker 参数；帮助输出不会创建原生对象。
func parseConfig(args []string, output io.Writer) (config, error) {
	cfg := config{}
	fs := flag.NewFlagSet("sherpa-asr-worker", flag.ContinueOnError)
	fs.SetOutput(output)
	fs.StringVar(&cfg.modelLifecycle, "model-lifecycle", "per-session", "model lifetime: per-session, resident or shared")
	fs.IntVar(&cfg.maxSessions, "max-sessions", 1, "whole-session limit; values above 1 require shared mode")
	fs.Uint64Var(&cfg.sharedSampleBytes, "shared-sample-bytes", 0, "shared float32 command payload budget including in-flight; 0 uses max-sessions*6400")
	fs.BoolVar(&cfg.fuseAcceptReady, "fuse-accept-ready", false, "opt-in shared Accept+Ready transaction; Ready errors return from Accept")
	fs.StringVar(&cfg.metricsListenAddr, "metrics-listen", "", "Prometheus scrape address; empty disables it")
	fs.StringVar(&cfg.slowInjectListenAddr, "slow-inject-listen", "", "opt-in HTTP address for runtime Decode slowdown injection (shared mode only); empty disables it")
	fs.StringVar(&cfg.listen, "listen", "127.0.0.1:50051", "gRPC TCP listen address")
	fs.StringVar(&cfg.model.ModelDir, "model-dir", "", "required fixed int8 Zipformer asset directory")
	fs.IntVar(&cfg.model.Threads, "threads", 2, "native CPU threads (1..16)")
	fs.IntVar(&cfg.maxAudioBytes, "max-audio-bytes", 960000, "whole-session PCM byte limit (positive even integer)")
	fs.IntVar(&cfg.segmentAudioBytes, "segment-audio-bytes", 0, "PCM bytes per segment; 0 disables segmentation")
	fs.BoolVar(&cfg.enableReplay, "enable-replay", false, "enable profile-checked Worker replay controls (shared segmented mode only)")
	fs.BoolVar(&cfg.resultInputAnchors, "result-input-anchors", false, "attach submitted input prefix and origin to recognition results")
	fs.BoolVar(&cfg.observeSegments, "observe-segments", false, "log segment lifecycle and submitted sample digests (requires segmentation)")
	if err := fs.Parse(args); err != nil {
		return config{}, err
	}
	if (cfg.modelLifecycle != "per-session" && cfg.modelLifecycle != "resident" && cfg.modelLifecycle != "shared") || fs.NArg() != 0 || strings.TrimSpace(cfg.listen) == "" || strings.TrimSpace(cfg.model.ModelDir) == "" || cfg.model.Threads < 1 || cfg.model.Threads > 16 || cfg.maxAudioBytes <= 0 || cfg.maxAudioBytes%2 != 0 || cfg.segmentAudioBytes < 0 || cfg.segmentAudioBytes%2 != 0 || cfg.segmentAudioBytes > cfg.maxAudioBytes || (cfg.observeSegments && cfg.segmentAudioBytes == 0) {
		return config{}, errors.New("require model-dir, nonempty listen, threads 1..16, positive even max-audio-bytes and even segment-audio-bytes in [0,max]; no positional arguments")
	}
	if cfg.maxSessions <= 0 || cfg.maxSessions > math.MaxInt/6400 || (cfg.modelLifecycle != "shared" && (cfg.maxSessions != 1 || cfg.sharedSampleBytes != 0 || cfg.fuseAcceptReady || cfg.slowInjectListenAddr != "")) || (cfg.modelLifecycle == "shared" && (cfg.observeSegments || cfg.sharedSampleBytes != 0 && cfg.sharedSampleBytes < 6400)) {
		return config{}, errors.New("require positive sessions and valid shared sample budget; multiple sessions, fusion and slow-inject-listen require shared mode; shared does not support observe-segments")
	}
	if cfg.enableReplay && (cfg.modelLifecycle != "shared" || cfg.segmentAudioBytes == 0 || cfg.fuseAcceptReady) {
		return config{}, errors.New("replay requires shared segmented mode without fusion")
	}
	return cfg, nil
}

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	cfg, err := parseConfig(os.Args[1:], os.Stdout)
	if errors.Is(err, flag.ErrHelp) {
		return
	}
	if err != nil {
		logger.Error("invalid configuration", "error", err)
		os.Exit(1)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	err = run(ctx, cfg, logger)
	stop() // os.Exit 不执行 defer，先显式注销信号。
	if err != nil {
		logger.Error("sherpa worker exited", "error", err)
		os.Exit(1)
	}
}

// run 在 resident 模式加载模型后才监听，返回前等待 handler 并释放模型。
// 返回前等待 handler 清理，ctx 取消只负责触发停服。
func run(ctx context.Context, cfg config, logger *slog.Logger) (runErr error) {
	if err := ctx.Err(); err != nil {
		return nil
	}
	started := time.Now()
	var w *realasr.Worker
	var limits realasr.Config
	var err error
	registry := telemetry.NewRegistry()
	var executor *realasr.Executor
	if cfg.modelLifecycle == "shared" {
		var metrics *sharedMetrics
		if cfg.metricsListenAddr != "" {
			metrics = newSharedMetrics(registry)
		}
		if cfg.slowInjectListenAddr != "" && cfg.slowInjector == nil {
			cfg.slowInjector = realasr.NewSlowInjector()
		}
		w, limits, executor, err = configuredSharedWorker(ctx, cfg, logger, metrics)
		if executor != nil {
			defer func() {
				executor.StopAccepting()
				waitErr := executor.Wait(context.Background())
				logger.Info("model_closed", "model_id", 1)
				runErr = errors.Join(runErr, waitErr)
			}()
		}
	} else if cfg.modelLifecycle == "resident" {
		var closeModel func() error
		w, limits, closeModel, err = configuredResidentWorker(ctx, cfg, logger)
		if closeModel != nil {
			defer func() { runErr = errors.Join(runErr, closeModel()) }()
		}
	} else {
		w, limits, err = configuredWorker(cfg, logger)
	}
	if err != nil {
		return err
	}
	server := grpc.NewServer(grpc.MaxRecvMsgSize(4096), grpc.WaitForHandlers(true))
	asrv1.RegisterASRServiceServer(server, w)
	if err := ctx.Err(); err != nil {
		return nil
	}
	listener, err := net.Listen("tcp", cfg.listen)
	if err != nil {
		return fmt.Errorf("listen for gRPC: %w", err)
	}
	defer listener.Close()

	if cfg.metricsListenAddr != "" {
		metricsServer, err := telemetry.Listen(cfg.metricsListenAddr, registry)
		if err != nil {
			return fmt.Errorf("listen for worker metrics: %w", err)
		}
		defer metricsServer.Close()
		logger.Info("metrics_listening", "address", metricsServer.Addr)
	}
	if cfg.slowInjectListenAddr != "" && cfg.slowInjector != nil {
		slowListener, err := net.Listen("tcp", cfg.slowInjectListenAddr)
		if err != nil {
			return fmt.Errorf("listen for slow injection control: %w", err)
		}
		slowServer := &http.Server{Handler: cfg.slowInjector.Handler(), ReadHeaderTimeout: 5 * time.Second}
		go func() { _ = slowServer.Serve(slowListener) }()
		defer func() {
			shutCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			_ = slowServer.Shutdown(shutCtx)
			cancel()
		}()
		logger.Info("slow_inject_listening", "address", slowListener.Addr().String())
	}
	logger.Info("listening", "address", listener.Addr().String(), "model_loaded", cfg.modelLifecycle == "resident" || cfg.modelLifecycle == "shared", "model_lifecycle", cfg.modelLifecycle, "startup_ms", float64(time.Since(started))/float64(time.Millisecond),
		"backend", "sherpa-onnx-go-macos@v1.13.8", "threads", cfg.model.Threads,
		"replay_profile", limits.ReplayProfile, "max_audio_bytes", limits.MaxAudioBytes, "max_chunk_bytes", limits.MaxChunkBytes, "max_text_bytes", limits.MaxTextBytes,
		"segment_audio_bytes", cfg.segmentAudioBytes, "observe_segments", cfg.observeSegments, "progress_available", false, "result_input_anchors", cfg.resultInputAnchors, "max_sessions", limits.MaxSessions, "fuse_accept_ready", cfg.fuseAcceptReady)
	if executor != nil {
		return serveShared(ctx, server, listener, 5*time.Second, executor)
	}
	return serve(ctx, server, listener, 5*time.Second)
}

// serve 同时观察 Serve 和外部停止；timeout 只限制自然收尾阶段。
// server 必须使用 WaitForHandlers(true)，Stop 才等待实际 handler 返回。
func serve(ctx context.Context, server *grpc.Server, listener net.Listener, timeout time.Duration) error {
	served := make(chan error, 1)
	go func() { served <- server.Serve(listener) }()
	select {
	case err := <-served:
		server.Stop()
		if err == nil {
			return errors.New("gRPC server stopped unexpectedly")
		}
		return fmt.Errorf("serve gRPC: %w", err)
	case <-ctx.Done():
	}
	graceful := make(chan struct{})
	go func() {
		server.GracefulStop()
		close(graceful)
	}()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	var shutdownErr error
	select {
	case <-graceful:
	case <-timer.C:
		select {
		case <-graceful:
		default:
			shutdownErr = errors.New("graceful shutdown expired; RPCs canceled")
			// 可以等待不可中断的原生调用；不承诺 timeout 内退出进程。
			server.Stop()
			<-graceful
		}
	}
	serveErr := <-served
	if serveErr != nil && !errors.Is(serveErr, grpc.ErrServerStopped) {
		shutdownErr = errors.Join(shutdownErr, fmt.Errorf("serve gRPC: %w", serveErr))
	}
	return shutdownErr
}
