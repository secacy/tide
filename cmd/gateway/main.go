package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"runtime"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/secacy/tide-artisan/internal/gateway"
	"github.com/secacy/tide-artisan/internal/telemetry"
	"github.com/secacy/tide-artisan/internal/workerpool"
	asrv1 "github.com/secacy/tide-artisan/proto/tide/asr/v1"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

const (
	gatewayAddr     = ":8080"          // WebSocket Gateway 对外监听地址
	shutdownTimeout = 15 * time.Second // HTTP Server 优雅关闭和已有会话退出的等待时间上限
)

func main() {
	cfg, err := parseGatewayConfig(os.Args[1:])
	if errors.Is(err, flag.ErrHelp) {
		return
	}
	if err != nil {
		slog.Error("invalid gateway configuration", "error", err)
		os.Exit(1)
	}

	// SIGINT 对应 Ctrl+C，SIGTERM 通常用于容器或进程管理器停止服务。
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := run(ctx, cfg); err != nil {
		slog.Error("gateway exited with error", "error", err)
		os.Exit(1)
	}
}

// run 根据启动配置组装后端客户端、选择器和 Gateway，并协调退出。
// 所有后端客户端由本函数创建和关闭，会话只拥有自己的 RPC stream。
func run(ctx context.Context, cfg gatewayConfig) error {
	if cfg.MutexProfileFraction > 0 {
		runtime.SetMutexProfileFraction(cfg.MutexProfileFraction)
	}
	if cfg.BlockProfileRate > 0 {
		runtime.SetBlockProfileRate(cfg.BlockProfileRate)
	}
	if cfg.PprofListenAddr != "" {
		pprofServer, err := startPprofServer(cfg.PprofListenAddr)
		if err != nil {
			return fmt.Errorf("listen for gateway pprof: %w", err)
		}
		defer pprofServer.Close()
		slog.Info("gateway pprof listening", "address", pprofServer.Addr)
	}

	var conns []*grpc.ClientConn
	defer func() {
		for _, conn := range conns {
			_ = conn.Close()
		}
	}()

	dialOpts := []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}
	if cfg.GRPCInitialWindowSize > 0 {
		dialOpts = append(dialOpts, grpc.WithInitialWindowSize(int32(cfg.GRPCInitialWindowSize)))
	}
	if cfg.GRPCInitialConnWindowSize > 0 {
		dialOpts = append(dialOpts, grpc.WithInitialConnWindowSize(int32(cfg.GRPCInitialConnWindowSize)))
	}
	connsPerWorker := cfg.GRPCConnsPerWorker
	if connsPerWorker <= 0 {
		connsPerWorker = 1
	}

	workers := make([]workerpool.Worker, 0, len(cfg.WorkerAddrs))

	for _, addr := range cfg.WorkerAddrs {
		var client asrv1.ASRServiceClient
		if connsPerWorker == 1 {
			conn, err := grpc.NewClient(addr, dialOpts...)
			if err != nil {
				return fmt.Errorf("create worker grpc client %q: %w", addr, err)
			}
			conns = append(conns, conn)
			client = asrv1.NewASRServiceClient(conn)
		} else {
			subClients := make([]asrv1.ASRServiceClient, 0, connsPerWorker)
			for range connsPerWorker {
				conn, err := grpc.NewClient(addr, dialOpts...)
				if err != nil {
					return fmt.Errorf("create worker grpc client %q: %w", addr, err)
				}
				conns = append(conns, conn)
				subClients = append(subClients, asrv1.NewASRServiceClient(conn))
			}
			client = workerpool.NewMultiConnASRClient(subClients)
		}

		workers = append(workers, workerpool.Worker{
			ID:     addr,
			Client: client,
		})
	}

	var pool gateway.WorkerSelector
	var err error
	if cfg.Failover == nil {
		pool, err = newWorkerSelector(
			workers,
			cfg.WorkerStrategy,
			cfg.WorkerWeights,
		)
		if err != nil {
			return fmt.Errorf("create worker selector: %w", err)
		}
	}

	strategy := cfg.WorkerStrategy
	if cfg.Failover != nil {
		strategy = string(cfg.Adaptive.Strategy)
	}
	slog.Info("gateway backend configuration",
		"strategy", strategy,
		"workers", cfg.WorkerAddrs,
		"weights", cfg.WorkerWeights,
	)

	sessionCtx, cancelSessions := context.WithCancel(context.Background()) // sessionCtx 管理本 Gateway 所有会话的停止通知
	defer cancelSessions()
	var metricsRegistry *prometheus.Registry
	if cfg.MetricsListenAddr != "" {
		metricsRegistry = telemetry.NewRegistry()
		cfg.Gateway.Metrics = gateway.NewMetrics(metricsRegistry)
	}
	var wsGateway *gateway.Gateway
	if cfg.Failover != nil {
		capacities := make([]workerpool.WorkerCapacity, len(workers))
		for i, w := range workers {
			capacities[i] = workerpool.WorkerCapacity{Worker: w, Limit: cfg.WorkerCapacity}
		}
		adaptiveCfg := cfg.Adaptive
		adaptiveCfg.OnHealthChange = func(tr workerpool.HealthTransition) {
			slog.Info("worker_health_transition",
				"worker", tr.WorkerID,
				"from", tr.From.String(),
				"to", tr.To.String(),
				"reason", tr.Reason,
				"ewma_ms", tr.EWMAMs,
				"median_ms", tr.MedianMs,
			)
		}
		var fp *workerpool.FailoverPool
		fp, err = workerpool.NewAdaptivePool(capacities, adaptiveCfg)
		if err == nil {
			wsGateway, err = gateway.NewWithFailover(sessionCtx, fp, cfg.Gateway, *cfg.Failover)
		}
	} else {
		wsGateway, err = gateway.New(sessionCtx, pool, cfg.Gateway)
	}
	if err != nil {
		return fmt.Errorf("create gateway: %w", err)
	}

	if metricsRegistry != nil {
		metricsRegistry.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "tide_gateway_active_sessions",
			Help: "Logical session slots held, including detach retention and cleanup.",
		}, func() float64 { return float64(wsGateway.Snapshot().ActiveSessions) }))
		if workerCollector := wsGateway.WorkerMetricsCollector(); workerCollector != nil {
			metricsRegistry.MustRegister(workerCollector)
		}
		metricsServer, err := telemetry.Listen(cfg.MetricsListenAddr, metricsRegistry)
		if err != nil {
			return fmt.Errorf("listen for gateway metrics: %w", err)
		}
		defer metricsServer.Close()
		slog.Info("gateway metrics listening", "address", metricsServer.Addr)
	}

	listenAddr := cfg.ListenAddr
	if listenAddr == "" {
		listenAddr = gatewayAddr
	}
	server := &http.Server{
		Addr:              listenAddr,
		Handler:           routesWithOptions(wsGateway, cfg.EnableDebugGC),
		ReadHeaderTimeout: 5 * time.Second,
	}

	return serve(ctx, server, wsGateway, cancelSessions)
}

// routes 负责声明 Gateway 默认暴露的 HTTP 接口（不开启 POST /debug/gc）。
func routes(wsGateway *gateway.Gateway) http.Handler {
	return routesWithOptions(wsGateway, false)
}

func routesWithOptions(wsGateway *gateway.Gateway, enableDebugGC bool) http.Handler {
	mux := http.NewServeMux()

	// WebSocket v2 可恢复逻辑会话入口；显式禁用时返回 404。
	mux.HandleFunc("/v2/asr", wsGateway.ServeV2HTTP)

	// 查询 Gateway 当前会话状态、Worker 调度快照与 Go 运行时指标，不占用会话名额。
	mux.HandleFunc("GET /debug/gateway", gatewaySnapshotHandler(wsGateway))
	mux.HandleFunc("GET /debug/workers", workerSnapshotsHandler(wsGateway))
	mux.HandleFunc("GET /debug/runtime", runtimeSnapshotHandler(wsGateway))
	if enableDebugGC {
		mux.HandleFunc("POST /debug/gc", forceGCHandler(wsGateway))
	}

	// 简单的进程存活检查
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})

	return mux
}

// serve 运行 HTTP 服务，并协调服务退出时的清理。
//
// 它同时处理两个事件：
//  1. HTTP Server 自身发生异常；
//  2. 应用 Context 被取消，需要优雅关闭。
//
// ctx 表示外部退出请求；HTTP 服务异常也会触发关闭流程。
// wsGateway 用于停止接入和等待会话退出。
// cancelSessions 用于通知已有会话停止。
//
// HTTP 关闭或会话等待失败时返回错误，不能报告清理成功。
func serve(ctx context.Context, server *http.Server, wsGateway *gateway.Gateway, cancelSessions context.CancelFunc) error {
	listener, err := net.Listen("tcp", server.Addr)
	if err != nil {
		return fmt.Errorf("listen on %s: %w", server.Addr, err)
	}

	slog.Info("websocket gateway listening on " + server.Addr)

	group, groupCtx := errgroup.WithContext(ctx)

	// cleanupErr 仅由关闭 goroutine 写入。
	// 外层在 group.Wait 返回后读取，避免并发读写。
	var cleanupErr error

	// HTTP Server 主循环：真实错误通过返回值触发 groupCtx 取消。
	group.Go(func() error {
		err := server.Serve(listener)
		// Shutdown 会让 Serve 返回 http.ErrServerClosed。这是预期的正常退出，不应该作为错误返回。
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			return fmt.Errorf("serve HTTP: %w", err)
		}
		return nil
	})

	// 收到停止通知后，执行关闭并收集清理错误
	group.Go(func() error {
		<-groupCtx.Done()
		var errs []error
		slog.Info("shutting down websocket gateway")

		// 停止接纳新会话
		wsGateway.StopAccepting()
		// 向所有继承 sessionCtx 的会话发送停止通知
		cancelSessions()

		shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
		defer cancel()
		// 关闭 HTTP 服务
		if err := server.Shutdown(shutdownCtx); err != nil { // server.Serve 由 server.Shutdown() 来停止服务。
			errs = append(errs, fmt.Errorf("shutdown HTTP server: %w", err))
			if err := server.Close(); err != nil { // 关闭剩余普通 HTTP 连接
				errs = append(errs, fmt.Errorf("close HTTP server: %w", err))
			}
		}
		// 等待会话完成清理
		if err := wsGateway.Wait(shutdownCtx); err != nil {
			errs = append(errs, fmt.Errorf("wait WebSocket sessions: %w", err))
		}
		cleanupErr = errors.Join(errs...)
		return nil
	})

	serveErr := group.Wait()

	// 返回运行和清理结果
	return errors.Join(serveErr, cleanupErr)
}
