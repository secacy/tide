package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"time"

	"github.com/secacy/tide-artisan/internal/realasr"
	"github.com/secacy/tide-artisan/workers/sherpa/internal/native"
)

// sharedLimits 在原生初始化前校验两个相同的名额上限和 float32 命令预算。
func sharedLimits(cfg config) (realasr.Config, realasr.ExecutorConfig, error) {
	n := cfg.maxSessions
	if n == 0 {
		n = 1
	}
	if n < 0 || n > math.MaxInt/6400 || cfg.sharedSampleBytes != 0 && cfg.sharedSampleBytes < 6400 || cfg.observeSegments {
		return realasr.Config{}, realasr.ExecutorConfig{}, errors.New("invalid shared capacity or sample budget")
	}
	budget := cfg.sharedSampleBytes
	if budget == 0 {
		budget = uint64(n) * 6400
	}
	audio := cfg.maxAudioBytes
	if audio == 0 {
		audio = 960000
	}
	limits := realasr.Config{MaxSessions: n, MaxAudioBytes: audio, MaxChunkBytes: 3200, MaxTextBytes: 4096, EmitInputAnchors: cfg.resultInputAnchors}
	return limits, realasr.ExecutorConfig{MaxSessions: n, MaxChunkSamples: 1600, MaxRetainedSampleBytes: budget, MaxTextBytes: 4096, FuseAcceptReady: cfg.fuseAcceptReady, SlowInjector: cfg.slowInjector}, nil
}

// configuredSharedWorker 加载一次模型并返回唯一 owner；代理不再经过日志包装。
// 资源日志在配置/服务 goroutine 中发布，owner 只执行有界指标观测。
func configuredSharedWorker(ctx context.Context, cfg config, logger *slog.Logger, metrics *sharedMetrics) (*realasr.Worker, realasr.Config, *realasr.Executor, error) {
	limits, ecfg, err := sharedLimits(cfg)
	if err != nil {
		return nil, limits, nil, err
	}
	if cfg.enableReplay {
		if cfg.segmentAudioBytes <= 0 || cfg.fuseAcceptReady {
			return nil, limits, nil, errors.New("invalid replay execution configuration")
		}
		limits.ReplayProfile, err = native.ReplayProfile(cfg.model, cfg.segmentAudioBytes, limits.MaxAudioBytes)
		if err != nil {
			return nil, limits, nil, err
		}
	}
	factory, err := native.NewSharedFactory(cfg.model)
	if err != nil {
		return nil, limits, nil, fmt.Errorf("configure shared factory: %w", err)
	}
	if metrics != nil {
		ecfg.Observe = metrics.observe
	}
	var executor *realasr.Executor
	var worker *realasr.Worker
	open := func(ctx context.Context) (realasr.SegmentedEngine, error) { return executor.Open(ctx) }
	if cfg.segmentAudioBytes == 0 {
		worker, err = realasr.New(limits, func(ctx context.Context) (realasr.Engine, error) { return open(ctx) })
	} else {
		worker, err = realasr.NewSegmented(limits, cfg.segmentAudioBytes, open)
	}
	if err != nil {
		return nil, limits, nil, err
	}
	start := time.Now()
	executor, err = realasr.StartExecutor(ctx, ecfg, factory)
	logCreation(logger, 1, start, err)
	if err != nil {
		return nil, limits, nil, err
	}
	if metrics != nil {
		metrics.executor = executor
	}
	return worker, limits, executor, nil
}
