package main

import (
	"context"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/secacy/tide-artisan/internal/realasr"
	"github.com/secacy/tide-artisan/workers/sherpa/internal/native"
)

// configuredResidentWorker owns one model until all RPC handlers have returned.
func configuredResidentWorker(ctx context.Context, cfg config, logger *slog.Logger) (*realasr.Worker, realasr.Config, func() error, error) {
	start := time.Now()
	model, err := native.NewResidentModel(ctx, cfg.model)
	logCreation(logger, 1, start, err)
	limits := realasr.Config{MaxSessions: 1, MaxAudioBytes: cfg.maxAudioBytes, MaxChunkBytes: 3200, MaxTextBytes: 4096, EmitInputAnchors: cfg.resultInputAnchors}
	if err != nil {
		return nil, limits, nil, err
	}
	closeModel := func() error {
		start := time.Now()
		if err := model.Close(); err != nil {
			return err
		}
		logger.Info("model_closed", "model_id", 1, "close_ms", float64(time.Since(start))/float64(time.Millisecond))
		return nil
	}
	var session atomic.Uint64
	factory := func(ctx context.Context) (realasr.SegmentedEngine, error) {
		start := time.Now()
		stream, err := model.OpenStream(ctx)
		if err != nil {
			return nil, err
		}
		logged := &loggedSegmentedEngine{SegmentedEngine: stream, logger: logger,
			id: session.Add(1), observe: cfg.observeSegments, resident: true}
		logged.openSegment(true, time.Since(start))
		return logged, nil
	}
	var worker *realasr.Worker
	if cfg.segmentAudioBytes == 0 {
		worker, err = realasr.New(limits, func(ctx context.Context) (realasr.Engine, error) { return factory(ctx) })
	} else {
		worker, err = realasr.NewSegmented(limits, cfg.segmentAudioBytes, factory)
	}
	return worker, limits, closeModel, err
}
