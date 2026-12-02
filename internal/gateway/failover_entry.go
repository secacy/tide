package gateway

import (
	"context"
	"fmt"
)

// prepareFailoverWorker gives logical RPC cancellation to the session and all
// physical leases to the actor. Entry rollback joins the actor even before the
// legacy uploader/receiver have started; no lease is released by two owners.
func (g *Gateway) prepareFailoverWorker(entryCtx context.Context) (w *sessionWorker, err error) {
	rpcCtx, cancel := context.WithCancelCause(g.ctx)
	stop := forwardEntryCancellation(entryCtx, cancel)
	var stream *failoverStream
	transferred := false
	defer func() {
		stop()
		if !transferred {
			cancel(err)
			if stream != nil {
				<-stream.done
			}
		}
	}()
	if cause := context.Cause(entryCtx); cause != nil {
		return nil, cause
	}
	stream, err = newFailoverStream(rpcCtx, g.failover, g.cfg.WorkerSendTimeout)
	if cause := context.Cause(entryCtx); cause != nil {
		return nil, cause
	}
	if cause := context.Cause(rpcCtx); cause != nil {
		return nil, cause
	}
	if err != nil {
		return nil, fmt.Errorf("%w: %w", errV2WorkerUnavailable, err)
	}
	w, err = newSessionWorker(sessionWorkerConfig{
		rpcCtx: rpcCtx, cancelRPC: cancel, stream: stream, sendTimeout: g.cfg.WorkerSendTimeout, tailTimeout: g.cfg.TailTimeout,
		inputProgressTimeout: g.v2.InputProgressTimeout, statusTimeout: g.v2.WorkerStatusTimeout, resultRetentionTimeout: g.v2.ResultRetentionTimeout,
		maxAudioBytes: g.v2.MaxAudioBytes, maxAudioChunks: g.v2.MaxAudioChunks, maxResultBytes: g.v2.MaxResultBytes, maxResults: g.v2.MaxResults,
	})
	if err != nil {
		return nil, err
	}
	w.failover = stream
	w.buffers.metrics = g.cfg.Metrics
	// Actor admission is not a physical gRPC Send; the attempt writer observes it.
	w.uploader.metrics = nil
	w.receiver.latency = g.latency
	stop()
	if cause := context.Cause(entryCtx); cause != nil {
		return nil, cause
	}
	if cause := context.Cause(rpcCtx); cause != nil {
		return nil, cause
	}
	transferred = true
	return w, nil
}
