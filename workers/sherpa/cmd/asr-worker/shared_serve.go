package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"time"

	"github.com/secacy/tide-artisan/internal/realasr"
	"google.golang.org/grpc"
)

// serveShared 把网络取消与 owner 清理并行推进。Stop 会先取消传输，
// 再等 handler，因此不能等 executor.Wait 后才调用 Stop。
func serveShared(ctx context.Context, server *grpc.Server, listener net.Listener, timeout time.Duration, executor *realasr.Executor) error {
	served := make(chan error, 1)
	go func() { served <- server.Serve(listener) }()
	var cause error
	select {
	case err := <-served:
		cause = fmt.Errorf("shared gRPC Serve ended: %v", err)
		executor.Abort(cause)
		server.Stop()
		return errors.Join(cause, executor.Wait(context.Background()))
	case <-executor.Failed():
		cause = realasr.ErrExecutorFault
		executor.Abort(cause)
		server.Stop()
		<-served
		return errors.Join(cause, executor.Wait(context.Background()))
	case <-ctx.Done():
	}
	executor.StopAccepting()
	graceful := make(chan struct{})
	go func() { server.GracefulStop(); close(graceful) }()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-graceful:
	case <-executor.Failed():
		cause = realasr.ErrExecutorFault
	case <-timer.C:
		cause = errors.New("shared graceful shutdown expired; RPCs canceled")
	}
	if cause != nil {
		executor.Abort(cause)
		server.Stop()
		<-graceful
	}
	serveErr := <-served
	if errors.Is(serveErr, grpc.ErrServerStopped) {
		serveErr = nil
	}
	return errors.Join(cause, serveErr, executor.Wait(context.Background()))
}
