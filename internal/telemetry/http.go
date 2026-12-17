// Package telemetry assembles the local Prometheus scrape endpoint.
package telemetry

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Server wraps a running Prometheus scrape HTTP server with deterministic goroutine join on Close/Shutdown.
type Server struct {
	Addr   string
	server *http.Server
	done   chan struct{}
}

// Close closes the underlying HTTP server and waits for its serving goroutine to exit.
func (s *Server) Close() error {
	if s == nil || s.server == nil {
		return nil
	}
	err := s.server.Close()
	<-s.done
	return err
}

// Shutdown gracefully shuts down the HTTP server and waits for its serving goroutine to exit.
func (s *Server) Shutdown(ctx context.Context) error {
	if s == nil || s.server == nil {
		return nil
	}
	err := s.server.Shutdown(ctx)
	<-s.done
	return err
}

// NewRegistry gives each command its own metrics and runtime collectors.
func NewRegistry() *prometheus.Registry {
	registry := prometheus.NewRegistry()
	registry.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	return registry
}

// Listen starts a scrape server on an explicit address and transfers shutdown to the caller.
func Listen(addr string, registry *prometheus.Registry) (*Server, error) {
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", promhttp.HandlerFor(registry, promhttp.HandlerOpts{}))
	httpServer := &http.Server{Addr: listener.Addr().String(), Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	done := make(chan struct{})
	go func() {
		defer close(done)
		if err := httpServer.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
			slog.Error("serve Prometheus metrics", "error", err)
		}
	}()
	return &Server{
		Addr:   httpServer.Addr,
		server: httpServer,
		done:   done,
	}, nil
}
