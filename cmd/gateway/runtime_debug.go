package main

import (
	"encoding/json"
	"log/slog"
	"math"
	"net"
	"net/http"
	"net/http/pprof"
	"runtime"
	"runtime/metrics"
	"time"

	"github.com/secacy/tide-artisan/internal/gateway"
)

// gcPauseHistJSON 保存 runtime/metrics `/gc/pauses:seconds` 的原始直方图桶，支持离线精准差分算 STW 分位数。
type gcPauseHistJSON struct {
	Buckets []float64 `json:"buckets"`
	Counts  []uint64  `json:"counts"`
}

// runtimeSnapshotJSON 描述 Gateway 进程级 Go 运行时与内部附加延迟快照。
type runtimeSnapshotJSON struct {
	TimestampUnixNs      int64                           `json:"timestamp_unix_ns"`
	NumGoroutine         int                             `json:"num_goroutine"`
	LiveHeapBytes        uint64                          `json:"live_heap_bytes"`
	HeapUnusedBytes      uint64                          `json:"heap_unused_bytes"`
	HeapAllocTotalBytes  uint64                          `json:"heap_alloc_total_bytes"`
	HeapAllocTotalObjs   uint64                          `json:"heap_alloc_total_objects"`
	GCCyclesTotal        uint64                          `json:"gc_cycles_total"`
	GCCPUSeconds         float64                         `json:"gc_cpu_seconds"`
	TotalCPUSeconds      float64                         `json:"total_cpu_seconds"`
	GCPauses             gcPauseHistJSON                 `json:"gc_pauses"`
	InternalLatency      gateway.InternalLatencySnapshot `json:"internal_latency"`
}

func collectRuntimeSnapshot(wsGateway *gateway.Gateway) runtimeSnapshotJSON {
	samples := []metrics.Sample{
		{Name: "/memory/classes/heap/objects:bytes"},
		{Name: "/memory/classes/heap/unused:bytes"},
		{Name: "/gc/heap/allocs:bytes"},
		{Name: "/gc/heap/allocs:objects"},
		{Name: "/gc/cycles/total:gc-cycles"},
		{Name: "/cpu/classes/gc/total:cpu-seconds"},
		{Name: "/cpu/classes/total:cpu-seconds"},
		{Name: "/gc/pauses:seconds"},
	}
	metrics.Read(samples)

	snap := runtimeSnapshotJSON{
		TimestampUnixNs: time.Now().UnixNano(),
		NumGoroutine:    runtime.NumGoroutine(),
		InternalLatency: wsGateway.InternalLatencySnapshot(),
	}
	for _, s := range samples {
		switch s.Value.Kind() {
		case metrics.KindUint64:
			v := s.Value.Uint64()
			switch s.Name {
			case "/memory/classes/heap/objects:bytes":
				snap.LiveHeapBytes = v
			case "/memory/classes/heap/unused:bytes":
				snap.HeapUnusedBytes = v
			case "/gc/heap/allocs:bytes":
				snap.HeapAllocTotalBytes = v
			case "/gc/heap/allocs:objects":
				snap.HeapAllocTotalObjs = v
			case "/gc/cycles/total:gc-cycles":
				snap.GCCyclesTotal = v
			}
		case metrics.KindFloat64:
			v := s.Value.Float64()
			switch s.Name {
			case "/cpu/classes/gc/total:cpu-seconds":
				snap.GCCPUSeconds = v
			case "/cpu/classes/total:cpu-seconds":
				snap.TotalCPUSeconds = v
			}
		case metrics.KindFloat64Histogram:
			h := s.Value.Float64Histogram()
			if h != nil {
				// JSON 不支持 +Inf / -Inf，将无穷边界替换为大常数或 0 方便离线解析。
				buckets := make([]float64, len(h.Buckets))
				for i, b := range h.Buckets {
					switch {
					case math.IsInf(b, -1):
						buckets[i] = 0
					case math.IsInf(b, 1):
						buckets[i] = 1e9
					default:
						buckets[i] = b
					}
				}
				counts := make([]uint64, len(h.Counts))
				copy(counts, h.Counts)
				snap.GCPauses = gcPauseHistJSON{Buckets: buckets, Counts: counts}
			}
		}
	}
	return snap
}

func writeJSONSnapshot(w http.ResponseWriter, payload any) {
	data, err := json.Marshal(payload)
	if err != nil {
		slog.Error("marshal runtime snapshot", "error", err)
		http.Error(w, "internal server error", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusOK)
	if _, err := w.Write(data); err != nil {
		slog.Error("write runtime snapshot", "error", err)
	}
}

func runtimeSnapshotHandler(wsGateway *gateway.Gateway) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		writeJSONSnapshot(w, collectRuntimeSnapshot(wsGateway))
	}
}

// forceGCHandler 仅用于压测排空后的零泄漏验收（I5），强制两次 GC 后返回运行时快照。
func forceGCHandler(wsGateway *gateway.Gateway) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		runtime.GC()
		runtime.GC()
		writeJSONSnapshot(w, collectRuntimeSnapshot(wsGateway))
	}
}

type pprofServer struct {
	Addr   string
	server *http.Server
	done   chan struct{}
}

func (s *pprofServer) Close() error {
	if s == nil || s.server == nil {
		return nil
	}
	err := s.server.Close()
	<-s.done
	return err
}

// startPprofServer 在独立地址暴露标准 net/http/pprof 接口，不影响主业务路由。
func startPprofServer(addr string) (*pprofServer, error) {
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/debug/pprof/", pprof.Index)
	mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
	mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
	mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
	srv := &http.Server{
		Addr:              listener.Addr().String(),
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		if err := srv.Serve(listener); err != nil && err != http.ErrServerClosed {
			slog.Error("serve pprof", "error", err)
		}
	}()
	return &pprofServer{Addr: srv.Addr, server: srv, done: done}, nil
}
