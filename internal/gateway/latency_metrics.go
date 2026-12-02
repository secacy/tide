package gateway

import (
	"math"
	"sync/atomic"
	"time"
)

// internalLatencyBoundsUs 定义 Gateway 内部附加延迟直方图桶上界（50µs 到 5s）。
var internalLatencyBoundsUs = [...]uint64{
	50, 100, 200, 300, 500, 750,
	1000, 1500, 2000, 3000, 5000, 7500,
	10000, 15000, 20000, 25000, 35000, 50000,
	75000, 100000, 150000, 250000, 500000,
	1000000, 2000000, 5000000,
}

// atomicLatencyHist 使用原子数组统计微秒级耗时，热路径零锁、零分配。
type atomicLatencyHist struct {
	buckets [len(internalLatencyBoundsUs) + 1]atomic.Uint64
	count   atomic.Uint64
	sumUs   atomic.Uint64
	maxUs   atomic.Uint64
}

func (h *atomicLatencyHist) observe(d time.Duration) {
	if d < 0 {
		d = 0
	}
	us := uint64(d.Microseconds())
	idx := len(internalLatencyBoundsUs)
	for i, bound := range internalLatencyBoundsUs {
		if us <= bound {
			idx = i
			break
		}
	}
	h.buckets[idx].Add(1)
	h.count.Add(1)
	h.sumUs.Add(us)
	for {
		cur := h.maxUs.Load()
		if us <= cur || h.maxUs.CompareAndSwap(cur, us) {
			break
		}
	}
}

// LatencyHistSnapshot 描述单个内部延迟阶段的累计桶计数与分位数。
type LatencyHistSnapshot struct {
	BoundsUs []uint64 `json:"bounds_us"`
	Buckets  []uint64 `json:"buckets"`
	Count    uint64   `json:"count"`
	SumUs    uint64   `json:"sum_us"`
	MaxUs    uint64   `json:"max_us"`
	P50Ms    float64  `json:"p50_ms"`
	P95Ms    float64  `json:"p95_ms"`
	P99Ms    float64  `json:"p99_ms"`
	P999Ms   float64  `json:"p999_ms"`
	MaxMs    float64  `json:"max_ms"`
}

func (h *atomicLatencyHist) snapshot() LatencyHistSnapshot {
	bounds := make([]uint64, len(internalLatencyBoundsUs))
	copy(bounds, internalLatencyBoundsUs[:])
	buckets := make([]uint64, len(h.buckets))
	var total uint64
	for i := range h.buckets {
		c := h.buckets[i].Load()
		buckets[i] = c
		total += c
	}
	maxUs := h.maxUs.Load()
	quantile := func(q float64) float64 {
		if total == 0 {
			return 0
		}
		target := uint64(math.Ceil(q * float64(total)))
		if target == 0 {
			target = 1
		}
		var acc uint64
		for i, bound := range bounds {
			acc += buckets[i]
			if acc >= target {
				return float64(bound) / 1000.0
			}
		}
		return float64(maxUs) / 1000.0
	}
	return LatencyHistSnapshot{
		BoundsUs: bounds,
		Buckets:  buckets,
		Count:    total,
		SumUs:    h.sumUs.Load(),
		MaxUs:    maxUs,
		P50Ms:    quantile(0.50),
		P95Ms:    quantile(0.95),
		P99Ms:    quantile(0.99),
		P999Ms:   quantile(0.999),
		MaxMs:    float64(maxUs) / 1000.0,
	}
}

// InternalLatencySnapshot 汇总 Gateway 上行与下行内部附加延迟（不含 Mock/Worker 推理时间）。
type InternalLatencySnapshot struct {
	IngressToGRPCSend LatencyHistSnapshot `json:"ingress_to_grpc_send"`
	GRPCRecvToWSWrite LatencyHistSnapshot `json:"grpc_recv_to_ws_write"`
}

// internalLatencyTracker 持有 Gateway 实例级上下行内部延迟直方图。
type internalLatencyTracker struct {
	metrics       *Metrics
	ingressToSend atomicLatencyHist
	recvToWSWrite atomicLatencyHist
}

func (t *internalLatencyTracker) observeIngressToSend(d time.Duration) {
	if t == nil {
		return
	}
	t.ingressToSend.observe(d)
	if t.metrics != nil && t.metrics.ingressToSendSeconds != nil {
		t.metrics.ingressToSendSeconds.Observe(d.Seconds())
	}
}

func (t *internalLatencyTracker) observeRecvToWSWrite(d time.Duration) {
	if t == nil {
		return
	}
	t.recvToWSWrite.observe(d)
	if t.metrics != nil && t.metrics.recvToWSWriteSeconds != nil {
		t.metrics.recvToWSWriteSeconds.Observe(d.Seconds())
	}
}

// InternalLatencySnapshot 返回当前 Gateway 上下行内部附加延迟直方图快照，供稳态窗口差分计算。
func (g *Gateway) InternalLatencySnapshot() InternalLatencySnapshot {
	if g == nil || g.latency == nil {
		return InternalLatencySnapshot{}
	}
	return InternalLatencySnapshot{
		IngressToGRPCSend: g.latency.ingressToSend.snapshot(),
		GRPCRecvToWSWrite: g.latency.recvToWSWrite.snapshot(),
	}
}
