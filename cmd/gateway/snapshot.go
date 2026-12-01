package main

import (
	"encoding/json"
	"log/slog"
	"net/http"

	"github.com/secacy/tide-artisan/internal/gateway"
)

// gatewaySnapshotJSON 是 Gateway 状态查询接口的 v1 响应。
// 与内部快照分开定义，避免 HTTP 格式影响会话管理。
type gatewaySnapshotJSON struct {
	SchemaVersion  int  `json:"schema_version"`  // 本接口格式版本，固定为 1。
	ActiveSessions int  `json:"active_sessions"` // 已接纳、尚未完成清理的会话数。
	MaxSessions    int  `json:"max_sessions"`    // 实际采用的会话接纳上限。
	Stopping       bool `json:"stopping"`        // 是否已永久停止接纳新会话。
}

// gatewaySnapshotHandler 创建只读的状态查询处理函数。
// g 必须由 gateway.New 成功创建。
// 每个请求读取一次快照，查询本身不占用会话名额。
func gatewaySnapshotHandler(g *gateway.Gateway) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		snapshot := g.Snapshot()

		response := gatewaySnapshotJSON{
			SchemaVersion:  1,
			ActiveSessions: snapshot.ActiveSessions,
			MaxSessions:    snapshot.MaxSessions,
			Stopping:       snapshot.Stopping,
		}

		data, err := json.Marshal(response)
		if err != nil {
			slog.Error("marshal gateway snapshot", "error", err)
			http.Error(w, "internal server error", http.StatusInternalServerError)
			return
		}

		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "no-store")
		w.WriteHeader(http.StatusOK)

		if _, err := w.Write(data); err != nil {
			slog.Error("write gateway snapshot response", "error", err)
		}
	}
}

type workerSnapshotJSON struct {
	WorkerID      string  `json:"worker_id"`
	Health        string  `json:"health"`
	EWMAMs        float64 `json:"ewma_ms"`
	DecodeSamples uint64  `json:"decode_samples"`
	Admissions    uint64  `json:"admissions"`
	ActiveLeases  int     `json:"active_leases"`
	Limit         int     `json:"limit"`
	CatchingUp    int     `json:"catching_up"`
}

type healthTransitionJSON struct {
	At       string  `json:"at"`
	WorkerID string  `json:"worker_id"`
	From     string  `json:"from"`
	To       string  `json:"to"`
	Reason   string  `json:"reason"`
	EWMAMs   float64 `json:"ewma_ms"`
	MedianMs float64 `json:"median_ms"`
}

type slowMigrationEventJSON struct {
	At         string `json:"at"`
	Kind       string `json:"kind"`
	SessionID  uint64 `json:"session_id"`
	Reason     string `json:"reason"`
	FromWorker string `json:"from_worker"`
	ToWorker   string `json:"to_worker"`
}

type failoverSnapshotJSON struct {
	Started              uint64 `json:"started"`
	Attempts             uint64 `json:"attempts"`
	CaughtUp             uint64 `json:"caught_up"`
	StaleEvents          uint64 `json:"stale_events"`
	ReplayBytes          uint64 `json:"replay_bytes"`
	ActiveMigrations     int    `json:"active_migrations"`
	SlowMigrationsActive int    `json:"slow_migrations_active"`
}

type workerSnapshotsResponseJSON struct {
	Strategy            string                   `json:"strategy"`
	Workers             []workerSnapshotJSON     `json:"workers"`
	HealthEvents        []healthTransitionJSON   `json:"health_events"`
	SlowMigrationEvents []slowMigrationEventJSON `json:"slow_migration_events"`
	Failover            failoverSnapshotJSON     `json:"failover"`
}

// workerSnapshotsHandler 返回当前各 Worker 的延迟、名额、健康态、状态迁移与慢迁移事件。
func workerSnapshotsHandler(g *gateway.Gateway) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		snaps := g.WorkerSnapshots()
		items := make([]workerSnapshotJSON, len(snaps))
		for i, s := range snaps {
			items[i] = workerSnapshotJSON{
				WorkerID:      s.WorkerID,
				Health:        s.Health.String(),
				EWMAMs:        s.EWMAMs,
				DecodeSamples: s.DecodeSamples,
				Admissions:    s.Admissions,
				ActiveLeases:  s.ActiveLeases,
				Limit:         s.Limit,
				CatchingUp:    s.CatchingUp,
			}
		}
		history := g.WorkerHealthHistory()
		events := make([]healthTransitionJSON, len(history))
		for i, tr := range history {
			events[i] = healthTransitionJSON{
				At:       tr.At.UTC().Format("2006-01-02T15:04:05.000000000Z"),
				WorkerID: tr.WorkerID,
				From:     tr.From.String(),
				To:       tr.To.String(),
				Reason:   tr.Reason,
				EWMAMs:   tr.EWMAMs,
				MedianMs: tr.MedianMs,
			}
		}
		slowHistory := g.SlowMigrationEvents()
		slowEvents := make([]slowMigrationEventJSON, len(slowHistory))
		for i, ev := range slowHistory {
			slowEvents[i] = slowMigrationEventJSON{
				At:         ev.At.UTC().Format("2006-01-02T15:04:05.000000000Z"),
				Kind:       ev.Kind,
				SessionID:  ev.SessionID,
				Reason:     ev.Reason,
				FromWorker: ev.FromWorker,
				ToWorker:   ev.ToWorker,
			}
		}
		fs := g.FailoverSnapshot()
		resp := workerSnapshotsResponseJSON{
			Strategy:            string(g.WorkerStrategy()),
			Workers:             items,
			HealthEvents:        events,
			SlowMigrationEvents: slowEvents,
			Failover: failoverSnapshotJSON{
				Started:              fs.Started,
				Attempts:             fs.Attempts,
				CaughtUp:             fs.CaughtUp,
				StaleEvents:          fs.StaleEvents,
				ReplayBytes:          fs.ReplayBytes,
				ActiveMigrations:     fs.ActiveMigrations,
				SlowMigrationsActive: fs.SlowMigrationsActive,
			},
		}
		data, err := json.Marshal(resp)
		if err != nil {
			slog.Error("marshal worker snapshots", "error", err)
			http.Error(w, "internal server error", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "no-store")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(data)
	}
}
