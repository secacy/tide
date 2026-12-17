# 运行命令与接口参考

测试与回归入口见 [testing.md](testing.md)，仓库根目录可运行 `make help` 查看常用命令；架构总览见 [ARCHITECTURE.md](ARCHITECTURE.md)。

---

## 1. Mock ASR Worker（`cmd/asr-worker`）

启动默认 Mock Worker（监听 `:50051`）：

```sh
go run ./cmd/asr-worker
go run ./cmd/asr-worker -h
```

### 常用启动参数

| 参数 | 默认值 | 含义 |
| --- | --- | --- |
| `-listen` | `:50051` | gRPC TCP 监听地址 |
| `-debug-listen` | 空 | 可选 HTTP 状态查询监听地址（提供 `GET /debug/worker` 与 `GET /debug/mock`）；空值关闭 |
| `-metrics-listen` | 空 | 可选 Prometheus `/metrics` 监听地址 |
| `-processing-concurrency` | `0` | 同一 Worker 共享处理名额；`0` 关闭限制 |
| `-processing-delay` | `0s` | 每个有效音频块的模拟处理耗时 |
| `-response-delay` | `50ms` | 每条 partial/final 响应的额外等待 |
| `-partial-every` | `500ms` | 生成 partial 响应的音频时长间隔 |
| `-result-input-anchors` | `false` | 非 Replay 模式下在结果中输出 `InputAnchor` |
| `-enable-replay` | `false` | 启用分段 Replay 压测模式（`ReplayStart`/`Ready`/`Fence`/`WorkerTiming`） |
| `-replay-profile` | 空 | Replay 模式下的 profile 标识 |
| `-segment-audio-bytes` | `0` | Replay 模式分段字节数（`0` 使用默认 `640000`） |
| `-max-audio-bytes` | `0` | Replay 模式单会话音频上限（`0` 使用默认 `19200000`） |
| `-grpc-max-concurrent-streams` | `0` | gRPC 单连接最大并发流上限（`0` 用默认） |
| `-grpc-initial-window-size` | `0` | gRPC 单流初始流控窗口（字节） |
| `-grpc-initial-conn-window-size` | `0` | gRPC 单连接初始流控窗口（字节） |

开启调试端点示例：

```sh
go run ./cmd/asr-worker \
  -listen=127.0.0.1:50051 \
  -debug-listen=127.0.0.1:50081 \
  -processing-concurrency=2 \
  -processing-delay=10ms \
  -response-delay=0s

curl -s http://127.0.0.1:50081/debug/worker
curl -s http://127.0.0.1:50081/debug/mock
```

---

## 2. 真实 Sherpa ASR Worker（`workers/sherpa`）

真实模型 Worker 位于独立 Go module `workers/sherpa`（macOS/cgo/CPU），完整模型准备与参数见 [workers/sherpa/README.md](../workers/sherpa/README.md)。

推荐的共享模型分段 Replay 启动方式：

```sh
go -C workers/sherpa run ./cmd/asr-worker \
  -model-dir=/path/to/pinned/model \
  -model-lifecycle=shared \
  -max-sessions=2 \
  -threads=2 \
  -max-audio-bytes=19200000 \
  -segment-audio-bytes=640000 \
  -enable-replay \
  -result-input-anchors \
  -listen=127.0.0.1:50051 \
  -metrics-listen=127.0.0.1:9101
```

可选 `-slow-inject-listen=127.0.0.1:9201` 仅在 `shared` 模式下暴露运行时降速控制端点 `GET/POST /debug/slow`。

---

## 3. Gateway（`cmd/gateway`）

启动默认 Gateway（监听 `:8080`，默认启用 `/v2/asr`，后端 `localhost:50051`）：

```sh
go run ./cmd/gateway
go run ./cmd/gateway -h
```

### 基础、传输与观测参数

| 参数 | 默认值 | 含义 |
| --- | --- | --- |
| `-listen` | 空（使用 `:8080`） | HTTP / WebSocket 监听地址 |
| `-enable-v2` | `true` | 启用 `/v2/asr` 入口；显式传 `-enable-v2=false` 时返回 404 |
| `-workers` | `localhost:50051` | 逗号分隔的有序 Worker gRPC 地址列表 |
| `-worker-strategy` | `round_robin` | 选路策略：非 failover 支持 `round_robin`/`weighted_round_robin`；failover 支持 `round_robin`（映射 `healthy_max_free`）/`swrr`/`p2c_ewma`/`fullscan_ewma` |
| `-worker-weights` | 空 | 逗号分隔正整数权重（`weighted_round_robin` 必填，`swrr` 可选） |
| `-max-sessions` | `0`（默认 64） | 逻辑会话并发上限（含断线保留期与清理期） |
| `-v2-max-handshakes` | `0`（默认 64） | v2 并发握手上限 |
| `-max-pending-audio-bytes` | `0` | 非 failover 模式的未确认处理音频字节预算（failover 模式须保持 `0`） |
| `-grpc-conns-per-worker` | `0`（单连接） | 每个 Worker 独立 gRPC 连接数（>1 时自动原子轮转分派） |
| `-grpc-initial-window-size` / `-grpc-initial-conn-window-size` | `0` | gRPC 单流 / 单连接初始流控窗口（字节） |
| `-metrics-listen` | 空 | Prometheus `/metrics` 独立监听地址 |
| `-pprof-listen` | 空 | 标准 `net/http/pprof` 独立监听地址 |
| `-mutex-profile-fraction` / `-block-profile-rate` | `0` | Go mutex / block profiling 采样参数 |
| `-enable-debug-gc` | `false` | 显式启用 `POST /debug/gc`（仅用于压测零泄漏验收，默认返回 404） |

### Failover、自适应调度与慢节点迁移参数

| 参数 | 默认值 | 含义 |
| --- | --- | --- |
| `-enable-worker-failover` | `false` | 启用分段 Worker 故障转移（要求 v2 启用且 `-max-pending-audio-bytes=0`） |
| `-worker-capacity` | `2` | failover 模式下每个 Worker 的本地名额上限 |
| `-replay-profile` | 空 | 与各 Worker 启动日志一致的 64 位十六进制 SHA-256 `replay_profile` |
| `-replay-segment-bytes` / `-replay-max-audio-bytes` | `0` | 与 Worker 一致的固定分段字节数与单会话音频上限（正偶数） |
| `-replay-max-bytes` / `-replay-global-bytes` | `0`（2MiB / 64MiB） | 单会话 / 全局重放 PCM 缓存上限 |
| `-replay-fence-interval` | `0`（默认） | 有序执行确认 `ReplayFence` 周期 |
| `-adaptive-seed` | `0` | `p2c_ewma` 随机种子 |
| `-slow-abs-threshold-ms` / `-slow-relative-ratio` / `-slow-sustained-window` | `0` | 判定 `SlowDegraded` 的绝对 EWMA 阈值、相对健康中位数倍率与持续窗口 |
| `-slow-cooldown` / `-slow-probe-window` / `-slow-probe-min-samples` | `0` | `SlowDegraded → HalfOpen → Healthy` 冷却、探测窗口与最小真实 Decode 样本数 |
| `-enable-slow-migration` | `false` | 启用两级主动慢节点迁移（`slow_drain` + `slow_prefuse`） |
| `-slow-backlog-soft-bytes` / `-slow-backlog-hard-bytes` | `0` | 软积压预警迁移水位与 `FenceAck` 硬熔断水位 |
| `-slow-drain-debounce` / `-slow-max-concurrent` / `-slow-session-cooldown` / `-slow-max-attempts` / `-slow-min-gain-ratio` | `0` | 主动慢迁移去抖、并发数、单会话冷却、上限次数与最小收益比 |

### 生产推荐多 Worker Failover + P2C+EWMA 示例

```sh
go run ./cmd/gateway \
  -listen=127.0.0.1:8080 \
  -enable-worker-failover \
  -worker-strategy=p2c_ewma \
  -enable-slow-migration \
  -workers=127.0.0.1:50051,127.0.0.1:50052,127.0.0.1:50053,127.0.0.1:50054,127.0.0.1:50055,127.0.0.1:50056 \
  -worker-capacity=2 \
  -max-sessions=10 \
  -replay-profile=REPLACE_WITH_MATCHING_WORKER_SHA256 \
  -replay-segment-bytes=640000 \
  -replay-max-audio-bytes=19200000 \
  -metrics-listen=127.0.0.1:9091
```

### Gateway HTTP 端点

| 端点 | 说明 |
| --- | --- |
| `GET /v2/asr` | WebSocket v2 升级入口（支持 `start` / `resume` / `cancel`） |
| `GET /healthz` | 进程存活检查（返回 `200 ok`） |
| `GET /debug/gateway` | 逻辑会话计数快照（`active_sessions` / `max_sessions` / `stopping`） |
| `GET /debug/workers` | 各 Worker EWMA、健康状态、名额与追赶计数快照（仅 failover 模式返回详情） |
| `GET /debug/runtime` | Go 运行时内存/goroutine/GC 与 Gateway 内部附加延迟快照 |
| `POST /debug/gc` | 强制两次 GC 并返回运行时快照（须显式传 `-enable-debug-gc`，默认 404） |

---

## 4. v2 压测工具（`cmd/v2-loadgen`）

支持**批次模式**（`-sessions` + `-interval`）与**滚动稳态并发模式**（`-steady-concurrency > 0`），并自动暴露 Prometheus `/metrics`：

```sh
# 批次模式（无须 PCM 文件，默认生成静音）
go run ./cmd/v2-loadgen \
  -url=ws://127.0.0.1:8080/v2/asr \
  -sessions=4 \
  -interval=100ms \
  -audio-seconds=6 \
  -resume \
  -start-delay=0s \
  -scrape-linger=0s

# 滚动稳态并发模式（含 5% 中途 cancel 注入与摘要导出）
go run ./cmd/v2-loadgen \
  -url=ws://127.0.0.1:8080/v2/asr \
  -steady-concurrency=50 \
  -ramp-duration=10s \
  -steady-duration=60s \
  -audio-seconds=10 \
  -cancel-rate=0.05 \
  -metrics-listen=127.0.0.1:9092 \
  -summary-out=/tmp/v2-steady-summary.json \
  -quiet
```

常用参数还包括 `-pcm`（16kHz mono S16LE 原始 PCM 文件）、`-result-latencies`（按 `InputAnchor` 统计端到端响应延迟）、`-record-transcripts`（记录每场有序文本更新供 I1 核对）。

---

## 5. 工具命令（PCM 转换与 Protobuf 生成）

### WAV 转 16kHz 单声道 S16LE PCM

```sh
ffmpeg \
  -i "data/wav/sample-3s.wav" \
  -ar 16000 \
  -ac 1 \
  -acodec pcm_s16le \
  -f s16le \
  "data/pcm/test3s.pcm"
```

### 重新生成 gRPC / Protobuf 代码

生成的 Go 代码已提交在 `proto/tide/asr/v1/`；仅在修改 `asr.proto` 后执行：

```sh
protoc \
  --go_out=. --go_opt=paths=source_relative \
  --go-grpc_out=. --go-grpc_opt=paths=source_relative \
  proto/tide/asr/v1/asr.proto
```
