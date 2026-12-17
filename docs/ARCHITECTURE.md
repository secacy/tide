# Tide 当前架构说明（Architecture）

> 本文档描述**当前代码库的真实架构与运行契约**（截至 2026-12-17），作为阅读代码与后续演进的单一真相源。逐日工程记录与历史实验过程保留在 `docs/worklog/` 与 `docs/experiments/`，不再作为当前状态依据。

---

## 1. 系统拓扑与模块边界

Tide 是面向长时临床对话的实时流式 ASR 后端，采用 **WebSocket v2（客户端 ↔ Gateway）+ gRPC 双向流（Gateway ↔ ASR Worker）** 两段式流控架构。

```mermaid
flowchart LR
    C["客户端 / cmd/v2-loadgen (internal/wsclient)"] <-->|"WS /v2/asr (internal/wsprotocol)"| GW["Gateway (cmd/gateway + internal/gateway)"]
    GW -->|"Lease / EWMA / 健康 FSM"| POOL["调度池 (internal/workerpool)"]
    GW <-->|"gRPC StreamingRecognize (proto/tide/asr/v1)"| RW["真实 ASR Worker (workers/sherpa + internal/realasr)"]
    GW <-->|"gRPC StreamingRecognize"| MW["可控 Mock Worker (cmd/asr-worker + internal/mockasr)"]
    GW -->|"GET /metrics"| OBS["Prometheus / Grafana (internal/telemetry + observability)"]
    RW -->|"GET /metrics"| OBS
    GW -->|"GET /debug/gateway, /workers, /runtime"| DBG["轻量诊断快照"]
```

### 顶层目录职责

| 路径 | 职责与定位 |
| --- | --- |
| `cmd/gateway/` | Gateway 进程装配：38+ 启动参数、多连接 gRPC 客户端、`/v2/asr` 与 `/debug/*`、Prometheus `/metrics`、pprof 与优雅停服 |
| `cmd/asr-worker/` | 可控 Mock ASR Worker（支持常规流式与 Replay/Fence/Timing 压测模式） |
| `cmd/v2-loadgen/` | v2 WebSocket 压测轻量 CLI（底层引擎位于 `internal/loadgen/`） |
| `workers/sherpa/` | **独立 Go module**，隔离 macOS/cgo `sherpa-onnx-go-macos` 原生绑定，实现共享模型多流真实 ASR Worker |
| `internal/gateway/` | 核心引擎：逻辑会话注册表、v2 握手与恢复、有界音频/结果缓冲、连接代次切换、分段 Worker Failover 与两级慢节点迁移 |
| `internal/workerpool/` | 统一调度池（`FailoverPool`/`AdaptivePool`：支持 `p2c_ewma`/`fullscan_ewma`/`swrr`/`healthy_max_free`、Peak-EWMA、3 态健康 FSM、隔离与租约管理）及多连接 gRPC 封装 |
| `internal/realasr/` | 真实 ASR 服务层：单写者串行多流 `Executor`（有界 float32 命令载荷预算）、固定分段切换、快照替换映射、`Replay`/`Fence`/`WorkerTiming` 与运行时 `SlowInjector` |
| `internal/mockasr/` | 可控延迟、共享处理名额与高并发 Replay 模拟后端 |
| `internal/loadgen/` | 可复用 v2 压测引擎（staggered batch / rolling steady 并发、cancel 注入、分位数统计与 Prometheus 观测） |
| `internal/wsprotocol/` | WebSocket v2 协议帧与双端严格编解码（`start`/`resume`/`ready`/`audio_ack`/`result`/`result_ack`/`end`/`completed`/`completed_ack`/`cancel`/`cancelled`/`failed`） |
| `internal/wsclient/` | v2 客户端引擎：音频重放缓冲、有限重连退避/滑动窗口预算、显式取消、按次回调选项与延迟观测 |
| `internal/audio/`、`telemetry/`、`streamtrace/` | 16kHz mono S16LE PCM 格式与节拍器、可确定性关闭的 Prometheus HTTP 封装、诊断事件追踪 |
| `proto/tide/asr/v1/` | gRPC `ASRService.StreamingRecognize` 接口定义与生成代码 |

### Gateway HTTP / Debug 端点

| 端点 | 说明 |
| --- | --- |
| `GET /v2/asr` | WebSocket v2 升级入口（支持 `start` / `resume` / `cancel`） |
| `GET /healthz` | 进程存活检查（返回 `200 ok`） |
| `GET /debug/gateway` | 逻辑会话计数快照（`active_sessions` / `max_sessions` / `stopping`） |
| `GET /debug/workers` | 各 Worker EWMA、健康态、租约与追赶计数快照（failover 模式返回详情） |
| `GET /debug/runtime` | Go 运行时内存/goroutine/GC 与 Gateway 内部转发延迟快照 |
| `POST /debug/gc` | 强制两次 GC 并返回运行时快照（须显式传 `-enable-debug-gc`，默认 404） |

> 各二进制完整启动参数以 `-h` 输出为准（如 `go run ./cmd/gateway -h`）；Mock Worker 开启 `-debug-listen` 时另暴露 `/debug/worker` 与 `/debug/mock`，Sherpa Worker 开启 `-slow-inject-listen` 时另暴露 `/debug/slow`。

---

## 2. 核心主链路（v2 + Failover + Adaptive + RealASR）

### 2.1 客户端 ↔ Gateway（WebSocket v2 可恢复逻辑会话）

1. **入口与握手（`entryGate` + `sessionRegistry`）**：
   - 握手阶段受独立 `v2-max-handshakes` 预算保护；`start` 在提交时获取逻辑会话名额与 Worker Lease，登记到 `sessionRegistry` 并返回 `ready(sessionId, generation=1)`。
   - 客户端短暂断线后，逻辑会话在 `ResumeWindow` 内保活；新连接发送 `resume(sessionId, lastResultSeq)` 触发连接代次递增（`generation++`），老连接被抢占关闭，Gateway 返回已连续接纳的音频偏移并重发未确认结果。
2. **双向有界流控**：
   - 上行二进制帧携带 8 字节大端 `offset` + PCM 载荷；Gateway 校验连续性、通过 `audioInputBuffer` 与 `replayHistory` 记账，并回报 `audio_ack`。
   - 下行结果赋予单调 `seq`，写入 `resultBuffer` 后经唯一 `resultWriter` 发送，收到 `result_ack` 后裁剪缓冲。
3. **显式终止语义**：
   - 正常结束：`end(finalOffset)` → Worker 排空尾部 → `completed(finalOffset, lastSeq)` → 客户端回复 `completed_ack` → 释放名额。
   - 主动放弃：`cancel` → 不可恢复终止并尽量在有界时间内写回 `cancelled(generation)`，同时异步取消下游 RPC 并等待本地清理完成。
   - 运行期失败：通过唯一 `resultWriter` 发送 `failed(code, message)` 后终止，避免静默断连。

### 2.2 Gateway ↔ Worker（分段故障转移与慢节点迁移）

开启 `-enable-worker-failover` 后，单个逻辑会话解耦为多个物理 gRPC `attempt` 流（默认每个分段 20 秒 = 640,000B PCM）：

1. **建流契约校验**：新 `attempt` 发送 `ReplayStart(profile, baseOffset, segmentBytes, maxAudioBytes)`，Worker 校验 `replay_profile`（模型/SDK/适配摘要 SHA-256）匹配后返回 `ReplayReady`。
2. **有序执行确认（Fence）**：Gateway 周期性发送 `ReplayFence(id, endOffset)`，Worker 经过单写者 `Executor` 排空队列后回复 `FenceAck`，并附带 `WorkerTiming`（`decode_*` 与 `fence_queue_wait_us`）。
3. **非确定性重放去重（Watermark + Segment Final Idempotency）**：
   - `replayHistory` 不再要求不同 Worker 推理结果逐字哈希完全一致，而是通过 `(committedFinalSeg, deliveredEnd, replayWatermark)` 保证：已提交定稿段幂等跳过、故障切换后未越过原交付水位的旧 partial 静默抑制，确保增量更新与定稿不重不漏。
4. **故障迁移与两级慢节点迁移**：
   - **被动故障迁移**：物理流断连或 `FenceTimeout` 触发后，隔离故障 Worker（Quarantine），从已提交分段边界 `baseOffset` 在新目标 Worker 重放未定稿音频追赶。
   - **自适应选路与 3 态健康 FSM（`internal/workerpool`）**：基于 `WorkerTiming` 计算非对称 Peak-EWMA，结合绝对/相对阈值与持续时间窗口驱动 `Healthy → SlowDegraded → HalfOpen（单流探测）→ Healthy` 闭环，支持 `p2c_ewma`、`fullscan_ewma`、`swrr`、`healthy_max_free`。
   - **主动慢节点迁移（`slowMigrationController`）**：`slow_drain`（后台定时将 `SlowDegraded` 节点上积压最高的符合条件流迁往明显更快的健康节点）+ `slow_prefuse`（软积压水位预警迁移）；硬积压熔断（`BacklogHardBytes`）仅在收到新鲜 `FenceAck` 时触发，防止 `SIGSTOP` 假死场景被误熔断而失去故障迁移机会。

### 2.3 RealASR 单写者多流执行器（`internal/realasr` + `workers/sherpa`）

- 一个进程加载一份共享原生模型（`SharedModel`），由唯一 owner goroutine 串行调度所有 CGO 原生调用（`Open`/`Accept`/`Ready`/`Decode`/`Result`/`Finish`/`ReleaseSegment`/`StartSegment`/`Fence`/`Close`），避免原生指针跨线程竞争。
- 每场会话只允许 1 个在途普通命令，全部流共享有界 float32 命令载荷预算（`MaxRetainedSampleBytes`）。
- 音频按固定段长（如 20s）切分，换段时释放旧 `OnlineStream` 并重建新流、复用同一 `OnlineRecognizer`，控制长时对话内存与延迟漂移。

---

## 3. 并发与所有权模型

| 层级 | 核心 Goroutine | 所有权与同步机制 |
| --- | --- | --- |
| **Gateway 会话控制** | `runCoordinator`（每会话 1 个） | 单写者 actor 循环（`commands` channel + 复用 `wakeTimer`），无锁持有会话状态机、音频/结果缓冲与 5 类截止时间 |
| **Gateway 客户端 I/O** | `connectionAttachment` → `connectionReader` + `resultWriter`（每次附着 3 个） | 按连接代次创建与回收；读缓冲按连接复用，切片不可变共享避免重复拷贝 |
| **Gateway Worker 流** | `workerUploader` + `workerReceiver`；Failover 模式下增加 `failoverStream.run` + 每 `attempt` 3 协程 | `failoverStream.run` 单写者管理 `replayHistory`、attempt 生命周期与 fence；退出时释放所有物理 Lease 并关闭 `done` |
| **Gateway 共享控制面** | `slowMigrationController.startDrainLoop`（全局 0~1 个） | `entryGate.mu → tracker.mu` 固定加锁顺序；`sessionRegistry.mu`、`replayBudget.mu`、`slowMigrationController.mu` 独立保护各自状态 |
| **RealASR Worker** | `Executor` owner（每进程 1 个）+ 每 RPC 1 个流处理协程 | 所有 CGO 调用严格收敛到唯一 owner goroutine，退出时先取消网络 I/O 再等原生流归还完毕 |

---

## 4. 必须守住的核心不变量

任何重构或演进都不得破坏以下契约：

- **I1（语义完整与单调性）**：单会话结果 `seq` 严格递增；故障/慢迁移后不丢已提交定稿、不向客户端回退已交付水位。
- **I2（连接与代次隔离）**：旧连接代次的消息与错误不得污染新附着连接；显式 `cancel` 后会话不可恢复。
- **I3（有界内存与背压）**：单会话与全局音频重放缓存、结果缓存、RealASR float32 载荷均受显式字节预算约束。
- **I4（确定性清理与零泄漏）**：会话结束、失败、取消或停服时，所有物理 Worker Lease、gRPC 流、本地缓冲与 goroutine 必须在 `Gateway.Wait()` 返回前归零。
- **I5（SIGSTOP 与熔断隔离）**：硬积压熔断仅在新 `FenceAck` 到达时判定，不得抢占 `FenceTimeout` 驱动的进程挂起故障迁移。
- **I6（健康流保护与慢节点闭环）**：单节点降速或故障通过 `SlowDegraded` / `Quarantine` 隔离，并发慢迁移与 `HalfOpen` 探测受名额限制，防止雪崩或抖动震荡。

---

## 5. 相关文档索引

- 快速开始与项目概览：[README.md](../README.md)
- 架构决策记录（ADR）：[adr/README.md](adr/README.md)
- 阶段里程碑总览：[MILESTONES.md](MILESTONES.md)
- 真实 Sherpa Worker 构建与运行：[workers/sherpa/README.md](../workers/sherpa/README.md)
- Prometheus / Grafana 观测配置：[observability/README.md](../observability/README.md)
