# 工程日志：P2C + EWMA 自适应调度与慢节点迁移

关联 SPEC：[2026-12-01-p2c-ewma-slow-migration-spec.md](2026-12-01-p2c-ewma-slow-migration-spec.md)

> 记录原则：不记流水账，仅记录 **意外**、**决策变化**、**出错的地方** 与 **带条件的实验数据**。

---

## 阶段前设计复核（2026-12-01）

### 决策变化 / 方案修订（M0 前代码核查与评审）

1. **观测信号传输与防静音洗白（修订 D1 / §6.1）**
   - **发现的问题**：SPEC 原假设 Worker 每次 `Decode` 响应已携带 `queue_wait + exec`，但核查代码发现 `ExecutorObservation` 仅在 Worker 进程内采集，`asr.proto` 无耗时字段；且 `snapshotMapper` 会抑制无变化 partial，同时静音空窗期间若把 `~0.5ms` 的 `Fence.queue_wait` 直接喂入主 EWMA 会把高 EWMA 洗白。
   - **代码验证**：`internal/realasr/worker.go` 与 Sherpa 实际流程在静音段仍会执行 `Accept` + `Decode`（只是文本无变化时不发响应）。
   - **已定方案**：
     - 在 `asr.proto` 新增可选纯观测字段 `WorkerTiming { decode_count, decode_sum_total_us, decode_max_total_us, fence_queue_wait_us }`，由文本响应和 `FenceAck` 顺带上报并重置流内累加器（零额外 RTT、不重复计数、不进 `replaySignature`）。
     - 主 EWMA 仅使用真实 `Decode (queue_wait + exec)` 样本更新；无 `Decode` 时的 `Fence.queue_wait` 采用 **Peak-Only**（仅 `> current_ewma` 时上推，绝不下拉）。
     - `CatchingUp` 重放期样本不喂入目标节点 EWMA（目标节点由健康流 `queue_wait` 与 `catching_up` 惩罚保护）。

2. **积压水位与方向 4 `SIGSTOP` 故障的互斥保护（修订 §6.4 / Q2）**
   - **发现的问题**：
     1. 现有 `MaxPendingAudioBytes` 仅在 Mock Worker（发 `AudioProgress`）生效，真实 Sherpa Worker 不发 `AudioProgress`，且 `NewWithFailover` 显式禁止开启 `MaxPendingAudioBytes`。
     2. 若在 failover 模式下直接用 `h.end - acked > 1.1s` 无条件硬熔断，当 2 路会话同节点遭遇 `kill -STOP` 时：会话 1 在 `0.75s` 占走唯一 `slowMigrationToken`，会话 2 被拒留在原节点，随后在 `1.1s` 会被硬熔断抢杀，活不到 `3.0s` `FenceTimeout` 让方向 4（并发 8）营救。
     3. 若简单用 `now - last_fence_ack <= 2 * FenceInterval (500ms)` 门控硬熔断，在重度降速（单步 300ms、单次 `Fence` RTT 0.8s–1.8s）下又会导致 E4-② 与 Baseline A/B 无法在 `1.1s` 触发 `audio_backlog_exceeded`，反而拖到 `3.0s` 被误 `Quarantine`。
   - **已定方案**：
     - Failover 模式下以有序执行确认差值 `unacked = h.end - acked` 作为统一积压度量；启用慢迁移/积压保护时 `FenceInterval` 收窄至 `250ms`（与 `FenceTimeout = 3.0s` 完全解耦），避免 `500ms` 周期下锯齿逼近 `0.75s` 软水位。
     - 硬熔断仅在**收到新的 `FenceAck`（明确证明 Worker 仍存活且执行链在推进）**的时刻检查 `h.end - acked > hardWatermark`；`SIGSTOP`/死锁无 `FenceAck`，绝不抢杀，稳妥交给方向 4 `FenceTimeout`。
     - `Migrating`/`CatchingUp` 期间屏蔽软/硬水位检查，回到 `Active` 并收到恢复后首个 `FenceAck` 再重新武装。
     - `wsprotocol.V2FailureCode` 新增 `audio_backlog_exceeded` 终态码；慢迁移本身对客户端保持完全透明（关闭 Q4）。

3. **`HalfOpen` 确定性探针与真实流量恢复门槛（修订 §6.2 / §6.3 / D7）**
   - **发现的问题**：(a) `executorFence` 不执行 `Decode`，排空至 0 流后空载 `Fence` 耗时 `<1ms`，100% 漏检 `Decode` 降速；(b) 若 `HalfOpen` 靠 P2C 抽样或仅在 `Healthy` 全满时入选，带着降级前高位旧 EWMA 的 `HalfOpen` 节点在 6×2 跑 10 路时永远分不到探针流而饿死。
   - **已定方案**：新会话准入入口优先检查是否存在 `HalfOpen && !probe_in_flight && inUse == 0` 的节点，有则确定性放行 1 路真实新会话（并发硬锁 1，慢迁移目标仍禁止选 `HalfOpen`）；晋升 `Healthy` 需同时满足 `probe_window >= 5s` 且 `decode_samples >= M`（初拟 10）未超标，期间超标立刻退回 `SlowDegraded` 并指数退避。

4. **慢迁移令牌释放时机与预占所有权移交（细化 §6.4）**
   - **已定方案**：`slowMigrationToken` 与目标 `catching_up` 计数绑定到 `CatchingUp → Active` 完成（收到 `caughtUp` `FenceAck`）或迁移失败/转硬故障/退出时释放；用带 `sync.Once` 幂等 `Release()` 的 `slowMigrationPermit` 托管预占资源，防止控制器投递与 `cancel`/硬故障竞态泄漏。

---

## M0：指标打通、时间衰减 EWMA、可控慢注入与离线检查器（2026-12-01）

### 踩坑与修错

1. **`WithCommandObserver` 覆盖风险（发现于接入 `replayTimingCollector` 前核查）**
   - **问题**：`recognizeReplay` 需通过 `WithCommandObserver` 收集本流 `decode_snapshot` / `execution_fence` 耗时，但全链路诊断测试（`loaded_command_test.go` / `command_chain_test.go`）在进入 `StreamingRecognize` 前已向 `stream.Context()` 注入观察器。若直接覆盖会静默丢失原有逐 RPC 诊断事件。
   - **改动**：在 `worker_replay.go` 中读取 `prev := commandObserver(ctx)` 并链式调用，单测 `TestReplayWorkerTimingTelemetryNoDoubleCountAndChainsObserver` 同时校验上游观察器计数与 `WorkerTiming` 总计数完全一致。

2. **旧 wire 兼容性测试显式白名单（发现于修改 `asr.proto` 前核查）**
   - **问题**：`proto/tide/asr/v1/replay_compat_test.go` 通过消息名白名单剥离新消息以测试老版本未知字段保留。新增 `WorkerTiming` 时必须同步纳入白名单并补带 `Timing` 的往返用例，否则兼容性测试会将新消息当成旧 schema 残留。

3. **单测暴露 `Finish()` 尾部 `Decode` 与 `snapshotMapper` 抑制边界**
   - **现象**：编写 `TestReplayWorkerTimingTelemetryNoDoubleCountAndChainsObserver` 时，发送 2 块音频 + 2 次 Fence 后预期 `upstreamDecodes=2`，实际 `upstreamDecodes=3, totalDecodeCount=3`，且 3 次 `Decode` 均随结果包发出而非经 `FenceAck`。
   - **验证与原因**：(a) `Finish()` 在 EOF 时会执行一次尾部 `drain → Decode` 随 `final` 发回；(b) `commandTestStream` 默认每次 `Decode` 都改写文本，未触发 `snapshotMapper` 抑制无变化 partial。
   - **改动**：固定 `onResult` 返回不变文本以真实复现静音/无新字场景，验证第 2 步被抑制的 `Decode`（20ms）由 `FenceAck 1` 完整冲刷、第 3 步随 `final` 发回、零重复计数。

### 关键实现决策（M0 已定）

- **`SlowInjector` 响应取消/退休**：在 `executorSlot` 增加由 `markRetiringLocked` 一次性关闭的 `retireCh`，`executorDecode` 内的可控 sleep 同时监听 `timer.C`、`s.retireCh` 与 `s.ctx.Done()`。既保证注入延迟完整计入 `exec_dur` 并在单 owner 执行器上产生真实 `queue_wait` 叠加，又保证 `cancel` / `Close` / `Abort` 不被 5s 注入阻塞。
- **Peak-EWMA 批量与静音规则**：`ObserveDecode` 上跳取 `maxTotalUs` + `RiseTau=2s`（防止一次 `FenceInterval` 内多步解码掩盖尖刺，同时单次 120ms 尖刺在 250ms 间隔下仅把 30ms 推至 <50ms 滤掉抖动）；下调取 `mean` + `DecayTau=5s`；`ObserveFencePeak` 严格 Peak-Only 且不计入 `DecodeSamples`；`failoverStream` 在 `migrating==true` 追赶期屏蔽 EWMA 上报。

### M0 可控验证数据（无真实模型推理，全部在 `-race` 下执行）

- **单 owner 慢注入叠加（`synctest`，2 并发流，`Decode=20ms`，配置 `multiplier=3.0, extra_delay_ms=50`）**：
  - 实测 `decode_snapshot` `exec_dur = 110ms`（精确等于 `20ms + 40ms + 50ms`），5ms 后并发进入的对端流 `Fence` `queue_wait = 105ms`；
  - `extra_delay_ms=5000` 注入期间 `cancel()` 立即唤醒退出（`<1s`）。
- **追赶期 EWMA 隔离与资源归零（`TestWorkerMetricsCollectorAndCatchUpIsolation`）**：
  - 故障迁移追赶期间目标节点 `catching_up=1` 且 `DecodeSamples=0`（追赶样本未污染 EWMA），Prometheus 导出全部 5 项 `tide_gateway_worker_*` 指标；
  - 流结束后 `active_leases=0`、`catching_up=0`，追赶后 `Active` 阶段解码正常刷新目标 EWMA。
- **离线不变量检查器（`experiments/asrload/slow_migration_check.py`）**：I1–I6 正例与反例共 6 组单测通过，`experiments/asrload` 全量 221 项 Python 测试通过。
- **全量 `-race` 与 `vet` 回归**：`proto/tide/asr/v1`、`internal/realasr`、`internal/workerpool`、`internal/gateway`（95.17s）、`cmd/gateway` 与独立模块 `workers/sherpa/...` 全部通过 `go vet` 与 `go test -race`。
