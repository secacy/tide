# ADR-011：分段 Worker 故障转移与基于水位的非确定性重放去重

- 状态：Accepted
- 记录日期：2026-12-17
- 覆盖阶段或子系统：Worker 故障迁移（2026-11-29 至 2026-12-01）与重放去重重构（2026-12-17）
- 依据性质：回溯整理，依据同期记录 [分段重放契约](../worklog/2026-11-29-segment-replay-contract-design.md)、[故障迁移实现](../worklog/2026-11-29-worker-failover-implementation.md)、[迁移总结](../worklog/2026-11-30-worker-failover-summary.md)、[回执竞态修复](../worklog/2026-12-01-final-commit-race.md) 与 [重放水位去重](../worklog/2026-12-17-replay-watermark-dedup.md)。
- 关联：扩展 [ADR-001](001-streaming-boundary.md)、[ADR-004](004-operation-deadlines.md)，在 Failover 模式下替代 [ADR-007](007-session-worker-selection.md) 的不可迁移约束

## 问题与约束

长时问诊期间，单个 ASR Worker 可能因崩溃（`SIGKILL`）、挂起（`SIGSTOP`）或网络中断失效。客户端不希望因后端单节点故障而断开会话或丢失已识别内容；同时，不同 Worker/硬件/多线程微抖动下，重放同一段音频生成的中间 partial 文本未必逐字节与原 Worker 完全一致。

## 可选方案与依据

1. **要求客户端断线重连到新 Worker 从头上传**：暴露后端故障给上层应用，且需要客户端缓存整场数十分钟音频。
2. **基于 SHA-256 修订账本做精确重放比对（已替代）**：2026-11-29 初版要求替代 Worker 的每条 `(segment, revision)` 文本与元数据 SHA-256 与旧账本逐条一致；2026-12-17 评审认为这把系统高可用错误绑定在了推理逐字确定性上，在异构/非确定性模型上会误判 `ErrReplayMismatch`。
3. **固定分段检查点 + `ReplayStart`/`Ready`/`Fence` 控制面 + `(committedFinalSeg, deliveredEnd, replayWatermark)` 水位去重（采用）**：
   - 将逻辑会话解耦为多个物理 gRPC `attempt`，仅在 Gateway 有界保留未定稿分段及之后的 PCM；
   - 故障发生时隔离原节点（Quarantine），从已提交分段边界 `baseOffset` 在新 Worker 重放追赶；
   - 切换后用已提交定稿段号跳过重复定稿、用已交付锚点水位抑制落后 partial，校验结构单调性而非逐字哈希。

## 决策与契约

- **控制面契约（`proto/tide/asr/v1/asr.proto`）**：新 `attempt` 首帧发送 `ReplayStart(profile, baseOffset, segmentBytes, maxAudioBytes)`，Worker 核验 `replay_profile`（SHA-256）匹配后返回 `ReplayReady`；运行期周期发送 `ReplayFence(id, endOffset)`，通过 `Executor` 排队确认 Worker 存活与执行推进，超时触发 `FenceTimeout` 迁移。
- **Attempt 隔离与有界预算**：每场保留有界 `MaxReplayBytes`（默认 2MiB），全局共享 `GlobalReplayBytes`（默认 64MiB）；每个物理 `attempt` 拥有独立上下文与 Lease，旧 `attempt` 退休后的迟到消息严格丢弃。
- **非确定性水位去重**：`replayHistory` 维护 `committedFinalSeg`（已向客户端提交的最大定稿段号）、`deliveredEnd`（已交付最大输入锚点）与 `replayWatermark`（切流瞬间冻结的水位），仅强制单 `attempt` 内的段号/revision/锚点结构单调，不再维护 SHA-256 账本。
- **实现入口**：`internal/gateway/failover_stream.go`、`failover_config.go`、`replay_history.go`、`internal/realasr/worker_replay.go`。

## 事实、假设与代价

**已验证事实：** 6×2 真实 Sherpa 负载下完成 KILL/STOP 故障验证、恢复与迁移交错四档验证及 160 次可靠性评估收口（[可靠性统一报告](../experiments/results/reliability-fixed160-2026-11-30/README.md)）；2026-12-17 非确定性水位去重与乱序/边界单测通过全量 race（[replay-watermark-dedup](../worklog/2026-12-17-replay-watermark-dedup.md)）。

**架构假设：** 集群中存在同构 `replay_profile` 且有空闲名额的替代 Worker；单段未定稿音频可容纳于 `MaxReplayBytes` 内并在迁移期限内追赶完成。

**当前约束与代价：** 不解决 Gateway 本身崩溃；`SIGSTOP` 检测延迟受 `FenceInterval + FenceTimeout` 下限约束；满载无空闲名额时会明确返回 `migration_exhausted`。

## 重新评估条件

当需要支持跨 `replay_profile` 灰度升级期间热迁移、或需要取消固定分段改为任意检查点快照迁移时，需重新评估重放协议。
