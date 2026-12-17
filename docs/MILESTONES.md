# Tide Milestones

> 最后核对：2026-12-17。本文仅维护**阶段级里程碑、核心量化结果与已知边界**；当前架构真相见 [ARCHITECTURE.md](ARCHITECTURE.md)，长期设计决策见 [ADR 索引](adr/README.md)，逐日实现与验收明细保留在只读档案 [worklog/](worklog/) 与 [experiments/](experiments/) 及 Git 历史中。

## 阶段总览

| 阶段 | 主题 | 状态 | 核心产出与代表性证据 | 对应 ADR |
| --- | --- | --- | --- | --- |
| **阶段 1–2** | 端到端流式链路 | 已完成 | 打通 Client → WS Gateway → gRPC ASR Worker 双向流与基础协议 | [ADR-001](adr/001-streaming-boundary.md) |
| **阶段 3** | 会话生命周期与优雅清理 | 已完成 | 统一正常结束、断连、输入超时、停服与取消的会话回收路径，零泄漏验证 | [ADR-002](adr/002-session-lifecycle.md) |
| **阶段 4** | 背压、准入与超时边界 | 已完成 | 会话数准入、有界发送/结果写/尾部超时与处理确认积压预算 | [ADR-003](adr/003-session-admission.md)–[005](adr/005-processed-audio-budget.md) |
| **阶段 5** | 多 Worker 调度与容量对照 | 已完成 | 异速 Worker 轮询 vs 加权轮询（12 并发完成率 30/36 → 36/36），独立负载压测与可观测性 | [ADR-006](adr/006-mock-shared-capacity.md), [007](adr/007-session-worker-selection.md) |
| **阶段 6** | v2 可恢复会话与显式取消 | 已完成 | `/v2/asr` 握手/代次/有界重放/累计 ACK；断网开关对照 0/3 → 3/3，10 分钟 6 轮滑动恢复 2/2（19.2 MB、6,001 结果），主动 `cancel/cancelled` | [ADR-008](adr/008-v2-resumable-session-cancel.md) |
| **阶段 7** | 真实 Sherpa ASR 与共享执行器 | 已完成 | 真实模型分段快照、单写者串行共享执行器（`shared` 模式，2×4 路较单流模型 RSS 降 63.7%–74.8%）、6×2 分进程 12 路 6 分钟实测（partial P95 76.04 ms、Worker RSS 2.51 GiB） | [ADR-009](adr/009-realasr-snapshot-segmentation.md), [010](adr/010-shared-serial-executor.md) |
| **阶段 8** | 分段 Worker 故障迁移 | 已完成（默认关闭） | 逻辑会话/attempt 分层、Replay+Fence 追赶与客户端无感切换；真实 KILL/STOP 故障与恢复交错验收，后以 `(committedFinalSeg, deliveredEnd, replayWatermark)` 替换 SHA-256 账本 | [ADR-011](adr/011-segmented-worker-failover.md) |
| **阶段 9** | 自适应路由、慢迁移与高并发调优 | 已完成 | P2C + Peak-EWMA 与 3 态健康机 + 两级慢迁移（6×2 真实 Sherpa E1–E6 含 30 分钟 soak）；消除 `selectgo` 锁争抢（-94%~-96%）与 WS 音频分配（-56%），稳态容量达 1,250 路（I1–I4 达 1,750 路）并通过 15 分钟 95,688 会话零泄漏 soak | [ADR-012](adr/012-adaptive-routing-slow-migration.md), [013](adr/013-gateway-high-concurrency-runtime.md) |
| **架构清理** | 去遗留与并发状态机重构（2026-12-17） | 已完成 | 下线 v1 协议与旧采样器/压测器、移除证伪的 `FuseAcceptReady`、拆解 `session_control`/`failover_stream`/`workerpool`/`wsclient`、抽离 `internal/loadgen`、补齐 Mock Worker 指标与 Grafana 24 面板 | [ARCHITECTURE.md](ARCHITECTURE.md) |

## 关键阶段总结入口

- **第六阶段（v2 可恢复会话）**：[第六阶段总结](worklog/2026-10-14-stage-six-summary.md)、[v2 显式取消设计](worklog/2026-11-28-explicit-cancel-design.md)
- **第七阶段（真实 Sherpa 与多流共享）**：[第七阶段总结](worklog/2026-10-27-stage-seven-summary.md)、[共享多流收口评审](worklog/2026-11-28-multistream-closeout-next-review.md)、[6×2 整机容量基线](experiments/results/host-capacity-baseline-2026-11-28/README.md)
- **第八阶段（分段 Worker Failover）**：[Worker 故障迁移总结](worklog/2026-11-30-worker-failover-summary.md)、[可靠性 160 点报告](experiments/results/reliability-fixed160-2026-11-30/README.md)、[Watermark 幂等去重](worklog/2026-12-17-replay-watermark-dedup.md)
- **第九阶段（P2C+EWMA、慢迁移与高并发运行时）**：[P2C+EWMA 与慢迁移记录](worklog/2026-12-01-p2c-ewma-slow-migration-log.md)、[Gateway 高并发容量调优记录](worklog/2026-12-02-gateway-capacity-runtime-log.md)

## 当前能力边界与未闭环缺口

这里的“已完成”表示满足各阶段约定的实验与测试范围，不自动等同于生产承诺。当前明确保留的边界包括：

1. **单机同源基线**：上述真实模型 12 路与 Mock Gateway 1,250 路均产出于单台 Apple M2 Pro（回环网络），跨机网络、多变声学与小时级生产流量需另行验证。
2. **Worker Failover 默认关闭**：需显式 `-enable-worker-failover` 开启；已覆盖节点宕机/暂停与慢节点迁移，尚未覆盖 Gateway 实例自身高可用或跨 Gateway 无损恢复。
3. **非确定性模型重放**：已由 watermark + segment-final 幂等策略保障单调交付（I1–I6），但切换节点后的实时文本不承诺与旧节点逐字符字节一致。
4. **完整问诊持久化与延后转录**：当前有限重放缓冲用于短时断网与节点切换，不替代完整录音持久化与离线补算（后续演进通过 GitHub Issues 跟踪）。

## 维护约定

- 本文只记录**阶段级里程碑变化**，不再追加逐日微任务进度或 `git log` 式更新记录。
- 逐轮设计、排查与验收细节写入 `docs/worklog/YYYY-MM-DD-<topic>.md`（模板见 [worklog/TEMPLATE.md](worklog/TEMPLATE.md)）。
- 影响长期契约的架构变动同步更新 [ARCHITECTURE.md](ARCHITECTURE.md) 与 [docs/adr/](adr/README.md)。
