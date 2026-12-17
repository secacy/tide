# ADR-012：基于 Peak-EWMA 的 P2C 自适应调度、三态健康状态机与两级主动慢节点迁移

- 状态：Accepted
- 记录日期：2026-12-17
- 覆盖阶段或子系统：自适应调度与慢节点治理（2026-12-01）
- 依据性质：回溯整理，依据同期规格与验收记录 [P2C+EWMA 与慢迁移规格](../worklog/2026-12-01-p2c-ewma-slow-migration-spec.md) 与 [P2C+EWMA 验收日志](../worklog/2026-12-01-p2c-ewma-slow-migration-log.md)。
- 关联：在 Failover/自适应模式下替代 [ADR-005](005-processed-audio-budget.md) 与 [ADR-007](007-session-worker-selection.md)，扩展 [ADR-003](003-session-admission.md) 与 [ADR-011](011-segmented-worker-failover.md)

## 问题与约束

静态轮询与平滑加权轮询无法感知运行期的局部降速（CPU 争抢、热节流、局部慢节点），新会话会持续落入慢节点导致长尾延迟飙升；而慢节点上**已在途**的长会话仅靠新会话避让无法自救。另一方面，静音期没有 `Decode` 样本，普通 EWMA 会被静音冲刷失真；若仅按本地积压字节直接熔断，又会抢占 `SIGSTOP` 进程挂起时的故障迁移机会。

## 可选方案与依据

1. **周期性独立健康探针 + 静态摘除**：探针路径与真实推理路径脱节，容易误判且恢复时易引发惊群。
2. **全量扫描 + 仅被动超时熔断**：集群扩大时选路成本上升，且慢节点在途会话必须拖到完全超时失败才能脱离。
3. **带内 `WorkerTiming` + 非对称 Peak-EWMA + P2C 选路 + 三态健康 FSM + 两级主动迁移（采用）**：
   - 复用现有业务结果与 `FenceAck` 携带 `WorkerTiming`（`decode_*` 与 `fence_queue_wait_us`），零额外探针 RPC；
   - 静音期仅在 `Fence` 排队延迟超过当前估计时上推（peak-only），防止静音洗白慢节点；
   - 通过 `Healthy → SlowDegraded → HalfOpen（单流探测）→ Healthy` 指数退避闭环实现自动恢复；
   - 通过 `slow_drain`（后台定时排空慢节点高积压流）与 `slow_prefuse`（软水位预警迁移）主动救回在途慢流，并把硬熔断门控在新鲜 `FenceAck` 上以保护 `SIGSTOP` 故障迁移。

## 决策与契约

- **统一调度池与策略矩阵（`internal/workerpool`）**：`FailoverPool`/`NewAdaptivePool` 统一承载 `p2c_ewma`（推荐）、`fullscan_ewma`、`swrr`、`healthy_max_free`，所有策略共享 `WorkerLease` 名额租赁与 `catchingUp` 追赶惩罚权重。
- **三态健康状态机**：基于绝对 EWMA 阈值、相对健康中位数倍率与持续时间窗口转入 `SlowDegraded`；冷却到期转入 `HalfOpen`，仅允许单条真实探测流通过连续健康窗口与最小真实 Decode 样本数检验后恢复 `Healthy`，否则退避翻倍。
- **两级主动慢迁移与防抖约束**：
  - `slow_drain` 与 `slow_prefuse` 共享并发上限（`MaxConcurrentSlow`）、单会话冷却（`SessionCooldown`）、单会话上限（`MaxSlowAttempts`）及目标相对收益门槛（`MinGainRatio`）；
  - 硬熔断 `BacklogHardBytes` 仅在收到新鲜 `FenceAck` 时判定，确保节点完全卡死（`SIGSTOP`）时仍由 `FenceTimeout` 走 ADR-011 故障迁移而非直接杀流。
- **实现入口**：`internal/workerpool/adaptive.go`、`ewma.go`、`failover.go`、`internal/gateway/slow_migration.go`、`failover_stream.go`。

## 事实、假设与代价

**已验证事实：** 真实 6×2 Sherpa 集群完成 E1–E6 全套对照与对抗测试，覆盖慢节点注入、OS 级 CPU 限速（E6）、恢复闭环（E5）与 30 分钟长稳 soak（E3）（[验收日志](../worklog/2026-12-01-p2c-ewma-slow-migration-log.md)）。

**架构假设：** 集群存在可比的健康基线节点（用于计算健康中位数）及可供慢迁移落脚的富余名额。

**当前约束与代价：** 当全部节点同时过载变慢时，相对中位数失效，仅依赖绝对阈值与硬熔断兜底；参数维度较多，需随硬件基线标定阈值。

## 重新评估条件

当 Worker 侧支持直接上报精确队列深度/CPU 饱和度，或引入跨 Gateway 实例的全局控制面调度器时，需重新评估本地 EWMA 推断与去中心化选路模型。
