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

---

## M1：统一策略选路（SWRR / P2C+EWMA / FullScan+EWMA）与节点健康状态机（2026-12-01）

### 意外与踩坑

1. **`HalfOpen` 若直接复用降级前的高位旧 EWMA，会误杀真恢复节点（实现前推演拦截）**
   - **问题**：节点排空进入 `SlowDegraded` 时 EWMA 冻在 `~160–240ms`。冷却到期进入 `HalfOpen` 后，即使节点已彻底恢复（实测 Decode `~15–20ms`），首几步样本按 `DecayTau=5s` 衰减时主 EWMA 仍高达 `~150ms > 120ms`，若直接用主 EWMA 判探针失败，真恢复节点会在第一批样本即被误退回。
   - **改动**：进入 `HalfOpen` 时启用独立的 `probeEWMA` 评估真实 Decode，同时要求 `probeElapsed >= 5s` 且 `probeSamples >= 10`（累计步长封顶 1s，防空闲间隙伪造活跃时长）；晋升 `Healthy` 时用 `probeEWMA` 替换主 EWMA 并重置冷却；连续 2 次探针观测超标即回退 `SlowDegraded` 并指数退避。

2. **首轮 E1 实验暴露 2 个夹具坑 + 1 个真实容量降级现象（原始归档保留在 `docs/experiments/results/m1-p2c-ewma-2026-12-01`）**
   - **现象 1**：首轮 E1 所有臂的 `partial_latency.count = 0`。
   - **验证与原因**：检查 `reports.json` 发现两处原因：(a) `data/pcm/test6s.pcm` 实际为无语音夹具，仅在 EOF 产出 1 条 `input_end_final`；(b) `v2-loadgen` 输出的普通 partial 类型字段是 `"audio_partial"` 而非 `"partial"`。
   - **现象 2**：首轮 E1a（6.4s 音频、600ms 间隔，峰值 10.7 并发 > 5 台健康节点 10 槽）中 `p2c_ewma`/`fullscan_ewma` 各有 `1/18` 落到慢节点；E1c（双慢仅剩 8 健康槽，峰值 9.1 并发）各有 `2/16` 落到慢节点。这实际验证了“健康节点全满时允许新会话降级回退到 `SlowDegraded` 而非拒绝”的兜底行为。
   - **改动**：保留首轮归档不覆盖；修正 `extract_partial_ms` 过滤 `"audio_partial"`，从 `data/pcm/test.pcm` 切片 8s 真实中文语音（每场产出 23 条 `audio_partial`），将到达间隔调整至健康容量内，补跑归档至 `docs/experiments/results/m1-e1-speech-2026-12-01`。

3. **`cmd/gateway` 新增 `-listen` 标志导致既有 `TestParseGatewayConfigValues` 全量失败**
   - **原因**：旧单测对 `gatewayConfig` 做结构体等值比较，预期未传 `-listen` 时字段为零值 `""`，而初版把默认值直接赋为 `":8080"`。
   - **改动**：`parseGatewayConfig` 保持 `ListenAddr: ""`，在 `run()` 内空值回落到 `:8080`，既有测试零改动通过。

### 决策验证：D2（6×2 单 Gateway 集群下 `P2C+EWMA` vs `FullScan+EWMA`）

- **实验条件**：M2 Pro 本机，6 个独立 `sherpa-asr-worker` 进程（int8 Zipformer，`shared` 模式，`max-sessions=2`，`threads=2`，`segment=640KB`，`fence_interval=250ms`），单 Gateway（`seed=42`，`abs_threshold=120ms`，`ratio=2.0`，`sustained_window=2s`），输入为 `test.pcm` 前 8s 真实中文语音（每场 23 条 `audio_partial`），慢节点注入 `multiplier=3.0, extra_delay_ms=130`。
- **E1 三场景实测数据**（归档：`docs/experiments/results/m1-e1-speech-2026-12-01/summary.json`，全场景完成率 100%，I2 资源归零全部通过）：

| 场景 | 策略 | 慢节点准入 | `audio_partial` 样本数 | P50 (ms) | P95 (ms) | P99 (ms) | Max (ms) | 最差会话 P95 (ms) |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| **E1a 单慢滚动** (18 场, 1000ms) | `swrr` (A) | 3/18 (16.7%) | 414 | 20.04 | 201.32 | 486.99 | 613.57 | 550.56 |
| | `p2c_ewma` (B) | **0/18 (0.0%)** | 414 | 19.35 | **35.95** | **45.43** | 60.51 | 38.90 |
| | `fullscan_ewma` (D) | **0/18 (0.0%)** | 414 | 18.99 | **35.05** | 52.70 | 63.35 | 43.59 |
| **E1b 单慢突发** (3×8 并发, 0ms) | `swrr` (A) | 4/24 (16.7%) | 552 | 49.79 | 974.46 | 1877.87 | 2159.37 | 1965.38 |
| | `p2c_ewma` (B) | **0/24 (0.0%)** | 552 | 46.70 | **74.16** | **96.30** | 120.57 | 91.13 |
| | `fullscan_ewma` (D) | **0/24 (0.0%)** | 552 | 49.42 | **66.45** | **73.71** | 77.24 | 74.99 |
| **E1c 双慢滚动** (16 场, 1200ms) | `swrr` (A) | 6/16 (37.5%) | 368 | 18.96 | 254.41 | 488.44 | 508.58 | 378.92 |
| | `p2c_ewma` (B) | **0/16 (0.0%)** | 368 | 17.47 | **31.39** | **33.04** | 39.20 | 33.37 |
| | `fullscan_ewma` (D) | **0/16 (0.0%)** | 368 | 17.48 | **30.65** | **33.10** | 36.20 | 32.98 |

- **结论与权衡更新（更新 D2）**：
  1. 相对静态 `swrr`，两种自适应策略均将慢节点新流准入降至 **0.0%**，单慢突发场景 partial P95 下降 **92.4%–93.2%**（`974.46ms → 74.16ms / 66.45ms`），P99 下降 **94.9%–96.1%**。
  2. **P2C vs FullScan 的实测边界**：在单 Gateway + 原子更新 `active_leases` 的 6×2 小集群下，不存在跨网关羊群效应；`FullScan+EWMA` 在 8 路并发突发时总能严格均摊健康节点（P95/P99 `66.45 / 73.71ms`），比 `P2C+EWMA`（`74.16 / 96.30ms`）尾延迟更稳；而 `P2C+EWMA` 具备 $O(1)$ 大规模扩展性与多实例无中心抗羊群特性。二者已同接口并存，M2–M4 继续以 `p2c_ewma` 为默认主线，面试时可客观陈述该 6 节点实测结论。

### E5（新流视角恢复）与 M1 存量失败对照实测数据

- **条件**：同上 6×2 真实 Sherpa 集群，策略 `p2c_ewma`，`cooldown=10s`，`probe_window=5s`，`probe_min_samples=10`（归档：`docs/experiments/results/m1-p2c-ewma-2026-12-01/summary.json`）。
- **E5 真恢复**（I5 & I2 通过）：
  - `healthy → slow_degraded`（`ewma=158.07ms`，`median=14.00ms`）→ 冷却 `+10.21s` 转 `half_open` → 确定性放行 1 路 12s 探针流 → 经 9.1s 稳定观测转 `healthy`（`ewma=19.48ms`，解除限速到恢复总计 `16.53s <= 30s`）→ 后续波恢复接流，最终 `ewma=23.85ms`。
- **E5 假恢复**（I5 & I2 通过）：
  - `healthy → slow_degraded`（`ewma=153.87ms`）→ `+10.11s` 转 `half_open` → 放行 1 路探针流 → `4.74s` 检出 `probe_failed`（`ewma=199.53ms`）立刻退回 `slow_degraded` → 下一次 `cooldown_expired` 精确退避至 **`+20.02s`**（`10s → 20s` 指数退避生效），后续波 0 流量误入。
- **M1 存量失败对照（作为 M2 慢迁移基线）**：
  - 条件：10 路并发 20s 真实中文语音（`640KB`，570 条 `audio_partial`），稳定运行 4s 后对 Worker 0 注入 `multiplier=3.0, extra_delay_ms=140`，策略 `p2c_ewma`（关闭慢迁移）。
  - 结果：Gateway 成功识别并将 Worker 0 标为 `slow_degraded`（`ewma=159.05ms`，结束时 `204.56ms`），但**已绑定在 Worker 0 上的 2 路存量会话无法逃逸**——健康 8 路 partial P95 为 **`14.74–18.18ms`**，受困 2 路 partial P95 飙升至 **`2305.93ms` 与 `2370.30ms`**（Max `2747.23ms`，`end_to_completed` 超过 `3.17–3.32s`），拉高 10 路整体 partial P95 至 **`1636.84ms`**、P99 至 **`2305.93ms`**。这定量证明了 M2 存量慢迁移的必要性。

---

## M2：两级慢迁移（主动排空 + 软水位前置迁移）与积压熔断协作（2026-12-01）

### 踩坑与实现关键修正

1. **`failoverStream` 命令拒绝默认终止整场的坑（实现前核查拦截）**
   - **问题**：`failover_stream.go` 既有命令循环为 `if err != nil && c.kind != "reserve" { s.terminal = err; return }`。新增 `slow_migrate` 命令后，若排空控制器投递许可时会话恰好在那一微秒进入 `ended`/`migrating`，拒绝命令若落入该分支会直接把健康会话杀掉。
   - **改动**：显式排除 `c.kind != "slow_migrate"`，拒绝仅回复错误让控制器调用 `permit.releaseAll()` 归还预占名额与令牌，原会话无感继续运行。

2. **`TestSlowMigrationPreFuse` 初次失败暴露多槽容量下存量落位假设**
   - **现象**：首次跑 `prefuse_saves_with_healthy_margin` 时 `events=[]`（未触发慢迁移）。
   - **原因**：`w1` 有 2 槽，测试只预占了 1 槽，`w1` 的分数 `20*(1+1)=40` 仍远低于 `w0` 的 `240*1=240`，导致待测会话一开始就路由到了健康的 `w1`。
   - **验证**：预占满 `w1` 的 2 槽迫使首流落位 `w0` 后再释放 `w1`，软水位 `slow_prefuse` 稳定触发并完整通过 `-race`。

3. **防抢杀方向 4 `SIGSTOP` 与迁移中目标崩溃的可控 `-race` 验收**
   - `TestHardFuseDoesNotPreemptSIGSTOPDirection4Failover`：开启 `BacklogHardBytes=12` 且关闭慢迁移，对 `w0` 注入静默暂停（零 `FenceAck`）并继续灌入 `20B > 12B`，验证硬熔断不触发、会话稳妥等待 `220ms` `FenceTimeout` 切至 `w1` 完整恢复。
   - `TestMidSlowMigrationTargetCrashFallsBackToHardFaultAndZerosResources`：慢迁移切至 `w1` 后 `w1` 在重放首块崩溃，验证立即释放 `slowMigrationToken` 与 `w1` 的 `catching_up`、`Quarantine(w1)` 并无缝转方向 4 硬故障切至 `w2` 完成，全部计数归零。

### E2 真实 6×2 Sherpa 主对照数据（中度 & 重度两档降速 × A / B / C）

- **实验条件**：M2 Pro 本机，6 个独立 `sherpa-asr-worker`（int8 Zipformer，`shared`，`max-sessions=2`，`threads=2`，`segment=640KB`），10 路并发 **26s 跨段真实中文语音（`832KB`，无故障参考 77 条更新含跨段 final）**；Gateway `fence_interval=250ms`、`hard_fuse=35200B (1.1s)`、`soft_watermark=24000B (0.75s)`、`drain_debounce=2s`、`max_concurrent_slow=1`、`min_gain_ratio=0.6`。稳态运行 `3.5s` 后对当前承载 2 路会话的 Worker 注入降速；结束后解除限速并跑 6 路新会话探针验证 I2。
- **归档路径**：`docs/experiments/results/m2-e2-slow-migration-2026-12-01/summary.json`。

| 降速档位 | 对比组 | 完成 / 熔断 | 整体 `audio_partial` P95 / P99 (ms) | 受影响 2 场 P95 (ms) | 其余 8 场健康流 P95 (ms) | 慢迁移事件与并发峰值 | I1 / I2 / I4 / I6 |
| --- | --- | --- | --- | --- | --- | --- | --- |
| **中度** (`2.5× + 105ms`) | Baseline A (`swrr`) | 10/10, 0 熔断 | 224.93 / 600.84 | 600.84 | 17.29 | 0 | I1/I2/I4 通过 |
| | Baseline B (`p2c_ewma`) | 10/10, 0 熔断 | 183.34 / 545.37 | 545.37 | 16.69 | 0 | I1/I2/I4 通过 |
| | **Target C (`p2c + slow`)** | **10/10, 0 熔断** | **144.00 / 192.89** (-67.9% P99) | **192.89** (-64.6% vs B) | **18.75** (+2.07ms) | **2 次 `slow_drain`**，峰值并发=1 | **全部通过** |
| **重度** (`3.0× + 210ms`) | Baseline A (`swrr`) | 9/10, **1 熔断** | 260.76 / 998.68 | 1077.89 | 20.72 | 1 次 `backlog_hard_fuse` | I1/I2/I4 通过 |
| | Baseline B (`p2c_ewma`) | 9/10, **1 熔断** | 259.15 / 970.54 | 1037.78 | 18.06 | 1 次 `backlog_hard_fuse` | I1/I2/I4 通过 |
| | **Target C (`p2c + slow`)** | **10/10, 0 熔断** | **34.75 / 254.54** (-86.6% P95) | **254.54** (-75.5% vs B) | **26.46** (+8.40ms) | **2 次 `slow_prefuse`**，峰值并发=1 | **全部通过** |

### 决策定型（关闭 Q2，验证 D5）

1. **两级触发自然分工验证**：中度降速未触软水位但持续超标，由**触发源 A（`slow_drain`）**逐场排空，把受影响 P95 从 `545ms` 压到 `193ms`；重度降速在进入 `SlowDegraded` 前积压已快速爬坡，由**触发源 B（`slow_prefuse`）**在 `0.75s` 软水位抢先串行逃生（第 1 场追赶仅 `148ms`，释放令牌后第 2 场 `192ms` 迁至另一台健康节点），在撞上 `1.1s` 硬水位前全部救回，且 77 条跨段结果逐条一致（I1 100%）。
2. **关闭 Q2（软水位 `0.75s` + `FenceInterval=250ms` + 并发上限 1）**：实测串行排空 2 场耗时均 `<200ms`，完全来得及在 `1.1s` 硬水位前双双逃生，且将对健康流 P95 的影响压在 `+2.07ms`（中度）与 `+8.40ms`（重度），维持 D5 暂定决策（`max_concurrent_slow = 1`）无需上调至 2。
3. **重度降速 A/B 仅 1 场熔断的物理机制**：当慢节点上 2 路中第 1 路撞上 `1.1s` 熔断退出后，该节点并发由 2 降至 1，单路 `~240ms/Decode` 低于单流 `~300ms` 步进实时预算，另一路虽承受 `>1000ms` 延迟但不再继续积压——直观印证了单 owner 多流排队叠加正是压垮慢节点的核心诱因。

---

## M3：边界对抗（E4-①/②/③）与慢迁移闭环恢复（E5）（2026-12-01）

### 实测亮点与系统联动发现

1. **假恢复闭环下的“单探针拦截 + 主动排空二次自救”**
   - 在开启慢迁移的 E5 假恢复测试中，`HalfOpen` 确定性仅放行 1 路探针流（session 11）到复发的慢节点；`698ms` 后即因 `probe_failed`（`ewma=213.98ms`）退回 `slow_degraded` 并指数退避（`15s → 30s`）。
   - 紧接着经过 2s 防抖，`slow_drain` 主动将这 1 路踩坑探针流迁至健康节点（追赶仅 `112ms`），实现“试探最多暴露 1 路、识破后连探针流本身也能逃生”的闭环效果。

2. **慢迁移追赶中途真实 `SIGKILL` 的毫秒级交接与容量设计**
   - 要让真实 `kill -9` 精准命中 `CatchingUp` 而非追赶结束后的 `Active`，需在会话积累约 `9s`（`~288KB`）段内历史后再触发重度降速（使健康目标重放窗口达到 `~400–600ms`），并用 `15ms` 高频轮询捕获 `migration_started`。
   - 同时在 6×2 集群中以 8 路并发做容灾实验：既由鸽巢原理保证慢节点必承载 2 路，又使目标节点被杀后剩余 4 台健康节点（8 槽）足以完整接管被杀节点原流与慢节点逃逸流，避免把流挤回慢节点造成假性失败。

### E4 边界对抗与 E5 闭环恢复真实 6×2 Sherpa 数据

- **实验条件**：M2 Pro 本机，6 个独立 `sherpa-asr-worker`（int8 Zipformer，`shared`，`max-sessions=2`，`threads=2`，`segment=640KB`），全部使用 **Target C（`p2c_ewma + enable_slow_migration`）**，参数与 M2 一致（`abs_threshold=120ms`、`ratio=2.0`、`sustained_window=2s`、`drain_debounce=2s`、`max_concurrent_slow=1`、`min_gain_ratio=0.6`、`soft=24000B`、`hard=35200B`、`fence_interval=250ms`；E5 `cooldown=15s`、`probe_window=5s`、`probe_min_samples=10`）。
- **归档路径**：`docs/experiments/results/m3-e4-e5-2026-12-01/summary.json`。

| 实验场景 | 负载与注入条件 | 核心结果与关键指标 | 不变量验证 |
| --- | --- | --- | --- |
| **E4-① 全员降速** | 10 路 20s 语音，`t=3.5s` 全部 6 台同时 `2.0× + 120ms` | 全部 6/6 节点峰值 EWMA 突破 `120ms`（`149.87–160.16ms`），**`0` 次 `SlowDegraded`、`0` 次慢迁移**（0 风暴），10/10 完成 | I1 / I2 / I4 (`zero_slow`) **全部通过** |
| **E4-② 12/12 满载无余量** | 12 路 26s 跨段语音（注入时 `active_leases=12`），1 台 `3.0× + 210ms` | 慢节点 EWMA `205.95ms` 进入 `slow_degraded`，因无健康空槽 **`0` 次慢迁移**；1 路优雅触发 `audio_backlog_exceeded` 硬熔断，**其余 10 路健康流 100% 完成且 partial P95 仅 `22.73ms`** | I1 (11/11) / I2 / I4 (`zero_slow`) **全部通过** |
| **E4-③ 慢迁移途中目标 `kill -9`** | 8 路 26s 跨段语音，`t=9s` 重度降速；`slow_prefuse` 启动 **`29.3ms` 后**对目标进程发真实 `SIGKILL` | 目标节点同毫秒 `Quarantine` 转 `unhealthy`，3μs 后 `slowMigrationPermit` 记 `migration_failed` 释放令牌与 `catching_up`；会话自动转方向 4 硬故障恢复，另 1 路随后由 `slow_drain` 迁走（`563ms`）；**8/8 全部完成，整体 P95 `28.10ms`** | I1 (8/8, 77/77 条) / I2 (含被杀节点归零 + 剩余 5 台 6 路探针) / I4 **全部通过** |
| **E5-True 闭环真恢复** | Phase 1：10 路 18s 语音降速并由 `slow_drain` 串行排空 2 路（`483ms / 452ms`）；Phase 2：`t=18.58s` 解除限速 | 冷却 `+15.03s` 转 `half_open` → 放行 1 路探针 → `5.65s` 稳定观测后晋升 `healthy`（`ewma=19.40ms`，解除至恢复总计 **`11.21s <= 35s`**）→ 恢复正常接流 | I1 / I2 / I4 / I5 **全部通过** |
| **E5-Fake 闭环假恢复** | Phase 1 同上排空 2 路；Phase 2：解除 3s 后重新注入 `3.0× + 135ms` | 转 `half_open` 后仅放行 1 路探针 → **`698ms` 检出 `probe_failed`**（`ewma=213.98ms`）退回 `slow_degraded` 并退避（`15s→30s`）；随后 `slow_drain` 将该探针流迁走（`112ms`）；后续 8 路验证波 **`0` 流量误入** | I1 / I2 / I4 / I5 **全部通过** |

---

## M4：真实 OS 级限速对照（E6）与 30 分钟长静音稳态长跑（E3）（2026-12-01）

### E6：真实 macOS `taskpolicy -b` + E-core 竞争 OS 级限速对照（Baseline A vs Target C）

- **实验条件与单机边界标注**：
  - 宿主机为 Apple M2 Pro（`12 核 = 8 P-cores + 4 E-cores`），**全程关闭应用层 `sleep` 慢注入**。
  - 利用 macOS 原生 `taskpolicy -b -p <pid>` 将目标 Worker 压入 Background QoS（内核绑定至 4 个 E-cores），同时在 Background QoS 内拉起 24 个纯计算竞争进程打满 4 个 E-cores。
  - **单机隔离实测验证**：健康 5 台 Worker 稳态运行在 8 个 P-cores 上（平均 CPU `19.6%–38.2%`，稳态 EWMA `18–26ms`），基本不受 E-core 竞争波及；受限 Worker 平均 CPU 被真实 OS 调度器压降至 **`0.8%–7.5%`**，真实 Decode EWMA 飙升至 **`469–615ms`**。
  - 负载为两阶段混合：Phase 1 为 10 路 26s 跨段存量长流（`t=3.5s` 起施加 OS 限速）；Phase 2 保持 OS 限速不解除，追加 12 路 15s 滚动新流。保留两轮独立归档：
    1. **健康容量内（`wave-interval=1800ms`，峰值并发 ≤ 10 健康槽）**：`docs/experiments/results/m4-e6-os-throttle-within-cap-2026-12-01/summary.json`；
    2. **超健康容量突发（`wave-interval=1200ms`，峰值并发冲至 12/12 满载）**：`docs/experiments/results/m4-e6-os-throttle-2026-12-01/summary.json`。

| E6 负载形态 | 对比组 | 完成 / 熔断 | Phase 1 存量 P99 (ms) | Phase 2 新流慢节点准入 | Phase 2 新流 P99 (ms) | 整体 P95 / P99 (ms) | I1 / I2 / I4 |
| --- | --- | --- | --- | --- | --- | --- | --- |
| **健康容量内** (`1800ms`) | Baseline A (`swrr`) | 18/22, **4 熔断 (18.2%)** | 837.73 | 2/12 (16.7%) | 1645.32 | 31.32 / 1427.54 | I1/I2/I4 通过 |
| | **Target C (`p2c + slow`)** | **22/22, 0 熔断 (0.0%)** | **86.53** (-89.7%) | **0/12 (0.0%)** | **39.43** (-97.6%) | **26.70 / 39.57** (-97.2% P99) | **全部通过** |
| **超健康容量突发** (`1200ms`, 峰值 12/12) | Baseline A (`swrr`) | 18/22, **4 熔断 (18.2%)** | 913.01 | 2/12 (16.7%) | 838.39 | 31.99 / 843.37 | I1/I2/I4 通过 |
| | **Target C (`p2c + slow`)** | **22/22, 0 熔断 (0.0%)** | **30.36** (-96.7%) | 2/12（健康 10 槽全满后回退） | 1429.39（回退后再次迁出存活） | 32.19 / 589.26 | **全部通过** |

- **E6 暴露的两个真实系统洞察**：
  1. **极快 `slow_prefuse` 排空与 `SustainedWindow` 的时序关系**：真实 OS 重度压制下，`slow_prefuse` 在 `~1.0s < SustainedWindow(2s)` 内即把受限节点上的 2 路存量会话全部迁走（追赶仅 `165–175ms`），节点尚未满足 2s 持续超标即空载留在 `Healthy`，但因其高位 EWMA（`146–167ms`）远高于健康节点（`~20ms`），P2C+EWMA 依然在 Phase 2 健康容量内实现了 **`0/12 (0.0%)`** 新流误入。
  2. **超健康容量满载的二次逃生闭环**：在 `1200ms` 轮次中，前 10 路新流全部避开受限节点并填满 5 台健康节点（10/10）；第 11、12 路因无健康空槽按设计回退进入受限节点（而非直接拒流），立刻触发该节点进入 `slow_degraded`，并在健康节点一腾出空槽后由 `slow_drain` 与 `slow_prefuse` 再次救出（追赶 `114ms / 134ms`），最终 **22/22 零熔断**。

### E3：无注入 10 路含长静音 ≥30 分钟稳态误触发长跑（I3 & I2）

- **实验条件**：6×2 真实 Sherpa 集群，Target C（`p2c_ewma + enable_slow_migration`，与 E2/E4 相同阈值：`abs=120ms`, `ratio=2.0`, `sustained=2s`, `soft=24000B`, `hard=35200B`, `fence_interval=250ms`），无任何慢注入；10 路并发 × 10 轮 × **180s（跨 9 个 640KB 段）** 真实中文语音 + 5 种不同相位的 **30s–60s 长静音交错音频**，总计 **100 场长会话 / 300 流·分钟**。
- **踩坑记录（Run 1 归档保留在 `docs/experiments/results/m4-e3-soak-30m-2026-12-01`）**：
  - Run 1 完整跑满 `100/100` 场（`30.5 min`），`gateway.log` 显示全程 **0 次 `worker_health_transition`**，但在结束阶段脚本误向主 HTTP 端口请求 `/metrics`（实际需传 `-metrics-listen` 独立端口）触发 HTTP 404 异常退出，未落盘 `summary.json` 与 I2 探针结果。
  - **修复**：`p2c_m4_e3_soak.py` 接入独立 `-metrics-listen`、`/metrics` 抓取容错、`timeline_5s.jsonl` 流式追加与每 10 场 `progress.json` 检查点；先过 6s 冒烟验证再跑 Run 2。
- **Run 2 暴露真实缺口并驱动代码加固**（原始归档保留：`docs/experiments/results/m4-e3-soak-30m-r2-2026-12-01/summary.json`）：
  - **现象**：`30.45 分钟`（`1827.15s`），100/100 完成、0 熔断，`SlowDegraded` 误标 = **`0`**，I2 通过；但在 `t=365.7s–375.7s`（`23:32:40`）触发了 `1` 次 `slow_prefuse`（`I3: false_slow_migrations:1`）。
  - **根因定位**：逐帧核查 366 帧 `timeline_5s.json`，363/366 帧（99.2%）全集群 6 台 Worker EWMA 均 `< 40ms`；唯独在 `23:32:40` 本机 macOS 发生一次持续约 `1.5–1.8s` 的全机 6 进程同步停顿（6 台 EWMA 同步升至 `53.9–184.9ms`，单条 partial `max_ms=1862ms`）。同时复查 `TryAcquireSlowTarget` 发现其仅校验相对收益门槛 `target_ewma <= src_ewma * 0.6`，**未校验源节点本身是否跨过绝对慢阈值 `AbsThresholdMs (120ms)`**（当时源节点 `54956` 峰值仅 `114.7ms < 120ms`）。
  - **加固与无损回归**：
    1. 在 `internal/workerpool/adaptive.go` 的 `TryAcquireSlowTarget` 增加源节点绝对慢门槛 `srcEWMA >= p.cfg.AbsThresholdMs`，并新增单测 `TestTryAcquireSlowTargetRejectsSourceBelowAbsThreshold`；
    2. 对加固后的二进制回归真实 6×2 Sherpa **E2 重度降速（`3.0× + 210ms`）**：10/10 完成、0 熔断、2 次 `slow_prefuse` 分别追赶 `163ms / 194ms`、整体 P95 `27.29ms`，I1/I2/I4 全过，确认不削弱重度降速抢救能力。
- **Run 3 最终验收数据（加固代码 + `caffeinate -i` 防宿主机空闲停顿）**（归档：`docs/experiments/results/m4-e3-soak-30m-r3-2026-12-01/summary.json`）：
  - **运行规模**：实测墙钟 **`30.45 分钟`（`1827.13s`）**，**100/100 场完成（0 熔断）**，累计 **`58,500` 次真实 Decode**、**`27,840` 条 `audio_partial`**，6 台 Worker 准入高度均衡（`16/18/16/17/16/17`）。
  - **延迟表现**：整体 `audio_partial` **P50 `13.81ms` / P95 `24.37ms` / P99 `36.41ms`**（单场 P95 中位数 `22.19ms`、P95 `30.63ms`、最差单场 P95 仅 `35.27ms`，显著优于原基线 `~76ms`）。
  - **不变量 I3 & I2 全部严格通过**：**`SlowDegraded` 误标 = `0`**、**误慢迁移 = `0`**（即使期间 1 台 Worker 出现短暂尖刺 `110.68ms < 120ms` 亦被稳稳滤除）；结束时会话、重放缓冲、活跃名额、`catching_up` 全归零，6 路探针 6/6 完成，Prometheus `/metrics` 全部导出正常（关闭 Q1）。

---

## 全阶段核心实验结果总览（M0–M4 汇总）

| 验证维度 | 实验 | 核心对比与量化结论（均基于真实 6×2 int8 Zipformer Sherpa 集群） |
| --- | --- | --- |
| **新流避慢（A vs B vs D）** | E1a/b/c | `swrr` 慢节点准入 `16.7%–37.5%`，突发 P95/P99 `974.46 / 1877.87ms`；`p2c_ewma` 与 `fullscan_ewma` 均将慢节点准入降至 **`0.0%`**，突发 P95 降 **92.4%–93.2%**（`74.16 / 66.45ms`）、P99 降 **94.9%–96.1%**（`96.30 / 73.71ms`） |
| **存量慢迁移主对照（A vs B vs C）** | E2 中度 | 受影响 2 场 P95：`545.37ms (B) → 192.89ms (C)`（**-64.6%**），整体 P99 降 **67.9%**，其余 8 路健康流 P95 仅 `+2.07ms`，I1 77/77 条 100% 一致 |
| | E2 重度 | 熔断率：`10% (A/B 各 1 场 audio_backlog_exceeded) → 0% (C 10/10 存活)`；整体 P95 **`259.15ms → 34.75ms` (-86.6%)**，受影响 P95 **`1037.78ms → 254.54ms` (-75.5%)**，健康流仅 `+8.40ms`，I1/I2/I4/I6 全过 |
| **边界对抗与防风暴** | E4-①/②/③ | 全员 6 节点降速 **`0` 降级 `0` 慢迁移**；12/12 满载 **`0` 风暴**、优雅退回硬熔断且健康 10 路 P95 `22.73ms`；慢迁移启动 `29.3ms` 后目标 `kill -9` 在 3μs 释放许可并转方向 4 硬故障 **8/8 存活（I1 77/77 一致，I2 归零）** |
| **慢迁移闭环恢复** | E5 True/Fake | 真恢复排空后 **`11.21s`** 经 `HalfOpen` 单探针验证回 `Healthy` 接流；假恢复 `HalfOpen` 仅暴露 1 路并在 **`698ms`** 识破退避（`15s→30s`），且 `slow_drain` 将该探针流迁走自救，后续波 **`0`** 误入 |
| **真实 OS 级限速（零 sleep）** | E6 (`taskpolicy -b`) | 健康容量内：Baseline A 4/22 熔断（18.2%）、整体 P99 `1427.54ms`；Target C **22/22 零熔断**、Phase 2 慢节点准入 **`0/12`**、整体 P99 **`39.57ms` (-97.2%)**，I1/I2/I4 全过 |
| **稳态长静音长跑** | E3 (30.45 min, Run 3) | 100/100 场 180s 跨 9 段长会话（`58,500` 次 Decode、多段 30–60s 静音），P50/P95/P99 **`13.81 / 24.37 / 36.41ms`**，**`SlowDegraded = 0`、`slow_migration = 0`**，**I3 & I2 严格全过**（同时保留 Run 1/Run 2 原始记录与加固闭环） |
