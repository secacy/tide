# 重放去重改造：进度水位抑制 + 段级 final 幂等

2026-12-17。移除故障迁移与慢节点迁出热路径上对“推理比特级确定性”的强绑定，改为基于 `partial` 进度水位抑制与 `final` 段级幂等的去重模型。

## 背景与问题

此前 `replayHistory` 维护 `(segment, revision) → (sha256(text), end_offset, origin, is_final)` 修订账本，并在结果到达、`FenceAck` 与 `EOF` 处要求新 Worker 逐条复现历史修订，存在三类问题：

1. **保护对象错配**：回放起点为当前未定稿段开头，命中账本的绝大多数是临时 `partial`；v2 协议对 `partial` 本身为按 `segment_id` 整段覆盖语义，轻微文本差异并不会导致终稿错字或重复段落，但原实现直接返回 `ErrReplayMismatch` 终结整场会话（包括健康会话触发慢节点主动迁出的场景）。
2. **绑定比特级确定性**：跨流 batching（已有隔离探针实测同批伙伴变化即可引发文本差异）、GPU 推理、intra-op 线程数变化及异构 CPU 指令集（如 AVX-512 与 AVX2）都会打破比特级一致，进而阻塞后续推理演进。
3. **额外状态与预算复杂度**：每会话需保留最多 2048 条 SHA-256 修订账本与 `MaxRevisions` 预算校验，把“离线测试抓切块/游标 Bug 的严格断言”混入了“生产热路径失败条件”。

## 方案对比与取舍

### 1. 去重模型对比

| 方案 | 做法 | 放弃/采用原因与取舍 |
| --- | --- | --- |
| 原方案：严格修订账本 | 校验 `(segment, revision)` 文本 SHA-256 与条数覆盖，不一致即 `ErrReplayMismatch` | **放弃**。把可用性绑定在比特级确定性上；为临时 `partial` 差异杀掉整场问诊，且阻塞跨流 batching、GPU 与异构集群 |
| 放行重发 `partial` | `partial` 不做过滤直接重发覆盖，`final` 按 `segment_id` 幂等 | **放弃**。重放期会从段首 0s 重新下发旧 `partial`，导致屏幕文字明显“倒带”闪烁，并浪费结果 `seq` 与下行缓冲 |
| **进度水位 + 段级幂等（采用）** | 迁移时冻结 `replayWatermark`，抑制 `<= 水位` 的重放 `partial`；`final` 按 `segment_id` 幂等 | **采用**。既解耦推理确定性、兼容异构与 batching，又避免重放倒带与缓冲膨胀；零 proto / Worker 改动 |

### 2. 关键取舍与代价

- **同偏移边界取 `<=` 而非 `<`**：单块音频可能多步 Decode 产出同偏移多条 `partial`。取 `<=` 保证已上屏文字绝不倒退回前一步；代价是若故障恰好发生在同块第 1/2 步之间，第 2 步会顺延到下一块音频（~100ms）或 `final` 刷新，可接受。
- **线上容错与离线断言拆层**：线上放弃对文本微差的 fail-fast，换取可用性与推理扩展性；切块错位/游标 Bug 等回归风险改由“单 attempt 结构校验 + 离线同构确定性探针”拦截。
- **收尾重放异文本 `final` 坚持“先提交者胜”**：若末段 `final` 已落盘交付客户端、仅在等 `EOF` 前故障，重放出的新 `final` 即使文字略有差异也直接丢弃，避免回改已定稿文本；同时保留对完整 `h.end` 与正常 `EOF` 的终态校验。
- **追赶合块暂不混入**：解除原块切分强依赖后，小帧客户端理论上可在追赶期合块到 `MaxChunkBytes` 提速，但大块可能影响同节点健康流公平性，留作后续独立 A/B 实验，不与本次去重契约改造耦合。

## 方案设计与边界细节

以三个标量替代修订账本，零 proto 改动、零 Worker 改动，改动收敛在 Gateway 迁移流层：

- `committedFinalSeg`：已落盘并提交定稿的最大段号，负责 `final` 段级幂等。
- `deliveredEnd`：逻辑会话已交付结果的最大音频偏移。
- `replayWatermark`：迁移切换时冻结的 `partial` 抑制水位。

### 关键不变量与边界决策

1. **水位冻结时机**：在 `start(lease)` 启动替代 attempt（`number > 1`）时执行 `onFailover()`，按 `max(replayWatermark, deliveredEnd)` 单调冻结。此时故障前 `pending` 结果已通过 `deferredFailure` 机制完成提交，同时统一覆盖故障迁移与慢节点主动迁出两条路径，连续多次故障也不会回退水位。
2. **`partial` 与 `final` 严格正交**：
   - `final` 仅按段号判定：`seg <= committedFinalSeg` 静默抑制（不比对文本、不重复分配 `seq`），`seg == committedFinalSeg + 1` 正常放行（不受 `replayWatermark` 拦截，避免故障前同偏移已交付 `partial` 时误吞末段 `final`），跳段则报 `ErrReplayMismatch`。
   - `partial` 按 `seg <= committedFinalSeg || end_offset <= replayWatermark` 抑制，防止重放期屏幕从当前进度“倒带回段首”；新音频块（`end_offset > replayWatermark`）及其同偏移多步解码 `partial` 全部正常放行。
3. **收尾 `EOF` 完整性**：`end` 后若末段 `final` 已提交但 `EOF` 丢失，重放末段产出的 `final` 会被幂等抑制，同时照常更新当前 attempt 的 `seenSeg / seenEnd / seenFinal`；收到正常 `EOF` 时仍校验覆盖完整 `h.end` 与末段定稿，防提前截断。
4. **单 attempt 结构校验保留**：同一条物理 gRPC 流内部继续校验 `segment` 连续、段内 `revision == seenRevision + 1`、`end_offset` 单调不减及 `final` 边界对齐，保留 `ErrReplayMismatch → V2FailureReplayMismatch` 分类以拦截真实协议/结构损坏；仅解除跨 attempt 文本与条数耦合。
5. **追赶合块暂缓**：本次聚焦去重契约解耦，不顺带修改重放切块大小；面向小帧客户端的追赶合块（上限不超过 `MaxChunkBytes`）留作后续独立 A/B 评估。

## 代码改动

- `internal/gateway/replay_history.go`：移除 `ledger` 哈希账本与 `replayKey/replaySignature`，新增 `replayMeta`、`onFailover`、`validate`、`shouldSuppress` 与标量版 `commit`。
- `internal/gateway/failover_stream.go`：替代 attempt 启动时冻结水位；移除 `FenceAck` 与 `EOF` 对历史 `ledger` 的覆盖检查，改为段级终态完整性校验与 `shouldSuppress` 分流。
- `internal/gateway/failover_config.go`：移除不再使用的 `MaxRevisions` 字段及校验，收敛 `ErrReplayMismatch` 语义为结构不一致。
- `internal/gateway/failover_test.go`、`internal/gateway/failover_failure_network_test.go`：更新结构违规夹具（由改文本改为跳 `revision`），补充 6 组非确定性重放与边界测试：
  - `TestFailoverToleratesNonDeterministicReplayAndSuppressesWatermark`（异文本 + 多步同偏移 `partial` + 水位防倒带）
  - `TestFailoverRejectsStructuralReplayMismatch`（单 attempt 结构违规仍报 `ErrReplayMismatch`）
  - `TestFailoverEndAfterPartialAtEndOffsetStillDeliversFinal`（同偏移 `partial` 冻结后不吞 `final`）
  - `TestFailoverAfterInputEndSuppressesDifferentFinalAndCompletes`（收尾重放异文本 `final` 幂等完成）
  - `TestFailoverConsecutiveFailoversPreserveMonotonicWatermark`（未追平时连续二次故障保持水位单调）
  - `TestFailoverNonDeterministicReplayOverWebSocketTCP`（真实 WS/TCP 端到端非确定性迁移恢复与资源归零）

## 验证结果

- 定向竞态回归：`go test -race -count=1 -run "TestFailover|TestReplay|TestSlowMigration|TestV2ClientClassifiesGatewayFailure" ./internal/gateway` 通过（4.72s）。
- 根模块 `go vet ./...` 与核心包全量 `-race` 回归（`internal/gateway` 98.46s、`internal/wsclient`、`internal/wsprotocol`、`internal/workerpool`、`internal/realasr`、`cmd/gateway`）全部通过。
- 其余包全量 `-race` 回归（`internal/audio`、`internal/mockasr`、`internal/loadgen`、`internal/streamtrace`、`proto/tide/asr/v1`、`cmd/asr-worker`、`cmd/loadgen`、`cmd/v2-loadgen`、`cmd/gateway-sampler`、`cmd/worker-sampler`）全部通过。
- 独立原生模块：`cd workers/sherpa && go vet ./... && go test -race -count=1 ./...` 全部通过。
