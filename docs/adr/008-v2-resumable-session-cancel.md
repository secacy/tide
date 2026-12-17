# ADR-008：WebSocket v2 可恢复逻辑会话、显式取消与运行期失败通知

- 状态：Accepted
- 记录日期：2026-12-17
- 覆盖阶段或子系统：第六阶段（2026-10-04 至 2026-10-14）、显式取消（2026-11-28）、运行期失败通知（2026-11-30）
- 依据性质：回溯整理，依据同期工程记录 [客户端恢复契约](../worklog/2026-10-08-client-v2-resume.md)、[第六阶段总结](../worklog/2026-10-14-stage-six-summary.md)、[显式取消设计](../worklog/2026-11-28-explicit-cancel-design.md) 与 [运行期失败通知](../worklog/2026-11-30-runtime-failure-notification.md)。
- 关联：扩展并部分替代 [ADR-001](001-streaming-boundary.md)、[ADR-002](002-session-lifecycle.md)、[ADR-003](003-session-admission.md)、[ADR-004](004-operation-deadlines.md)

## 问题与约束

长时临床对话持续数十分钟，移动或办公网络偶发短暂断线。v1 协议把连接等同于会话，断线即立即销毁上游流并丢失识别进度；同时，客户端需要明确区分“正常结束输入（`end`）”“用户主动放弃（`cancel`）”与“服务端运行期故障（`failed`）”，避免盲目重连或泄漏服务端保留名额。

## 可选方案与依据

1. **客户端断线后自动重开新会话并拼接文本**：实现简单，但上下文和音频边界丢失，模型重冷启动导致文本断层与重复计费。
2. **引入独立逻辑会话、连接代次与双端有界重放（采用）**：Gateway 在有界 `ResumeWindow` 内保留会话与下游流，客户端通过字节偏移补发音频、通过序号去重结果；显式 `cancel` 立即不可恢复终止并释放名额，运行期不可恢复故障经唯一 `resultWriter` 发送 `failed` 后关闭。

## 决策与契约

- **逻辑会话与代次隔离**：`start` 在 `sessionRegistry` 登记唯一 `sessionId`（`generation=1`），`resume` 携带 `sessionId` 与 `lastResultSeq` 触发 `generation++` 并抢占关闭旧连接。独立 `entryGate` 限制并发握手数（`-v2-max-handshakes`），逻辑会话（含断线保留期）计入总 `MaxSessions`。
- **双端有界确认与重放**：
  - 上行音频二进制帧携带 8 字节大端 `offset`，Gateway 校验连续性并回 `audio_ack`（接纳确认，非模型处理完成）；客户端按有界重放缓冲补发未确认块。
  - 下行结果携带单调 `seq`，Gateway 在 `resultBuffer` 保留未确认结果直至收到 `result_ack`。
  - 正常收尾需经 `end(finalOffset)` → `completed(finalOffset, lastSeq)` → `completed_ack` 闭环确认。
- **显式取消与运行期失败**：
  - `cancel` 校验当前 `generation` 后不可恢复终止会话，并在有界时间内尽量写回 `cancelled(generation)`，同时异步取消下游 RPC（`cancelled` 不等同于远端模型名额已归还）。
  - 运行期不可恢复故障由唯一 `resultWriter` 写回 `failed(code, message)`，客户端收到后不得触发自动恢复。
- **v1 下线**：v2 成为 Gateway 唯一对外 WebSocket 入口（`/v2/asr`，默认启用）；旧 v1 路径已移除。
- **实现入口**：`internal/wsprotocol/`、`internal/gateway/handler_v2.go`、`session_control.go`、`session_registry.go`、`entry_gate.go`、`internal/wsclient/client_v2*.go`。

## 事实、假设与代价

**已验证事实：** 10 分钟 6 轮断线滑动窗口预算对照（完成率 0/2 → 2/2，每场 19.2MB / 6,001 条结果，见 [预算策略对照](../worklog/2026-10-14-recovery-budget-comparison-results.md)）；显式取消在 1 小时恢复窗口下主动归零（[显式取消设计](../worklog/2026-11-28-explicit-cancel-design.md)）；运行期失败通知与真实 WS/TCP 分类通过全量 race（[运行期失败通知](../worklog/2026-11-30-runtime-failure-notification.md)）。

**架构假设：** 断线发生在客户端到 Gateway 之间且持续时间短于 `ResumeWindow` 与重放缓冲预算；Gateway 进程本身存活。

**当前约束与代价：** 无法跨 Gateway 实例恢复；断线保留期继续占用 `MaxSessions` 与 Worker 租约，需配合有限恢复预算与滑动窗口防止群体重连风暴。

## 重新评估条件

当需要支持跨 Gateway 进程热切换、或需要将未确认结果持久化到外部存储时，需重新评估会话状态驻留位置与注册表边界。
