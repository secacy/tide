# 架构决策索引

核对日期：2026-12-17。当前架构全景见 [ARCHITECTURE.md](../ARCHITECTURE.md)。本索引覆盖第一至第九阶段（含真实 ASR、分段故障转移、自适应慢节点治理与高并发运行时调优）共十三项核心架构决策。

## 决策列表

| 编号 | 决策 | 状态 | 主要依据与演进关系 |
| --- | --- | --- | --- |
| [ADR-001](001-streaming-boundary.md) | 双向流接口分离 Gateway 与 Worker | Accepted（已扩展） | 第一二阶段回溯；连接/流关系已由 ADR-008 与 ADR-011 扩展 |
| [ADR-002](002-session-lifecycle.md) | 协调者统一判定会话结束并清理 | Accepted（已扩展） | 第三四阶段回溯；断开保留、显式取消与失败通知已由 ADR-008 扩展 |
| [ADR-003](003-session-admission.md) | 按未完成清理的会话数控制单实例准入 | Accepted（已扩展） | 第三四阶段记录；握手门控、会话注册表与 Worker Lease 已由 ADR-008 / ADR-012 扩展 |
| [ADR-004](004-operation-deadlines.md) | 按操作和阶段约束等待 | Accepted（已扩展） | 第三四阶段记录；v2/Failover 新期限由 ADR-008 / ADR-011 扩展 |
| [ADR-005](005-processed-audio-budget.md) | 累计处理确认、未确认音频预算及超限终止 | Accepted（仅限 Mock 非 Failover） | 第四五阶段记录；真实 ASR 与 Failover 路径由 ADR-009 / ADR-012 替代 |
| [ADR-006](006-mock-shared-capacity.md) | 跨流共享名额的 Mock 容量模型 | Accepted（仅限 Mock 非 Replay） | 第五阶段实验底座；真实多流与 Mock Replay 见 ADR-010 / ADR-013 |
| [ADR-007](007-session-worker-selection.md) | 会话级后端绑定与可切换轮询/静态加权 | Partially Superseded | 第五阶段记录；Failover 与自适应路由已由 ADR-011 / ADR-012 替代 |
| [ADR-008](008-v2-resumable-session-cancel.md) | WebSocket v2 可恢复逻辑会话、显式取消与运行期失败通知 | Accepted | 第六阶段（2026-10）、显式取消（11-28）与失败通知（11-30）同期记录 |
| [ADR-009](009-realasr-snapshot-segmentation.md) | 独立 CGO 模块接入真实 Sherpa ASR，采用快照替换与固定分段流重建 | Accepted | 第七阶段（2026-10-25~27）真实模型适配与 120s/600s 分段验证 |
| [ADR-010](010-shared-serial-executor.md) | 共享模型单写者串行多流执行器（否决多成员批解码与 Accept+Ready 融合） | Accepted | 2026-11 共享执行器、ABBA 融合对照、批解码探针与 6×2 整机容量基线 |
| [ADR-011](011-segmented-worker-failover.md) | 分段 Worker 故障转移与基于水位的非确定性重放去重 | Accepted | 2026-11-29~12-01 故障迁移可靠性评估与 2026-12-17 水位去重重构 |
| [ADR-012](012-adaptive-routing-slow-migration.md) | 基于 Peak-EWMA 的 P2C 自适应调度、三态健康状态机与两级主动慢节点迁移 | Accepted | 2026-12-01 规格与真实 6×2 Sherpa 集群 E1–E6（含 OS 限速与 30m soak） |
| [ADR-013](013-gateway-high-concurrency-runtime.md) | Gateway 高并发运行期并发与内存分配契约（否决 `GOGC=200`） | Accepted | 2026-12-02~03 Mock Replay 压测、pprof 归因、1,250 路容量与 95k 会话 soak |

## 记录规则

- `Accepted` 表示当前采用；验证程度与边界在正文单独说明，不把有限实验条件外推为无条件生产容量承诺。
- 原始历史决策保留不变；当新决策扩展或替代旧决策时，在状态与头部演进注记中双向链接，不篡改原实验记录。
- 新增 ADR 使用 [模板](TEMPLATE.md)，正文按“问题与约束、可选方案与依据、决策与契约、事实/假设/代价、重新评估条件”组织。
- 文档分工：
  - [ARCHITECTURE.md](../ARCHITECTURE.md)：当前系统全景与核心不变量（单一真相源）；
  - `docs/adr/`：长期有效的重要架构选择、被否决方案与取舍依据；
  - `docs/worklog/`：逐轮设计、实现、问题修正与验收过程记录；
  - `docs/experiments/`：固定实验条件、原始数据与统计分析报告。
