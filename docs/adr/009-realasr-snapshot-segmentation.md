# ADR-009：独立 CGO 模块接入真实 Sherpa ASR，采用快照替换与固定分段流重建

- 状态：Accepted
- 记录日期：2026-12-17
- 覆盖阶段或子系统：第七阶段真实 ASR 接入与长对话分段（2026-10-25 至 2026-10-27）
- 依据性质：回溯整理，依据同期记录 [真实 ASR 契约评审](../worklog/2026-10-25-real-asr-worker-contract.md)、[长对话分段设计](../worklog/2026-10-27-long-dialogue-segmentation-design.md) 与 [第七阶段总结](../worklog/2026-10-27-stage-seven-summary.md)。
- 关联：扩展 [ADR-001](001-streaming-boundary.md)，替代真实 ASR 路径上的 [ADR-005](005-processed-audio-budget.md)

## 问题与约束

主仓库是纯 Go 无 CGO 构建；真实离线流式 ASR 依赖 macOS/cgo 原生库 `sherpa-onnx-go-macos`。同时，真实流式识别引擎有两个与 Mock 本质不同的行为特征：
1. 在线识别返回的是当前段的完整可修订快照，而非增量 token，且原生 API 不暴露精确到字节的 `AudioProgress`；
2. 单个 `OnlineStream` 持续运行数十分钟会导致内存与解码状态增长、延迟漂移。

## 可选方案与依据

1. **直接在根 `go.mod` 引入 `sherpa-onnx` CGO 依赖**：会污染纯 Go 开发/CI/Linux 构建链路，使 Gateway 与客户端也绑定本地原生库。
2. **独立 `workers/sherpa` Go module + 固定分段流重建 + 快照替换映射（采用）**：
   - 将纯 Go 协议与状态机留在 `internal/realasr/`，仅把 CGO 绑定收敛到独立子模块 `workers/sherpa/`（通过 `replace` 引用主模块）；
   - 按固定 PCM 字节数（如 20s = 640,000B）切分段，每段结束先提交尾部 padding、排空并定稿，随后释放旧 `OnlineStream`、在复用的 `OnlineRecognizer` 上新建下一段流；
   - 显式声明 `progress_available=false`，并通过可选 `ResultInputAnchor` 记录每条结果对应的输入字节位置与生成阶段，支持端到端响应延迟测量。

## 决策与契约

- **模块边界**：根模块不引入 CGO；`workers/sherpa/` 独立构建与测试（`make test-sherpa`）。
- **快照与分段语义**：`internal/realasr/snapshot.go` 负责 UTF-8 校验、文本字节上限（4,096B）、partial 去重与单段定稿；固定分段下每段拥有独立递增 `segment_id`，天然形成无跨段隐藏状态的重放检查点。
- **非阻塞整场准入**：`realasr.Worker` 超额时立即返回 gRPC `ResourceExhausted`，不无限排队阻塞调用方。
- **实现入口**：`internal/realasr/worker.go`、`worker_segmented.go`、`snapshot.go`、`workers/sherpa/internal/native/`。

## 事实、假设与代价

**已验证事实：** 120s / 600s 固定分段真实 Sherpa 长对话验证通过（[120s 结果](../worklog/2026-10-27-segmented-120s-results.md)、[600s 结果](../worklog/2026-10-27-segmented-600s-results.md)）；`ResultInputAnchor` 端到端延迟链路与 `workers/sherpa` 默认单测通过。

**架构假设：** 固定 20s 分段配合 300ms 前置 / 600ms 尾部静音 padding 对临床对话词错率退化在可接受范围内。

**当前约束与代价：** 固定字节切分不感知语义/VAD 停顿，可能切在词语中间；由于无 `AudioProgress`，非 Failover 模式下无法启用旧 `max-pending-audio-bytes` 字节级背压。

## 重新评估条件

当引入 VAD 静音边界切分、迁移至 Linux/GPU 原生推理后端，或需要低延迟跨段上下文拼接时，需重新评估分段边界与原生封装模块。
