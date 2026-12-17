# ADR-010：共享模型单写者串行多流执行器（并否决多成员批解码与 Accept+Ready 融合）

- 状态：Accepted
- 记录日期：2026-12-17
- 覆盖阶段或子系统：共享模型多流执行器与整机容量基线（2026-11-09 至 2026-11-28）
- 依据性质：回溯整理，依据同期设计、实现与实验记录 [共享多流评审](../worklog/2026-11-23-shared-model-multistream-review.md)、[执行器命令设计](../worklog/2026-11-23-executor-commands.md)、[Accept+Ready 融合对照](../worklog/2026-11-26-accept-ready-fusion-comparison.md)、[批解码探针设计](../worklog/2026-11-28-batch-decode-probe-design.md) 与 [多流阶段收口](../worklog/2026-11-28-multistream-closeout-next-review.md)。
- 关联：扩展 [ADR-009](009-realasr-snapshot-segmentation.md)，在真实多流路径上替代 [ADR-006](006-mock-shared-capacity.md)

## 问题与约束

单进程每会话加载一个原生模型（`per-session`）会导致内存和冷启动开销随并发线性放大；直接跨 goroutine 并发操作同一个 `sherpa-onnx` 识别器或流指针存在 CGO 线程安全与释放竞态风险。需要在一个进程内安全复用单个已加载模型承载多路流，并给出有界内存与可预测延迟。

## 可选方案与依据

1. **多 goroutine 加细粒度锁直调原生 API**：原生流关闭/取消时极易与在途 `Decode`/`Accept` 冲突，难以保证取消后确定性释放。
2. **多成员批解码（`DecodeStreams` batch>1）**：2026-11-28 隔离探针（[batch-decode-isolation](../experiments/results/batch-decode-isolation-2026-11-28/README.md)）证明 `batch=1` 与串行逐步等价，但多成员混合 batch 会引入可复现的识别文本差异；在严格输出一致性门槛下予以否决。
3. **Accept+Ready 事务融合（`FuseAcceptReady`）**：2026-11-26 ABBA 实测（[融合对照](../worklog/2026-11-26-accept-ready-fusion-comparison.md)）未观察到稳定 P95 延迟收益，反而增加本地状态机复杂度，已从生产热路径移除。
4. **单写者串行多流 `Executor` + 轮转调度 + 有界 float32 预算（采用）**：由唯一 owner goroutine 串行执行所有 CGO 调用，每场至多 1 条在途普通命令，按槽位公平轮转，所有在途样本载荷受 `MaxRetainedSampleBytes` 约束。

## 决策与契约

- **严格单写者所有权**：所有 `SharedModel` / `OnlineStream` 的打开、输入、解码、取结果、换段与关闭仅由 `Executor` 唯一 owner goroutine 执行；会话退休后须等该流实际释放完毕再归还槽位，全部流释放后才销毁模型。
- **有界载荷与公平轮转**：单块不超过 `MaxChunkSamples`（1,600 float32 = 3,200B PCM），全局在途样本字节不超过 `MaxRetainedSampleBytes`（默认 `N * 6400`），避免慢流积压撑爆内存。
- **进程拓扑选择**：多进程横向扩展（如 6 进程 × 2 流）而非单进程堆满线程，以隔离 CPU 竞争与原生故障域。
- **实现入口**：`internal/realasr/executor.go`、`executor_session.go`、`executor_commands.go`、`executor_engine.go`、`workers/sherpa/cmd/asr-worker/shared_setup.go`。

## 事实、假设与代价

**已验证事实：** 6 进程 × 2 流（12 路）6 分钟固定负载通过整机容量基线，普通 partial P95/P99 = 76.04 / 81.34 ms，Worker RSS 峰值 2.51 GiB（[整机容量基线](../experiments/results/host-capacity-baseline-2026-11-28/README.md)）；`Executor` 并发取消、故障传播与预算测试通过全量 race。

**架构假设：** 单进程内多流共享模型时，单线程串行执行原生命令配合多进程部署足以满足当前 CPU 宿主机吞吐目标。

**当前约束与代价：** 单进程内 `Decode` 串行排队，单实例 `max-sessions` 过高会放大队头阻塞；`Cancel` 无法打断单次同步 CGO 调用，只能阻止下一条命令提交并在返回后立即退休释放。

## 重新评估条件

当迁移至 GPU 推理或允许放宽批解码文本一致性门槛（接受多成员 batch 输出差异）时，可重新评估批处理执行器。
