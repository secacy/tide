# ADR-013：Gateway 高并发运行期并发与内存分配契约（并否决 GOGC=200）

- 状态：Accepted
- 记录日期：2026-12-17
- 覆盖阶段或子系统：Gateway 高并发容量压测与 Go 运行时调优（2026-12-02 至 2026-12-03）
- 依据性质：回溯整理，依据同期规格与实测记录 [Gateway 容量规格](../worklog/2026-12-02-gateway-capacity-runtime-spec.md) 与 [Gateway 容量与运行时调优日志](../worklog/2026-12-02-gateway-capacity-runtime-log.md)。
- 关联：扩展 [ADR-006](006-mock-shared-capacity.md)、[ADR-008](008-v2-resumable-session-cancel.md)、[ADR-011](011-segmented-worker-failover.md)

## 问题与约束

在真实 Sherpa 集群下，宿主机瓶颈在模型推理（12 路），难以暴露 Gateway 自身在千级并发下的锁争抢、内存分配与泄漏问题。引入高并发 Mock Replay 压测后，750 路并发下 pprof 暴露出两大核心瓶颈：
1. `failoverStream.run` 与 `runCoordinator` 在高频 `select` 中反复监听无就绪事件或全局通道，引发 `runtime.selectgo` mutex 锁风暴；
2. 每连接 WebSocket 音频读路径每次都重新分配并复制 PCM 切片，造成高 Alloc Rate 与频繁 GC。

## 可选方案与依据

1. **直接调大 `GOGC=200` 换取更低 GC 频率（已否决）**：2026-12-03 实测（Opt-4）显示 `GOGC=200` 虽降低 GC 次数，但推高堆峰值与长尾 STW/延迟，无净收益，予以否决并保持默认 `GOGC=100`。
2. **引入 `sync.Pool` 复用音频字节缓冲（已否决）**：PCM 切片在 Gateway 内跨 actor（`connectionReader` → `audioInputBuffer` → `replayHistory` → gRPC `Send`）共享，生命周期异步交错，`sync.Pool` 归还时机极易引入数据竞争或悬垂覆盖。
3. **按需 channel 订阅 + 派生会话上下文 + 单连接读缓冲复用与不可变共享切片 + HTTP/2 窗口调优（采用）**：
   - 将只在特定阶段触发的 channel 置 `nil` 按需订阅，消除 `selectgo` 锁争抢；
   - 每会话从 `g.ctx` 派生独立 `context.WithCancelCause`，避免成千上万 goroutine 争抢同一个根 context mutex；
   - `connectionReader` 复用单连接读缓冲，并将单块有效 PCM 一次性拷贝为**不可变共享切片**供输入缓冲与重放历史零拷贝共享；
   - 配合 HTTP/2 单流 1MiB / 单连接 8MiB 窗口调优，单 TCP 连接即可支撑千级流而无需多连接池化。

## 决策与契约

- **热路径并发契约**：高频 actor 循环不得无条件把低频全局 broadcast channel 挂在 `select` 中；每会话取消域与根上下文解耦。
- **零二次拷贝与不可变切片契约**：从 WebSocket 解帧后的音频切片在进入 `sessionWorker.offerAudioAt` 后视为只读不可变，禁止任何下游修改其底层字节。
- **压测与零泄漏验收基础设施**：`internal/mockasr/replay.go` 提供 Mock Replay 模式；Gateway 提供 `/debug/runtime`、pprof 及显式开关门控的 `POST /debug/gc`（`-enable-debug-gc`）用于排空后 I5 零泄漏核验。
- **实现入口**：`internal/gateway/connection_reader.go`、`session_worker.go`、`failover_stream.go`、`internal/mockasr/replay.go`、`cmd/gateway/runtime_debug.go`。

## 事实、假设与代价

**已验证事实：** 优化后 `selectgo` 锁争抢下降 94.2%~96.5%，WebSocket 音频分配下降 56.3%；Mock Replay 稳态容量从 750 路提升至 **1,250 路**（放宽部分指标 I1–I4 达 **1,750 路**），并通过 15 分钟 **95,688 会话**（含取消与重连）零泄漏 soak（[调优日志](../worklog/2026-12-02-gateway-capacity-runtime-log.md)）。

**架构假设：** 音频块大小有界（3,200B/100ms），且业务层与重放历史严格遵守切片只读约定。

**当前约束与代价：** Mock Replay 模式与 `realasr` Replay 仍各自维护帧校验逻辑（后续在重构切片 C4 对齐）；`connectionReader` 缓冲复用依赖具体 `*websocket.Conn` 类型。

## 重新评估条件

当单 Gateway 实例并发目标超过 2,000+ 路、或需要跨连接零拷贝直通发送时，需重新评估单会话多 goroutine（Failover 下每会话 10 协程）模型与共享调度器锁粒度。
