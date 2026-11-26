# M2：有界命令代理与解码轮转

2026-11-23。承接[多流评审](2026-11-23-shared-model-multistream-review.md)和工作区 M1。本轮实现可调用的通用执行器，包含 Engine/分段代理、单场单命令、在途 float32 预算、Decode+Result 事务及调度观察。暂不接原生共享适配、Worker N 名额或 CLI，不产生性能容量数据。M1 原有待审代码保持工作区状态，不通过本轮提交混入。

复用 Engine 接口比新写一套 RPC 收尾状态机改动更小。Decode 代理在 owner 中执行一次 Decode 并立即获取有界快照，随后 Result 消费独立 Go 字符串缓存，避免为了取已生成文本再次排在其他流的 Decode 后面。缓存使用一次，Accept/Decode/Finish/换段/取消或 Close 使它失效；尾部额外 Result 仍取当前真实快照。其他方法逐命令轮转，整个 drain 不独占 owner。

每场一个待执行/在途命令，不为每步启动 goroutine。受理前在同锁内检查槽、状态、单块和全局载荷预算，复制最多 MaxChunkSamples 的 float32 数据再发布。执行中的数据保持记账，取消不能让调用方提前返回并复用原切片。owner 完成调用后清引用和预算再发唯一回复，Close 始终等待实际释放。未受理的非法输入或满预算不污染其他会话；未知后端错误按共享故障处理。

每次从上次位置之后扫描，选择一个建流、普通命令或退休动作，不持调度锁调用后端。Decode 只执行一步，事务中途取消后不再调用 Result。单场上下文取消不使其他流失效；显式共享故障即使与取消同时出现仍通知 Failed。停止接纳后继续服务已接纳场，最终先关闭流，再关闭模型。

可选观察器只由 owner 在锁外调用，记录会话/命令 ID、命令种类、入队/开始/结束、失败和跳过执行。它须快速、有界且不能同步重入 Open/Close/Wait 或 Engine 方法。未启用时不额外读取调度时钟。缓存命中不生成新的排队样本。快照统计明确区分逻辑槽、普通排队命令、运行命令及载荷字节，不声称它们等于 RSS 或模型已处理音频。

验证使用可控模型、事件屏障和 synctest，覆盖交错多流、按各流输入核对独立文本、Decode/Result 连续执行、一次性缓存与失效、Ready 前置条件、分段边界、取消队列/执行中命令、阻塞释放、共享故障、观察器时序、预算复用与已排队冷流不被热流持续越过。已有 M1 生命周期检查继续回归。普通方法要求串行使用，重复/并发 Close 可用；意外重入普通方法明确拒绝。

## 实现与验收

已新增 executor_commands.go、executor_engine.go 及对应测试，扩展现有 owner/会话槽并公开 Executor.Open。Executor.Snapshot 提供本地命令/载荷观测，Observe 记录唯一调度结果。所有后端调用仍只在 owner 中执行，初始化、换段和 Close 不转移到 RPC goroutine。

Decode+Result 事务的测试在 B 流原生 Decode 阻塞时读取 A 的缓存，确认 A 无需等待 B；第二次 Result 则需重新排队。测试同时核对 Decode A 后立即 Result A，再开始 Decode B。缓存对 Accept、Finish、换段与取消失效；上下文取消后的缓存不会继续交付，Close 清除本地缓存引用。

在途 Accept 测试核对副本独立、预算耗尽立即失败、取消后仍等实际调用返回；排队取消核对不会调用后端，并在实际 stream Close 返回后才交回撤销结果。换段取消额外核对晚到 stream 的同步回滚：StartSegment 不能在它仍关闭中时就返回失败。共享故障与同时取消的错误身份均保留，Failed 先于可能阻塞的关闭发布。

已有分段 Worker 使用 e.Open 工厂的可控组合测试通过，两个片段正常 final 及 SEGMENT_END/INPUT_END 锚点保持。它证明现有同步接口和收尾流程可复用，不代表生产 Worker 已允许多 RPC 或已接真实共享模型。公平性测试预先排队两个冷流，再让热流连续提交，核对轮询不让热流持续越过已排队者；无毫秒级时延保证。

验证命令通过：

```sh
GOCACHE=/private/tmp/tide-observability-gocache GOPROXY=off go test -race ./internal/realasr -count=1 -timeout=120s
GOCACHE=/private/tmp/tide-observability-gocache GOPROXY=off go vet ./internal/realasr
# 在 workers/sherpa 目录
GOCACHE=/private/tmp/tide-observability-gocache GOPROXY=off go test -race ./... -count=1 -timeout=120s
GOCACHE=/private/tmp/tide-observability-gocache GOPROXY=off go vet ./...
```

独立模块完整回归未启用显式真实模型实验，未产生新的推理、排队或容量数字。M1 与 M2 核心修改均继续留在工作区待审，未暂存/提交，其他既有未提交工作未混入。旧设计的轮转说明已同步更新，避免指导仍要求将 Decode 与 Result 分两次排队。

下一能力是 native SharedModel 适配与 Worker/CLI 显式共享模式，需成组处理 N 名额、终态错误映射、故障取消网络、分段、停服与真实多 RPC 组合验证。当前 Worker 默认单名额保持原状，Gateway 恢复及容量配置也尚未改动。

2026-11-23 后续：上述 native/Worker/CLI 接入已完成，真实双流、分段、断线续传与资源归还的验证见 [M3 记录](2026-11-23-shared-worker-integration.md)。本节之前的“尚未接入”描述对应 M2 交付时点；容量对照仍待运行，待审代码继续不提交。
