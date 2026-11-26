# 真实 ASR 串行多流执行器：所有权、调度与实现指导

日期：2026-11-09。代码参照 `931ae7a`。2026-11-23 更新：**M1 生命周期与 M2 命令代理均已在工作区实现并通过组件检查，保持未提交待审；原生共享适配、Worker 多流接入和容量实验尚未完成。** 前置证据见[多流可行性评审](2026-11-09-real-asr-multistream-feasibility.md)，后续实现见 [M1 记录](2026-11-09-real-asr-executor-lifecycle.md)及 [M2 记录](2026-11-23-executor-commands.md)。

## 能力目标与当前范围

本轮目标是在固定资源预算下，提高满足等待要求的真实 ASR 持续会话承载能力。本步将候选架构具体化：常驻模型由一个执行者管理，RPC 保持独立 stream，通过同步代理提交原生操作。先建立安全的轮转基线，再评估容量和策略。

当前已有：固定 SDK 多流串行交错、调用间取消和替代流的有限一致性依据。尚缺：执行器、生产原生适配、Worker 并发接入、网络组合验收和实时持续负载对照。批解码有输出差异，本设计不使用它。

本文保留设计阶段的方案与骨架，实际接口以工作区源码和 M1/M2 记录为准。M2 按后续评审将 Decode 与紧随的 Result 合为一个轮转事务，其余正常方法仍逐命令安排。尚未改动 Worker、CLI 或默认名额；实现与检查范围单独记录，不把整个设计标记为已完成。

## 选择：同步代理，复用现有 RPC 流程

```mermaid
flowchart LR
    R1[RPC A：Recv / mapper / Send] --> P1[会话代理 A]
    R2[RPC B：Recv / mapper / Send] --> P2[会话代理 B]
    P1 --> E[有界命令槽 + 循环扫描]
    P2 --> E
    E --> M[唯一原生执行者 / 常驻模型]
    M --> S1[独立 stream A]
    M --> S2[独立 stream B]
```

现有 `recognizeSingle` / `recognizeSegmented` 已经按场串行调用 Accept、Ready、Decode、Result、Finish，然后在 handler 内发送结果。首版保留这个顺序，让 `Engine` 代理把每次调用交给共享执行器。

| 方案 | 取舍 |
| --- | --- |
| 每 RPC 直接并发调用共享模型 | 没有经过验证的任意并发契约，不采用 |
| 多 RPC 对共享模型逐次加锁 | 可以作为简单基线；还需明确释放与调用间分配，不能持锁排空整场或做网络 I/O |
| 同步代理 + 有界逐场命令槽 | 本版选择；复用现有 RPC 收尾逻辑，显式安排调用顺序，限制排队 |
| 独立接收队列 + 自主解码 + 结果写回任务 | 可进一步解耦，但增加队列、尾部屏障及退出责任；目前没有证据要求引入 |

执行器不调用 gRPC Send/Recv、用户回调或阻塞日志。某场 Send 卡住时，该场不再提交新命令；其他已接纳场仍可执行。慢场仍占自己的逻辑名额和流状态；N 个慢场可耗尽 N 个名额，首版不承诺消除这种占位。

## 三层资源所有权

| 资源 | 唯一负责者 | 归还时机 |
| --- | --- | --- |
| recognizer | 执行器 goroutine | 停止接纳、全部流实际关闭后，在同一执行者中关闭 |
| 当前片段的原生 stream | 执行器中的会话槽 | ReleaseSegment 或整场 Close；等待已有调用返回后实际关闭 |
| 逻辑会话槽 | 执行器；由代理引用 | 整场退休、当前命令处理完毕、流已关闭、引用/预算清理后 |
| 命令及 float32 音频副本 | 执行器中的命令槽 | 撤销未执行任务，或实际调用返回后；在途期间继续记账 |
| RPC 名额、Recv/Send、mapper、原始输入总限额 | realasr.Worker / 单场 handler | handler 完成代理 Close 后退出，最后归还 RPC 名额 |
| Gateway Lease | 既有 Gateway 逻辑会话 | 保持现有本地清理边界，不据远端任一计数提前归还 |

Worker 的 RPC 名额约束网络 handler 的寿命，执行器名额约束其原生会话状态，二者不是相互替代的计数。首版装配使用同一个显式 N；即使原生流因取消先释放，未退出的 RPC 仍占 Worker 名额，取保守边界。

## 接口骨架

以下为最终接口方向，不是已有源码。通用调度放 `internal/realasr`，原生绑定继续留在独立 sherpa 模块。

```go
// SharedModel 只由执行器 goroutine 调用。模型与逐场 stream 分别释放。
type SharedModel interface {
    // ctx 属于这一场 RPC；失败自行清理部分 stream，不返回半成品。
    // 返回的 Engine.Close 只删除该 stream，不删除 SharedModel。
    OpenStream(ctx context.Context) (Engine, error)
    Close() // 所有 stream Close 实际返回之后执行；不承诺硬中断。
}

// ctx 只约束初始化的合作取消，不作为 Ready 之后的隐式停服信号。
type SharedModelFactory func(ctx context.Context) (SharedModel, error)

type ExecutorConfig struct {
    MaxSessions           int    // 正数；包括 opening、无片段、正在退出的槽。
    MaxChunkSamples       int    // 单次 Accept 上限；当前协议对应 1600 个样本。
    MaxRetainedSampleBytes uint64 // 命令内 float32 有效载荷预算，包含在途。
    MaxTextBytes          int    // 单条复制结果的上限，与 Worker 配置一致。
}

// StartExecutor 先校验；唯一执行者创建模型，成功后才返回可用对象。
// 初始化 C 调用不能强制取消；失败/取消先等实际清理，不遗留晚到模型。
func StartExecutor(ctx context.Context, cfg ExecutorConfig,
    factory SharedModelFactory) (*Executor, error)

// 满额立即失败，不建立等待名额的队列。预留成功后等待本次原生建流结果。
// 返回的是同步代理，现有 Worker 可以使用它提供的 Engine/SegmentedEngine。
func (e *Executor) Open(ctx context.Context) (SegmentedEngine, error)

func (e *Executor) StopAccepting() // 与 Open 的登记在同一临界区线性化。
func (e *Executor) Abort(cause error) // 禁止新场，标记所有场退休；不直接进入 C。
func (e *Executor) Wait(ctx context.Context) error // 只等待；超时不表示释放。
func (e *Executor) Failed() <-chan struct{} // 模型故障决定形成时通知服务层。
```

`Engine` 的方法签名可以保留，所有权注释要调整为“持有本场资源句柄”；不能继续声称每个 Engine 必然拥有独立模型。原 `NewFactory` / `NewSegmentedFactory` 仍实现独占模型路径，新共享工厂另行提供。

`Open` 只能等待已经预留的有界建流操作，不允许等待别人归还名额。建流期间取消，由执行器销毁可能已经建立的流并撤销登记，再返回错误；不把晚到的代理交给已退出调用方。

### 数据结构与并发边界

```go
type Executor struct {
    mu sync.Mutex // 登记、控制标志、命令槽、预算及有界载荷复制；不覆盖原生/I/O。
    cfg ExecutorConfig
    accepting bool
    abortCause error
    slots []*executorSlot // 固定长度 N，物理位置可复用，槽对象身份不复用。
    retainedSampleBytes uint64
    wake chan struct{}   // 容量 1，合并变化通知；不是任务队列。
    done chan struct{}   // 所有场和模型实际关闭后关闭。
    failed chan struct{} // 模型故障通知，独立于最终清理完成。
    // 模型和扫描游标由 run 的局部状态独占，不交给 RPC/回调。
}

type executorSlot struct {
    ctx context.Context       // 原 RPC 的取消来源。
    retiring bool             // 与下面三个控制字段由 Executor.mu 保护。
    cause error
    command *executorCommand  // 每场最多一个，排队和执行中都占此槽。
    released chan struct{}    // 仅在本场全部实际清理后关闭。
    stopWatch func() bool     // 停止 context.AfterFunc；回调只标记/唤醒。

    // 以下只允许执行器 goroutine 访问：
    stream Engine             // 当前片段；段间可以为 nil。
    inputFinished bool
    hasAudio bool
    readyKnown bool           // Ready/Decode 前置条件；Accept/Finish/换段使缓存失效。
    ready bool
}

type executorCommand struct {
    kind executorCommandKind
    samples []float32          // Accept 的有界独立副本，其余命令必须 nil。
    reply chan executorReply  // 容量 1；每个已受理命令恰好一个终态结果。
    running bool              // mu 下从排队变为执行中；执行完才清空槽。
}

type executorReply struct {
    ready bool
    text string // 纯 Go 快照，不含 C 指针；不得交出可变原生对象。
    err error
}

type engineHandle struct {
    executor *Executor
    slot *executorSlot // 不暴露物理索引；旧回调不能作用于复用位置的新场。
}
```

同一 handle 的正常方法仍由单个 handler 串行调用，不承诺任意并发方法安全；重复/并发 Close 通过退休标志与 released 通知幂等等待。正常命令槽未清空时再次提交属于调用约束错误，不能偷偷追加等待者。取消和 Close 不占普通命令槽。

## 有界性与同步调用契约

1. **会话槽最多 N，普通命令最多 N。** 每场最多一个未完成命令，包含正在执行者；没有全局无界 channel、每步新 goroutine 或等待容量的链表。
2. **载荷预算按 float32 计。** 1600 样本对应 6400B，不是原始 PCM 的 3200B。校验长度、预算溢出后，锁内执行一次受 MaxChunkSamples 限制的复制并发布；锁内不得进行原生、网络调用或等待。若该短临界区成为瓶颈再评估两阶段预留，首版不增加取消期间的分配交接状态。
3. 配置要求预算至少容纳一个最大块；算术溢出拒绝。实际命令载荷不超过 `min(B, N × MaxChunkSamples × 4)`，其中 B 是配置预算。每个副本使用独立的定长切片；不能借一个大底层数组的小切片却按小片段声称限制了保留内存。
4. 预算不足立即返回明确错误，不等确认、不丢音频后继续。RPC 层将其作为本场失败，不自动重放。总输入 MaxAudioBytes、消息上限和 MaxTextBytes 继续分别管理。
5. **受理后的同步方法等唯一结果。** RPC context 取消只标记退休并唤醒 owner；不能直接 select ctx.Done 返回并提前归还预算。排队命令由 owner 撤销，执行中的调用实际返回后再清引用、归还预算、发布终态。因而 Accept 返回后执行器不再持有该载荷，也没有该命令的隐藏后台计算。
6. 已受理命令的 reply 容量为 1，owner 发布结果不能等待消费者；发布之后不再修改结果。Ready/Result 不运行用户逻辑，Result 超限或非法内容不能作为正常快照返回。

这些限制覆盖命令有效载荷及数量，不是整进程 RSS 上限。RPC 侧 PCM/float32 临时副本、gRPC/内核缓冲、模型内部特征与缓存、Go 分配器开销另计。真实模型仍不提供 AudioProgress，不能把预算、Accept 成功或 Ready=false 解释为处理前缀。

## 循环扫描与公平性承诺

执行器从上次处理位置的下一个槽开始扫描，每次选择一个有命令或需要退休的槽：

```text
检查停止/故障状态
  → 循环扫描，选下一有事可做的槽
  → 本槽若取消/退休：撤销排队任务，关闭当前流，完成退休
  → 否则取本槽唯一命令，标记 running（仍占槽与预算）
  → 解锁；执行一个同步命令（Decode 命令含一步解码和紧随的快照读取）
  → 检查本场取消/全局故障，处理结果和必要的退休
  → 清理载荷、预算、命令；发布唯一结果；游标前进
  → 无可执行事件时等待 wake，不轮询 Ready、不忙等
```

Accept/Ready/Decode/Finish/建流/换段都进入这一安排，不能把 while Ready 的整个排空循环作为一个命令。Decode 紧接着读取有界快照，随后 Result 优先消费一次性缓存；缓存失效/缺失时 Result 才另行入队。后端一次 Accept/Finish 可能包含 padding 等多个 C 调用；原生调用内部无法抢占，Decode 与 Result 两个调用之间仍检查取消。

现有 RPC 的 `drain` 虽然循环，但每个代理命令结束都会归还执行机会，缓存命中不再排队；等待网络发送期间没有挂起的执行器命令。扫描游标必须实际前进，不能用 select 的随机性代替公平规则，也不能连续排空同一个 mailbox。

**首版是命令级轮转基线。** 在一组固定、持续有命令的存活槽之间，不持续越过某个已就绪槽；不承诺相同音频处理份额、相同 CPU 时间或毫秒级等待上界。不同命令/解码步成本不同，新场、退休与实际 goroutine 调度也影响等待。若要成本加权，先测量，再另立策略对照。

wake 只表示“重新检查状态”：发布状态后非阻塞通知，run 每次重新扫描；不能在无同步的检查之后清空 wake，否则可能漏唤醒。取消回调无需等待空队列，且不能执行 C、网络 I/O 或归还原生名额。

## 生命周期和完成顺序

```mermaid
stateDiagram-v2
    [*] --> Loading
    Loading --> Ready: 模型成功创建
    Loading --> Closed: 失败/取消且实际清理完成
    Ready --> Draining: StopAccepting
    Ready --> Aborting: Abort/模型故障
    Draining --> Aborting: 自然收尾预算耗尽
    Draining --> ClosingModel: 槽与命令均已实际释放
    Aborting --> ClosingModel: 槽与命令均已实际释放
    ClosingModel --> Closed: model.Close 返回
```

| 路径 | 必须遵守的顺序 |
| --- | --- |
| Open | 同锁检查停止/上限并预留槽 → owner 建首流 → 检查取消 → 返回代理；失败先实际回滚 |
| 正常段尾 | Finish → Ready/Decode 排空 → Result → handler 映射并 Send final；失败不得补成功 |
| 固定分段 | final 发送成功 → ReleaseSegment 删除旧流 → 有下一段非空输入才 StartSegment；整场槽不归还 |
| 边界 EOF | 不创建空段、不重复 final；最终由整场 Close 释放槽 |
| RPC 取消 | 标记 retiring → 禁止新普通命令 → 等当前调用返回 → 丢弃未执行任务 → 关闭本流 → 清引用/预算与结果 → released |
| 整场 Close | 走同一退休入口；无条件等待 released，不使用已取消 RPC ctx 跳过清理；不删除共享模型 |
| 模型停服 | StopAccepting → 原场自然完成 → 全部 released → model.Close → done；Wait 超时不更改这一事实 |

Ready 和 Decode 之间同一场没有其他调用者；owner 保存并验证前置条件。其他场不能修改本场 stream。Accept、Finish、ReleaseSegment、StartSegment 必须使相应状态缓存失效，不能对新流使用旧的 ready=true。

context.AfterFunc 仅登记一次，回调标记退休并发 wake；实际退休停止该观察。已经运行的迟到回调也只能引用原槽对象并检查它已退休，不得凭旧数组索引改变新场。released 关闭前清掉 owner 对 stream、载荷及回调的引用。

ReleaseSegment 沿用无返回值接口，正常路径是同步完成流释放；取消/故障时等待统一退休，后续调用观察已有终态。它不能据一次关闭返回宣称片段 final 已发送，final 仍由 handler 控制。

**成功返回还需要清理后的终态检查。** Engine.Close / ReleaseSegment 不返回 error，不能只靠“下一次代理方法报错”传播共享故障：在最后一个 final 之后可能已经没有下一次调用。代理应提供包内 `terminalError() error`，在 released 后给出冻结的失败原因；正常 Close 的该值为 nil，显式关闭本身不能被当成失败。Worker 对代理使用集中收尾：先 Close，原流程若尚无错误，再读取终态并映射状态，最后决定 RPC 是否成功；已有错误不被清理原因覆盖。旧独占 Engine 无该能力时保持原行为。

这要求调整现有只注册 `defer engine.Close()` 的地方，不能遗漏边界 EOF、final 后清理和建流取消。已经实际退休的成功场不因稍后其他场导致的模型故障被追溯改写；尚未退休的受影响场冻结故障原因。即使部分 final 已经发出，RPC 失败也不能让 Gateway 冒充整场 completed。

## 错误范围与服务接入

| 原因 | 处理范围 |
| --- | --- |
| 参数、单块/总输入/命令载荷预算、非法调用顺序 | 进入原生前拒绝，当前 RPC 明确失败；不污染共享模型 |
| RPC context 取消 | 当前槽退休，其他槽继续 |
| 后端报告已知的本场取消 | 当前槽退休；保留取消原因 |
| 无法分类的后端错误、共享模型状态不可信 | 禁止新场，关闭 failed 通知，标记所有场失败，串行实际清理；不默默复用可疑模型 |
| 原生永久不返回、原生崩溃 | 本进程不能承诺硬取消或自动恢复；不通过并发删除对象冒险继续 |

SDK 很多操作不返回 error，本机制不能探测所有原生故障；也不默认从 panic/段错误恢复。首版不做透明模型重建、自动重试或 Worker 迁移。

**仅给代理设置终态，无法唤醒卡在 gRPC Recv/Send 的 handler。** 共享模式服务层必须同时观察 executor.Failed，模型故障时触发 gRPC server.Stop 来取消传输，owner 独立执行原生清理；不能等待 executor.done 后才取消 RPC。失败处理不应让网络 handler 直接关闭模型。

启动装配拟采用显式共享模式，旧入口与默认行为保留；未来参数和构造函数实现后才写入 command.md：

1. 共享模式加载模型并 Ready 后再监听/声明就绪。监听失败或启动取消，停止接纳并等实际模型清理；旧模式仍按场加载。
2. Worker Config 增加 MaxSessions，零值保留 1，负值拒绝；共享模式显式 N。执行器 MaxSessions 与装配的 Worker N 相同。总输入/消息/文本预算继续生效。
3. 普通识别工厂将 `executor.Open(ctx)` 作为 Engine 返回；分段工厂直接使用同一 Open 方法的 SegmentedEngine。原 mapper、segmentCursor、final 与 Gateway completed 的职责不迁移。
4. 工厂满额/停止/不可用、载荷预算等 typed error 需要明确映射；不能继续把所有新工厂/Accept 错误都映射成 model creation failed/Internal。容量错误用 ResourceExhausted，停止/共享模型故障用 Unavailable，取消保持 context 状态，文本/适配异常沿现有 Internal 契约。错误消息不得泄漏原生内部细节；Gateway 不据状态码透明重试。
5. 收到停服信号先 StopAccepting，再启动 GracefulStop；自然期限到后 Abort 并 server.Stop 取消 RPC，最后等待执行器实际退出。外部信号 ctx 已取消，不能用它的立即返回代替清理等待。维持“不保证原生挂起时固定时间退出”的边界。
6. 共享模式模型日志按 Worker 记录一次，流日志按会话/片段记录；不能继续把每次 Open 标成 model_created。既有冻结实验与默认模式观察器不改写。

上述错误映射适用于 handler 能正常观察并返回错误的路径；整机故障触发 server.Stop 时，其他 RPC 实际可能以取消或传输错误结束，不能承诺每条流都返回 Unavailable。

## 验收与实现顺序

| 步骤 | 可验收能力 | 关键检查 |
| --- | --- | --- |
| M1：通用资源生命周期 | 一个模型串行拥有，多场建立/关闭/取消，模型最终释放 | 初始化失败/取消回滚；建流阻塞时取消不早还；满额/停止；迟到回调；并发 Close；模型最后释放；故障通知早于最终清理 |
| M2：同步命令与轮转 | 每场一个在途命令，副本/预算有界，调用间调度 | 执行阻塞时预算不释放；取消不排队；唯一回复；热场不持续越过已排队冷场；无命令不忙等；Ready 状态失效 |
| M3：原生适配与 Worker 组合 | 多条真实 RPC 共享模型，分段和网络退出仍成立 | 单场/多场输出；慢 Send 不阻塞其他场；正常尾部；边界 EOF；取消/换段；共享故障取消阻塞 Recv；final 后清理失败不冒充成功；显式模式与就绪/停服 |
| M4：真实负载与容量 | 明确等待目标和资源预算下与合理基线比较 | 持续到达、长短混合、突发追赶、过载；总尝试与拒绝分母；模型池/简单轮转基线；资源与等待成本 |

M1/M2 使用可控 SharedModel、事件屏障和显式退出信号，不用 sleep 凑竞争，也不要求根模块引入 cgo。先证明资源与调度行为，再运行真实模型；race 只检查 Go 侧，不代替 C 库契约。

### 当前给开发者的第一项任务：只实现 M1

以下保留最初的 M1 任务划分。后续 M1/M2 已在工作区完成，当前实现和下一步以页首状态及 M2 记录为准，不再重复此任务。

建议文件：`internal/realasr/shared_model.go`（接口与配置）、`executor.go`（启动/停服与唯一 owner）、`executor_session.go`（内部建流、退休和名额）。名称可随实际结构调整，职责不混入 Worker 或 native 工厂。

1. 定义 SharedModel / SharedModelFactory、配置校验及生命周期错误；原 Engine 签名暂不改变。
2. 实现 StartExecutor：唯一 owner 加载模型，成功或回滚完成后通知构造调用方；实现 StopAccepting / Abort / Wait / Failed。
3. 实现内部预留、建流与退休，覆盖 opening 和关闭中的占位。先不公开缺少方法的 Engine 代理；M2 才补完整命令代理并导出 Open。
4. 不新增 CLI、不放大 Worker.active、不改原 native.engine；M1 的模型与流用可控替身即可。

完成后先评审实际状态和所有权，再补相应测试；M1 通过不意味着已经完成多会话识别。接下来 M2 形成可调用代理，M3 接通真实链路，每步都对应整体目标，不把组件通过包装成容量收益。

## 本步核对

读取现有 Engine、Worker 单场/分段流程、mapper、原生生命周期及服务停服代码，确认同步代理可以保留网络与 final 的职责边界；核对上轮证据和 TODO。只做文档设计与链接/骨架语法检查，没有新增原生测量、运行性能实验或声称实现完成。
