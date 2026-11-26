# Accept+Ready融合轮转：设计与实现指导

2026-11-26。状态：设计完成后，开发者明确委托助手实现；核心配置开关、融合命令、代理缓存/许可及正确性验收已完成。后续已接CLI并完成[同构建对照](2026-11-26-accept-ready-fusion-comparison.md)，两对P95均未改善，默认仍关闭。依据[逐结果命令链](../experiments/results/result-command-chain-2026-11-26/README.md)：一条90.409ms响应有76.463ms排队，其中Ready22.546ms。目标是减少一次独立排队，不是减少必要的Ready检查或推测能净省22.546ms。

## 为什么可以尝试，为什么不直接连续解码

当前一块常见路径为：

```text
RPC线程：Accept → 等owner回复 → Ready → 等owner回复 → Decode → 等owner回复 → Result缓存
owner：    接纳一条命令          接纳另一条命令         Decode+快照一轮
```

本次变为：

```text
RPC线程：Accept → 等owner回复 → Ready消费预取值 → Decode → 等owner回复 → Result缓存
owner：    Accept+Ready一轮                         Decode+快照另一轮
```

仍然在owner上执行原生Accept和Ready，Ready不移到RPC线程；Decode仍另排队、每轮至多一步。这里只减少一次交接/轮转，不在owner内循环drain。两个模型各自一个owner的结构不变。

| 备选 | 收益 / 代价 | 决定 |
| --- | --- | --- |
| 保持分离 | 调用和错误边界简单，但重复排队已可见 | 保留默认基线 |
| Accept+Ready同一轮，代理缓存一次Ready值 | 不改Worker和Engine接口，减少一次排队；需处理预取、Decode许可和错误时点 | 采用，默认关闭的显式配置 |
| 新增AcceptAndReady接口并修改Worker | 联合操作在API上直观，但需新增接口分支/适配，扩大改动面 | 本次不采用 |
| 预取失败后缓存错误，等Ready方法再报 | 接近旧调用边界，但需延迟/冻结共享故障及清理错误，状态更多 | 不采用 |
| Accept后连续drain所有Decode | 交接更少，但一场可持续占owner | 不采用 |

本优化只对Ready查询便宜、无状态推进副作用，且值在本流下一次状态修改前稳定的后端启用。当前原生适配器使用IsReady查询，模型流独立、无endpoint reset；这是一项明确的启用前提，不给所有未来SharedModel自动承诺。Result同样不得改变此Ready状态。

## 明确接受的语义变化：事务失败立即返回

融合开启后，Accept方法等待的是`原生Accept + 原生Ready`事务。Accept失败不调用Ready；Accept成功但Ready失败，也让本次Accept返回错误。共享模型故障仍立即走现有backendFailure/failModel，不把错误暂存到以后。

因此：失败提示可能由旧的“model ready check failed”前移为“model accept failed”，原生输入也可能已经提交。**不是说此时模型没收到音频，也不回滚或重放。** 本场按既有失败路径结束，不发成功final；Worker的成功接纳计数不会提交这次失败事务。当前没有可信AudioProgress，不能据此伪造已处理位置。保留原始error身份及既有RPC分类，默认关闭模式保持原边界。

即使调用者Accept后不调用Ready，也会做预取。这是启用模式的代价；采用它的生产Worker路径原本就会在每次Accept后调用drain/Ready。

## 三份状态不能混为一谈

1. owner的`s.readyKnown/s.ready`：原生查询的结果，只有owner读写，Decode执行时仍检查。
2. 代理的一次性Ready缓存：下一次Ready方法可直接消费，true和false都要缓存；false不是“没缓存”。
3. 代理的Decode许可：只有调用者的Ready方法实际返回`true,nil`才能授予。**原生预取成功不等于调用者已调用Ready。**

还保留现有`cached/text`文本快照，不能拿它的bool同时表示Ready。建议字段与接口如下，名字可保持现有风格：

```go
// ExecutorConfig中的新增字段：零值保持原命令分离路径。
FuseAcceptReady bool // 显式启用Accept+Ready事务；要求后端查询稳定、无副作用。

// 新增命令常量；实际观测只记录一个事务，不伪造独立Ready命令。
const executorAcceptReady executorCommandKind = "accept_ready"

// executorEngine中的新增字段，均由既有h.mu保护。
prefetchedReadyValid bool // 是否有尚未被Ready消费的预取值，包括false。
prefetchedReady      bool // 上述缓存值，Valid=false时无含义。
decodeAllowed        bool // 调用者已获得true,nil且尚未尝试修改本流。

// clearReadyLocked失效预取值和Decode许可；调用者必须持有h.mu。
// 不操作文本缓存，不访问owner，不调用后端。
func (h *executorEngine) clearReadyLocked()

// takePrefetchedReady仅在开启融合且已检查sessionError后使用。
// 持有h.mu检查closed；命中时恰好消费一次，并根据值设置Decode许可。
// 返回值依次为是否命中、Ready值、关闭错误；未命中清除旧许可。
func (h *executorEngine) takePrefetchedReady() (hit, ready bool, err error)
```

代理新状态与Close并发，因此访问必须拿h.mu。不要在h.mu内调用sessionError/submit、等待回执或调用后端；clearReadyLocked不能自己再Lock。

既有busy保护和同步方法已经阻止同一代理存在两次并发普通调用；Close只终止本代理，不会替换成新流。因此这里不增加新的代次号，靠串行调用及发布时检查closed防止晚到回复复活缓存。

## 状态失效规则

| 操作 | 预取缓存与Decode许可 |
| --- | --- |
| 融合Accept成功 | 缓存Ready值，Valid=true；Decode许可仍为false |
| 第一次Ready命中 | 先检查会话仍有效；消费缓存，true授予许可，false不授予 |
| Ready未命中 / 重复Ready | 照旧排队查询；成功true授予许可，false/错误清许可 |
| 尝试Accept/Decode/Finish/ReleaseSegment/StartSegment | 清Ready缓存和许可；Decode先取出本次许可判断，再清状态 |
| Result | 保持Ready状态；沿用独立的文本缓存逻辑，不授予Decode许可 |
| 错误、取消、关闭 | 清Ready状态；Close同时保持现有文本缓存清理 |

按“尝试”失效是保守规则：即使新Accept因非法输入失败，也不能利用前一次预取值绕过Ready。关闭后任何晚到成功回复都不能重新填缓存或授予许可。Ready缓存命中、Decode本地拒绝这两条快速路径必须先检查sessionError，不能把取消/共享故障掩盖成过期Ready或普通状态错误。

## 按这个顺序实现核心

本步集中修改三个核心文件；暂不接CLI、Gateway或真实模型实验：

### 1. shared_model.go：加入默认关闭配置

为ExecutorConfig新增FuseAcceptReady及启用前提注释。不改现有容量、样本预算和构造校验；Engine/SegmentedEngine/SharedModel接口不变。普通New/StartExecutor的零值仍走原路径。

### 2. executor_commands.go：增加事务命令

- 新增accept_ready。submit对accept与accept_ready采用相同的非空/MaxChunkSamples校验，先校验再算字节，复制并记账一次；其他命令不带样本。
- executeCommand可以共用接纳分支：检查inputFinished、清readyKnown、原生Accept；失败原样返回并交既有backendFailure分类。成功设置hasAudio。
- 普通accept在此返回；accept_ready先调用sessionError检查取消/退休，再调用一次原生Ready，把结果写入s.readyKnown/s.ready，回复复用executorReply.ready/err。
- Ready失败仍标backendErr，不缓存错误；Ready返回时的取消由既有completeCommand检查处理。不要掩盖同时出现的显式共享故障。
- 不在事务中Decode、Result或循环；不改nextSession游标、completeCommand/retire/reply顺序。样本副本及预算保留到整个事务实际返回，包括Ready仍阻塞期间。

### 3. executor_engine.go：增加一次性缓存和许可

- 先保持begin/end重入保护与文本快照逻辑；所有新分支也必须执行defer end。
- 只有配置开启时，将Accept提交类型映射为accept_ready；提交前使旧Ready状态失效。成功回复后只在`!closed`时缓存结果，不授予Decode许可；失败不填缓存。
- Ready在融合模式先检查sessionError，再尝试消费预取。未命中才走原executorReady；真正的Ready回复或缓存命中均按上表更新许可。
- Decode在融合模式先检查sessionError，再在h.mu下取出并清掉许可/预取状态；无许可返回ErrExecutorState，不调用后端。合法Decode仍提交原decode_snapshot，owner仍检查readyKnown/ready，现有快照缓存继续工作。
- 其他状态修改方法及错误按表失效，Close不能漏掉。Result不要顺手清Ready缓存，也不要让Ready误清Decode后的文本快照。
- 配置关闭时保留原命令、缓存和错误行为，不让新门禁意外限制旧路径。

这里的典型反例是：融合Accept预取true后直接Decode，仍必须失败。另一个反例是预取false后Ready应立即返回false，而不是又申请一次Ready。

### 4. 自查后交给助手补测试

本轮你实现核心即可，助手负责Fake后端Ready钩子、测试与实验工具。无需自己改旧测试来适配新默认行为：默认不变。写好后先评审，再跑以下验收。

## 助手验收与后续对照

- 开关关闭保持旧路径；开启时原生顺序确为Accept→Ready且无额外Decode，同块首次Ready不排队；第二次Ready按原路径查询。
- true/false缓存、缺少Ready的Decode、Result与Ready缓存互不污染、非法Accept后状态失效、换段/Finish/Close均覆盖。
- Accept失败不查Ready；Accept成功而Ready失败不藏错、立即按既有模型故障范围处理。取消发生在两个原生调用之间时不启动Ready；Ready中途取消仍等实际返回，不提前清载荷预算。
- 已排队其他场仍得到轮转机会，单场不能借融合连续drain；并发Close不复活缓存，构造/清理及当前命令观察器继续有效。
- 完整realasr包race、原生模块集成与固定源快照一致性通过后，再接shared专用实验开关。

后续A/B必须用**同一新构建**的关闭/开启两组，两模型各4流、同样模型/线程/音频/预热/发送节奏及逐结果观察开销。旧74.02ms只作历史背景，不拿它直接当新版基线。保留每场partial P95/P99、final、输入节奏、完整性及清理；减少命令次数不等于已降低延迟。

在固定历史20秒负载且原生步骤数/结果均一致的前提下，预计1600次accept+其中1600次独立ready变为1600次accept_ready；仍有528次独立ready和520次decode_snapshot。这是待核对的机制判据，不是性能成果。Ready原生检查总数仍相同；分析器需要识别新命令类型，不能把它漏出输入事务等待统计。助手随后统一修改这些工具，旧冻结分析器和原始归档不回写。

## 核心实现与验收完成

按随后“这一步你来实现”的委托，助手完成三个核心文件及测试，前文保留设计/指导经过。本轮没有CLI、Gateway或protobuf改动，没有重新运行模型或性能对照。

- `FuseAcceptReady=false`保留原accept→ready命令；开启后原生Accept和Ready在一次accept_ready内执行。输入校验、复制、载荷预算及唯一回执共用既有路径；Accept返回前不提前归还Ready仍持有的预算。
- Ready一次性缓存与显式Decode许可独立；有缓存false也命中。第一次Ready可以在另一场Decode阻塞owner时返回，第二次Ready重新入队。Result不消费Ready缓存，Ready也不清除已有Decode文本快照。
- 修改尝试、错误、取消、换段及Close使Ready状态失效。预取true后直接Decode仍失败；取消或共享故障优先于缓存和本地状态拒绝。关闭前已经完成但尚未交付的成功回执不会复活缓存。
- Ready失败立即由Accept返回；可控Worker验收核对默认/融合的固定错误提示分别为model ready check failed / model accept failed，RPC错误分类保持Unavailable且无后端原文或final泄漏。接受过的原生输入不回滚。
- 明确取消发生在Accept内时不追加Ready；Ready阻塞期间取消/并发Close仍等实际返回，样本副本保持独立、预算不提前释放。相关取消不影响另一场，显式共享故障与取消同时发生仍使模型失败。
- 已排队的两个其他会话先于热点会话的Decode完成轮转；没有新增连续drain。可控模型下默认/融合两段Worker输出与InputAnchor完全一致，结束后资源归零。

新增14个顶层融合测试（含缓存、失败、生命周期等子场景），完整`go test -race ./internal/realasr`与该包vet通过；独立Sherpa模块`go test -race ./...`及`go vet ./...`通过。原生模块此次使用默认测试环境：**未启用真实权重融合实验**，不能把这些回归写成真实SDK快照或性能验收。测试包耗时及检查数不当作业务收益。

下一项：接实验专用开关，并使逐结果分析识别accept_ready输入事务，再以同一新构建做关闭/开启对照。真实模型的行为一致性、延迟改善、容量和SDK稳定查询前提仍待实际验证。工作区含先前未提交M1/M2/M3，本轮未暂存/提交，不将混合变更作为独立已审提交。
