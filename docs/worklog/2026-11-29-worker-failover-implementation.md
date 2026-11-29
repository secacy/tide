# Worker迁移闭环：实施记录

2026-11-29。开发者确认继续第二实施单元；第一单元16组跨Worker重建已通过。本步目标为默认关闭的协议与可控后端闭环，不启动百次真实故障压测。

## 接入方式补充与权衡

保留现有逻辑会话协调者对身份、连接代次、客户端ACK、结果序号、end/cancel/期限的所有权。在其Worker流边界新增replay actor，唯一拥有各attempt、历史音频、修订账本、目标选择及执行确认。相比在既有约千行控制循环中为每个连接分支复制迁移逻辑，此方案更集中，但必须增加两处明确交接：音频接纳前预留/提交日志；结果成功保存后通知actor提交修订/checkpoint。

actor已交付但未确认保存的结果是唯一在途offer；故障迁移不得越过这条offer。保存确认或取消完成后才推进attempt，避免旧结果在检查点状态之外被客户端应用。网络I/O在actor外、带attempt事件；旧事件只回收自己的资源。内部RPC实际Send另有期限，外部Uploader交付给actor的Send不再等同远端Send。PCM日志包含已交付及在途数据，预算与两层发送口径分别陈述；旧路径完全保留。

新Worker Fence需经过唯一native owner，即使段刚释放、没有live stream也要能返回有序执行确认，因此增加无模型状态变更的owner fence命令，不以Ready缓存或独立HTTP健康检查代替。旧Worker遇到控制消息明确拒绝；迁移模式须握手校验固定profile和配置，Ready在实际建流之后返回。

节点列表第一版固定，quarantine不自动解除、不原地重置占用；新实例必须新身份/新池，避免迟到旧Lease影响新实例。全局PCM预算与迁移并行名额有界，等待由现有逻辑会话数与固定总期限约束，不建无限后台重试队列。

实施中，协议/闭环/测试及遇到的修正会在本记录更新。尚未产生恢复成功率、恢复P95或真实故障收益。

## 接纳、交接与执行三个位置

逻辑协调者接纳位置A、交给actor的上传位置Q、Worker执行确认位置F分开记录。PCM先在actor预留，再由原输入缓冲接管、提交历史；失败不回复已接纳。actor初次冻结重放目标Q，A−Q仍由逻辑输入缓冲持有并继续交接，不重复接纳或统计。追赶成功最终比较A−F≤6400B，并要求没有尚待提交的预留块；不能只追上Q就宣称已经追上逻辑会话。Q不变时不循环发送无进展Fence，按周期等待新交接或期限。

物理Send计时移到每个attempt唯一writer，包含重放和失败发送；外层actor交接不写入原`worker_send_seconds`直方图，避免将本地排队误报为gRPC开销。新增PCM历史/迁移并行名额gauge，以及固定started/attempt/caught_up/stale_event计数；不以sessionID/offset作为指标标签。元数据由每场条目上限和Gateway总会话上限共同约束，PCM另有显式全局预算；不是整个进程RSS硬上限。

## 已实现能力

- gRPC保留旧字段，新增互斥Start/Ready、Fence/FenceAck、每段revision。旧模式仍使用旧段号/偏移/结果序号；新模式明确使用全局坐标与每段修订身份。动态旧descriptor往返验证旧字段和未知新字段兼容，不以Go结构体比较冒充线兼容。
- Worker在校验Start后、实际取得名额并建好识别流后发Ready。全局输入限额不随RPC重置。Fence走原请求顺序，并经过唯一executor owner的`execution_fence`命令；段已释放时也有效，不调用已经关闭流的Ready，不创建多余空段。
- `NewWithFailover`是独立显式入口；原New/NewWithAllocator/v1行为保留。原逻辑协调者仍拥有resultBuffer、seq、ACK、连接generation和全部客户端期限；actor拥有attempt和实际RPC，单一结果offer由保存确认提交后才推进checkpoint/换attempt。
- 音频原切块历史、末段收尾保留、独立修订摘要账本均有预算。跨边界原请求只裁出剩余后缀，整块底层分配仍收费；当前/退休writer未归还前不回收预算。客户端ACK不删除仍需重建的修订身份。
- 故障类型限定为可恢复RPC/发送期限/有序执行确认超时；输入非法、结果校验不一致不透明重试。Ready忙拒绝可换其他目标但不全局quarantine。固定节点池按健康剩余名额最多选择，同额轮转；quarantine只阻止新分配，不直接取消节点其他会话。
- 迁移总期限、全场替换次数、全局迁移并行数有界；容量等待仍响应cancel、客户端恢复及既有end/resume期限。每次恢复成功清除本次迁移期限，次数不清零。未做原生硬取消。
- actor异步I/O事件携带不可变attempt编号，旧结果/错误/ACK不能影响新attempt；旧本地任务实际退出后才归还旧Lease。没有节点热重入API，因此不原地重置计数；新实例要新身份/新池，不会被旧Lease扣减新计数。

## CLI与默认值

Worker增加`-enable-replay`，仅允许shared、显式分段、融合关闭。`native.ReplayProfile`绑定四份模型/词表字节SHA、SDK版本/模块摘要、平台、线程、分段/整场上限及适配器契约版本；启动日志给出`replay_profile`。模型资产运行期间须保持不变；修改padding/Finish/解码适配语义必须提升契约版本。相同profile并不替代未验证硬件上的一致性验证。

Gateway增加`-enable-worker-failover`、`-worker-capacity`、`-replay-profile`、`-replay-segment-bytes`、`-replay-max-audio-bytes`及`-max-sessions`。迁移需启用v2、禁用未知处理字节预算，不能同时指定旧加权选择策略。profile由Worker日志取得，配置错误明确拒绝。未启用迁移时保持旧配置值与行为；两端默认都关闭迁移。

当前默认PCM历史每场2MiB/2048块，修订账本2048项，显式全局PCM64MiB、最多8场并行迁移、全场最多2次替换。Ready/执行确认3秒，确认周期500ms，每次故障迁移10秒；仍受原首次end与客户端恢复期限约束，重试不续期。数值待真实故障单元校准，不据旧partial P99推定它们已经合理。

## 可控验收

确定性channel屏障和synctest虚拟时间验证：

1. 已提交前缀重放后不重复；取消后的旧RPC故意返回错误段号/修订，事件被attempt隔离。
2. Send持续成功、执行确认不再返回时触发迁移；正常静音跨过多个确认期限仍不迁移，只在end产生一个空final，不依赖文字更新或HTTP健康。
3. 重放文本不一致明确失败；同一偏移多个修订不能按offset删掉；次数、容量等待、并行/全局PCM及预留回滚有界。
4. 新段输入后从下一段起点恢复，末段final已提交但EOF失败/不返回时保留末段重建，final不重复。
5. 目标忙拒绝后换另一目标，不误隔离忙节点；目标已有健康会话不被取消；成功恢复后原迁移期限不再终止后续正常运行。
6. owner被另一流Decode屏障阻塞时，已释放段的Fence仍须等待owner，不绕过卡住的执行链路。
7. 真实WebSocket→Gateway→TCP gRPC可控Worker错误后换RPC，客户端保持原会话、连续结果seq、原ACK和一次final；物理Send直方图计4次实际发送（包含重放），不是2次actor交接，释放后PCM/迁移gauge归零。
8. 迁移准备Ready被屏障阻塞时，真实WebSocket仍可断线恢复至同一逻辑场和新generation，或显式cancel确认并归零。客户端恢复不额外创建Worker RPC。

根模块首次并行race出现帮助子进程5秒退出期限失败，隔离后两项通过，未修改这些断言，环境根因未确认。随后完整串行回归发现新CLI的默认WorkerCapacity污染旧配置值比较，已修复实现为只在迁移模式保存该值，保留旧测试原预期；修复后的Gateway CLI完整race及相关组件复验通过。最终完整回归结果记录于本节后续更新，不把中间失败隐去。

本单元没有加载新真实模型、没有SIGKILL/STOP测量，也未产生恢复P95/迁移成功率或迁移开启后的容量数据。既有12路基线不能自动套用到新增Fence/日志/重放负载。后续为真实小拓扑链路/误判与故障注入，再按预登记决定10路分组实验；Gateway自身故障、过载迁移和动态节点重入仍不在本轮。

## 本单元完成

根模块最终完整`go test -race -p 1 ./...`通过，Sherpa最终完整默认race通过，两模块vet通过，asrload 99项Python检查通过。整模块通过后补充的固定段final-origin严格校验已由相关定向race复验；Source未CloseSend时不能接受INPUT_END结果。日志与最终源码摘要见[可控验收证据](../experiments/results/worker-failover-controlled-2026-11-29/README.md)。先前CLI失败及修正均保留，不以通过次数作为迁移业务收益。

第二实施单元已收口：默认关闭的可控Worker迁移闭环、CLI装配及资源/取消/恢复所有权已接通。下一单元为真实新协议小拓扑、正常执行确认开销/误判以及SIGKILL、SIGSTOP/CONT注入；先校准再固定更大规模分组判据。本单元不报告真实恢复P95或生产可用率，不自动宣称迁移开启后仍支持既有12路门槛。
