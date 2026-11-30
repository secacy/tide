# 真实 ASR 多流实时筛查

2026-11-30新增迁移可靠性评估的**计划/汇总入口**，设计与实施进度见[评估方案](../../docs/worklog/2026-11-30-failover-reliability-design.md)。它尚不启动模型或注入故障；不要将400次计划理解为已执行。

```sh
python3 experiments/asrload/failover_reliability.py plan > /tmp/failover-plan.json
python3 experiments/asrload/failover_reliability.py summarize \
  --plan /tmp/failover-plan.json --observations /path/to/observations.json
```

观测文件包含 `plan_sha256`（完整计划规范JSON的SHA256，由工具`fingerprint`生成）及`trials`。每项包含唯一`id`、`outcome`（success/failure/invalid）、失败/无效`reason`、显式布尔`healthy_pass/pacing_pass/window_matched`，以及`timings`中的五项秒数：`detection_seconds/target_ready_seconds/catchup_seconds/first_new_result_seconds/result_gap_seconds`。每项时间为`{"status":"measured","seconds":0.5}`，或带reason且无seconds的`missing/failed/not_applicable`状态。阶段计时含义与静音规则以方案为准；不允许将区间估计伪装成精确标量。执行器适配和阶段分解仍待实现。

比较按场加载 A、多 Worker 常驻 B、单模型共享 C。使用生产 Worker 独立进程、程序化配置本地容量的生产 Gateway，以及真实 TCP/WebSocket；Gateway 和客户端同在驱动进程，成本单列。参数与取舍见 [M4 设计](../../docs/worklog/2026-11-23-multistream-load-design.md)。

```sh
python3 -m unittest discover -s experiments/asrload -p 'test_*.py'
python3 experiments/asrload/run.py --model-dir /path/to/pinned/model \
  --output /tmp/tide-stream-screen-new --levels 1,2,4,8,16,32
```

需要固定 macOS/cgo SDK 和已验证模型，保持电脑唤醒。输出目录须不存在。工具复制工作区 Go/模块源码，包括未提交的共享执行器，并构建非 race Worker 和测试驱动；记录源码、依赖、输入/模型/程序及工具摘要，不使用不含共享实现的 HEAD。不会复制凭据或本地协作约定。

每个点先完整 fast 预热，再同步发起 N 场 20 秒实时音频。A 正式场仍重新加载。各客户端统一 1MiB/256 块缓存；失败不补场。共享首个未达标点后停止扩大，独立模型拓扑根据前一档实测的每路 RSS 做 8GiB 启动前预检（估算仅作实验停止依据，绝不是实测容量），运行中有相同 RSS guard。

保留逐场结果/锚点延迟、单流最坏值、Gateway 到 Worker 的音频 SHA/终态、每 500ms 的原始 Prometheus、采样跨度/时钟质量、Worker 和驱动资源以及完整 stdout。`summary.json` 包含全部成功、失败和跳过点。`reference.json` 使用首个单流预热完整快照；后续所有预热/正式成功场均逐条对照，输入一致不代表准确率验证。

普通 partial 和输入结束 final 分开计算精确 nearest-rank 分位数。排队/Decode+快照使用原始固定标签直方图，不能与纯原生 Decode 或精确逐条样本混称。RSS 在同轮求和再求最大值，CPU 用共同采样窗口的累计增量计算；RSS 含共享页，不能当作不重复的物理内存。跨目标采样存在跨度，超过 250ms 判质量无效。

这是同步短场筛查。正式稳定容量仍需边界细化、持续到达、多波及长分段观察；不能把单波所有成功写成生产稳定承载能力。

首轮 1/2/4/8 路已运行，全部数据、两个工具失败与独立复算见[实测报告](../../docs/experiments/results/multistream-screen-2026-11-23/README.md)。`report.py <collection-dir>` 可在不改变判据的前提下追加直方图/运行时诊断。

## 边界重复与两个共享模型

```sh
python3 experiments/asrload/boundary.py --model-dir /path/to/pinned/model \
  --output /tmp/tide-stream-boundary-new
```

固定21个点：4/5/6/7/8路各三波，再在总8路下对8个resident模型、1个shared模型和2个shared模型做两轮交叉。每点都是新进程、独立预热及正式波，不代表同实例长时稳定性。普通SLO失败仍继续完成登记点；工具/采样质量失败则停止且不补场。

`summary.json` 保留逐波原判据与逐流P95检查，`aggregate.json` 报告各波范围及全部波通过情况；不将多波结果汇总成一条好看的P95。推荐条件额外要求每场P95都≤100ms。显式多Worker组在load夹具中配置已有shared Worker和本地池容量，生产执行器不变；新增元数据和RPC分布观测，不增加透明重试或迁移。

`tools/` 保存本轮实际Python源码，`source/` 保存Go源码；固定参考来自上一轮摘要核对通过的归档。`report.py` 支持按 `point` 定位重复波的原始采样。具体顺序、保护和解释边界见[本轮设计](../../docs/worklog/2026-11-23-multistream-boundary-design.md)。

本轮21点已完成，边界、双模型部署、不利基线尾延迟及独立复算见[重复与部署报告](../../docs/experiments/results/multistream-boundary-2026-11-23/README.md)。

## 同实例持续运行

```sh
python3 experiments/asrload/sustained.py --pilot --model-dir /path/to/pinned/model \
  --output /tmp/tide-stream-pilot-new
python3 experiments/asrload/sustained.py --model-dir /path/to/pinned/model \
  --output /tmp/tide-stream-sustained-new
```

pilot独立跑4秒短尾，正式运行约八分钟且不重启两个shared Worker/Gateway：五波8路短场、每4秒发起的20/40秒混合会话、8条120秒流、后续新场。按20秒换段；整场上限120秒，保留预算仍1MiB/256块。开放到达按固定时刻发起，不因上一场未结束而推迟计划；实际并发另报，不能称恒定8路。

独立单流参考在另一个已退出的进程生成，避免参考模型污染驱动RSS。每场结果独立落盘，终态RPC记录定期归档并清引用；内存中不累计全部历史。采样全程连续，无强制GC，报告各空闲期真实槽/预算归零及RSS/heap/goroutine趋势。`sustained_analysis.py`独立复算每phase、每会话和每20秒输入窗口，区分普通partial、分段刷新与输入结束刷新；分段final不等于整场completed。

计划、全部通过门槛与限制见[持续运行设计](../../docs/worklog/2026-11-23-multistream-sustained-design.md)。一次有限观察不能证明任意长时无泄漏，重复固定音频也不代表真实问诊识别质量。

一次约八分钟正式观察已完成，完整性及复用通过，严格性能门槛未全过；轻微会话越界和末尾发送节奏问题均保留，见[持续运行报告](../../docs/experiments/results/multistream-sustained-2026-11-23/README.md)。下一步先定位负载发送滞后，再判断容量与延迟余量。

## 发送滞后诊断与进程隔离

```sh
python3 experiments/asrload/pacing.py --pilot --model-dir /path/to/pinned/model \
  --output /tmp/tide-pacing-pilot-new
python3 experiments/asrload/pacing.py --model-dir /path/to/pinned/model \
  --output /tmp/tide-pacing-pair-new
```

pilot先比较正常合进程与注入75ms源读取延迟的分进程组，验证事件关联和分解。完整诊断固定combined、split各一次，复用持续观察的相同完整到达计划，约16分钟；旧失败不替换，未复现也不宣称修复。

每场8192个固定字段事件，按offset关联Read起止、采集计划/完成、音频Write起止，验证重算最大落后与生产客户端计数一致；不记录PCM、文本或握手凭据。分进程组分别抓取客户端和Gateway的指标，PID校验防止“逻辑隔离”冒充实际进程隔离。Gateway控制端点仅属于回环测试夹具，不修改生产公开API。

末尾probe期间采集Go runtime trace，combined共享runtime一份、split两份。`pacing_runtime.py`用同进程anchor关联STW范围和writer状态；重叠不证明因果，跨进程不相减独立epoch得到单向网络耗时。Go工具若未预装，可用匹配的已安装Go源码在临时目录构建：

```sh
go build -o /tmp/tide-go-trace cmd/trace
python3 experiments/asrload/pacing_runtime.py /tmp/tide-pacing-pair-new \
  --trace-tool /tmp/tide-go-trace
```

实际源码、模型/程序身份、原始事件及trace全部保存。设计与解释限制见[发送诊断方案](../../docs/worklog/2026-11-23-client-pacing-diagnostic-design.md)。诊断带有观测开销，不能替代无诊断开销的容量结果。

完整对照已完成，分进程组在固定到达阶段出现七个约56ms迟到块，主导区间为计划到Read开始；实际异常没有落在末尾probe的runtime trace中，尚未确定根因。见[诊断结果](../../docs/experiments/results/client-pacing-diagnostic-2026-11-23/README.md)。

补充的 `--flight` 开关只在测试夹具中启用Go循环trace：客户端首次实时Write落后超过50ms时，等待一秒后保存一份快照。期望保留前五秒，运行时目标16MiB；二者是Go API提示而非严格内存或历史长度保证，必须检查实际覆盖。磁盘输出硬限16MiB，超限视为无效诊断。常开trace增加观测开销，与此前未启用flight的完整对照分开解释。

```sh
python3 experiments/asrload/pacing.py --pilot --flight --model-dir /path/to/pinned/model \
  --output /tmp/tide-flight-pilot-new
python3 experiments/asrload/pacing_runtime.py /tmp/tide-flight-pilot-new \
  --trace-tool /tmp/tide-go-trace
```

75ms注入已验证自动触发、硬文件预算和异常前后覆盖；这不是对实际56ms异常根因的复现。分析器将trace未覆盖的迟到块显式列出，不用“未观察到STW”解释没有记录的时段。

## 读取协程与独立心跳诊断

2026-11-26新增测试源 `pacing.read` 日志，将每场source goroutine与逐块时间线精确关联；源、writer的Waiting/Runnable区间分别列出。无需更改生产客户端计时器、协议或Worker执行器。`Running`也可能包含线程未获得CPU的时段，不能直接等同于连续计算。

```sh
python3 experiments/asrload/pacing.py --pilot --flight --heartbeats --topology split \
  --model-dir /path/to/pinned/model --output /tmp/tide-source-pilot-new
python3 experiments/asrload/pacing.py --arrivals-only --flight --heartbeats --topology split \
  --model-dir /path/to/pinned/model --output /tmp/tide-source-arrivals-new
python3 experiments/asrload/pacing_runtime.py /tmp/tide-source-arrivals-new \
  --trace-tool /tmp/tide-go-trace
```

`arrivals-only`只保留原8场fast预热和40场固定到达，各阶段空闲5秒；这是独立诊断，不替换先前的完整持续观察。`--heartbeats`只允许短pilot或此固定到达profile，避免超过每进程32768点预算。客户端和独立Go进程每10ms记录实际执行时间，结束后落盘并等待退出；不同PID必须验证。独立心跳进程未纳入原有Worker/Gateway资源指标，不拿本轮计算部署总成本或稳定容量。

各心跳间隔在自身单调时钟上计算；用相邻客户端心跳夹逼将本进程异常窗口近似映射到同机墙钟，记录累计偏差及相邻wall/mono差，后者超过5ms则禁用跨进程窗口关联。缓慢校时不等于一次暂停，两进程共同迟到也不是OS暂停的充分证据。只有异常快照真正覆盖时，才能分析该次source状态；无触发如实报告，不补跑直到出现异常。

## 两模型各四流的历史余量复盘

`margin.py`从固定摘要的两份历史归档离线复算三组15波同步8路数据，核对原摘要及非测试源码、模型/输入，按完整空闲采样括号计算逐Worker命令分布。检测波内计数倒退、缺失目标/桶、桶布局变化和排队/执行分母不一致；不改原性能判据。

用法、排队成本、粗时间窗口及无法逐响应归因的限制见[余量报告](../../docs/experiments/results/multistream-latency-margin-2026-11-26/README.md)。命令桶P95与响应精确P95不能相减；decode_snapshot不是纯原生Decode，平均owner执行壁钟占比也不是CPU利用率。Ready自身执行微秒、等待毫秒是候选合并轮转的依据，尚不是已验证优化收益。

## 同一结果的命令链

```sh
python3 experiments/asrload/command_chain.py --model-dir /path/to/pinned/model \
  --output /tmp/tide-command-chain-new
```

先独立生成参考，再用测试驱动的两个独立gRPC Worker各4流：8场fast预热、一波8×20秒实时输入。使用真实Worker/Executor/原生适配器；不经过Gateway/WebSocket，也不增加生产协议或CLI选项。每RPC元数据显式绑定诊断ID与局部命令观察器，不靠到达顺序猜会话。无音频/文本事件最多8192条/RPC，完成后落盘，取消/预算丢弃必须标明。

`command_chain.link_case`按InputAnchor关联块/EOF，逐结果累计真实命令前缀；多个结果前缀可重叠，不能再求和当CPU成本。不同进程仅比较对应持续时间，不相减绝对时钟；Worker Send可能和客户端Recv重叠，不重复整体扣减Send。缓存Result没有额外命令。原始数据与首次模型资源恢复失败均保留，详见[配对结果](../../docs/experiments/results/result-command-chain-2026-11-26/README.md)。

## 融合开关同构建对照

```sh
python3 experiments/asrload/fusion.py --model-dir /path/to/pinned/model \
  --output /tmp/tide-fusion-comparison-new
```

同一冻结非race构建按off-1、on-1、on-2、off-2固定顺序执行，各点新建两个shared Worker各4流，独立8场fast预热及8场20秒实时输入。夹具通过生产parseConfig/sharedLimits传递`-fuse-accept-ready`，Worker就绪记录回显实际模式，分析器检查两实例均匹配配置。只改变开关，原始失败保留，不补场。

新版命令链分析将accept和accept_ready都计入输入事务排队；Ready列仅指独立Ready命令。正式命令次数从原始事件去重，不把共享结果前缀累加。报告逐场partial P95/P99、final最大值和发送质量；同构建两对对照资格、机制次数及全部响应判据分别保留。详情见[预登记方案](../../docs/worklog/2026-11-26-accept-ready-fusion-comparison.md)。观测策略相同，但命令少时回调也少，差值含观测开销变化；不能当作无埋点的纯算法收益或网关稳定容量。

四点已完成，命令机制/完整性有效，但两对P95均未下降，全部反证及等待转移见[对照结果](../../docs/experiments/results/accept-ready-fusion-2026-11-26/README.md)；未追加跑到出现收益。

## 原生线程与响应余量

```sh
python3 experiments/asrload/thread_sweep.py --model-dir /path/to/pinned/model \
  --output /tmp/tide-thread-sweep-new
```

固定两模型各4流、融合关闭，同一构建按2/1/4/4/1/2线程执行；每点独立预热后跑8场20秒实时输入。默认产品配置不变。逐场检查参考快照、命令身份、实际配置、清理与发送质量，再比较partial/final、唯一Decode+快照命令耗时及排队。

夹具提供本地进程指标端点，正式波次前后每500ms采样两Worker的CPU/RSS；报告实际资源窗口及采样质量，缺失/回退/时间缺口不插补。CPU是累计CPU增量/单调窗口，RSS是采样峰值。见[预登记与取舍](../../docs/worklog/2026-11-27-native-thread-margin-design.md)。这是直接gRPC短波次，不报告Gateway或持续容量。

## 每模型3/4流的延迟余量

```sh
python3 experiments/asrload/admission_margin.py --model-dir /path/to/pinned/model \
  --output /tmp/tide-admission-margin-new
```

固定两模型、各2线程、融合关闭，按4/3/3/4流固定顺序运行；各点按本点并发数fast预热后，发送同步20秒实时输入。不修改产品默认名额。夹具默认仍为每Worker4流，显式环境变量`TIDE_CHAIN_STREAMS_PER_WORKER`支持1～4；请求数、实际Worker名额及两阶段/两实例的原始记录必须一致，分析器拒绝漏场或假配置。

沿用逐场100ms P95门槛，并单独报告20ms余量目标（最慢会话P95≤80ms）。两对均增加余量、3流两点均达目标且质量有效时，才选为6路持续验证候选。CPU总量和均摊每流分别报告；6路比8路少承载25%，不能称同负载提速。条件、权衡及失败保留规则见[预登记](../../docs/worklog/2026-11-27-stream-admission-margin-design.md)。

4/3/3/4四点已完成，3流两次余量均超过20ms，较对应4流增加10.25/17.34ms，但总承载8→6路。4流本轮也达到余量目标，第一对P99还反向变大；全部证据、代价及候选边界见[结果报告](../../docs/experiments/results/stream-admission-margin-2026-11-27/README.md)。产品默认名额未变。

## Gateway持续6/8路验证

```sh
python3 experiments/asrload/gateway_margin.py --model-dir /path/to/pinned/model \
  --output /tmp/tide-gateway-margin-new
```

同一冻结构建，split客户端/Gateway，两个常驻Worker，按每模型4流后3流各观察一次。各组同步三波短场、18场相同开放到达、120秒长流与新场probe；开放到达每6秒一场，计划峰值5，避免将6路预期准入拒绝混成处理能力失败。同步阶段占满各自6/8个名额，总承载不同，不能称同负载优化。

沿用逐场门槛，另核对长流每20秒窗口及20ms余量目标。实际Worker/Gateway上限和四进程身份、每期名额/缓存归零、模型只初始化一次、源/结果完整性、时序与采样质量均保留。启用异常flight与probe trace，不因未通过就补跑。`--pilot`只跑独立3流装配短测，不用于性能结论。详见[预登记与取舍](../../docs/worklog/2026-11-27-gateway-sustained-margin-design.md)。

本轮pilot及8/6路正式观察已完成，两组约6分钟且所有门槛通过，最坏会话/窗口P95为79.62/71.87ms。保留8路候选与6路余量备选，全部资源/阶段/窗口及原始证据见[持续验证报告](../../docs/experiments/results/gateway-sustained-margin-2026-11-27/README.md)。不是容量上限或旧失败修复的证明。

## 真实8路停止/恢复隔离

```sh
python3 experiments/asrload/isolation.py --model-dir /path/to/pinned/model \
  --output /tmp/tide-isolation-new
```

客户端/Gateway/两Worker四进程，全程同一两模型，固定预热、正常基线、单场停止、单连接2秒断网恢复及新场probe。该冻结实验构建早于显式cancel，夹具采用客户端context停止后观察10秒恢复保留，再核对本地/真实Worker空额并发起一次替代；后续新增cancel不改变此历史测量。断网目标恢复原RPC，其余7场不重连；目标自身的秒级迟到独立报告。

不同输入由固定PCM的0～8秒移位产生，各自独立参考；通过完整或连续前缀SHA逐场匹配RPC/Worker，不能用全局完成数替代隔离证明。健康流逐场/逐段及故障前后短窗口分别检验，实际恢复和名额复用时间单列。参见[预登记](../../docs/worklog/2026-11-27-multistream-isolation-design.md)。不修改产品协议、调度或名额默认值。

一轮真实隔离已完成：功能完整性通过，取消遵循10秒保留，恢复保持原RPC；但健康流局部P95=118.86ms，严格时延未全过。初版无重连分析器的重放误判已离线修正，未重跑模型。原始/初版/修订结果均可复算，见[完整报告](../../docs/experiments/results/multistream-isolation-2026-11-27/README.md)。

## 旧隔离数据的长尾定位

```sh
python3 experiments/asrload/isolation_tail.py \
  --archive docs/experiments/results/multistream-isolation-2026-11-27/collection.tar.xz \
  --output /tmp/tide-isolation-tail-new
```

固定归档SHA并先独立核验原测量/修订分析；只读源时序、结果、RPC归属和Prometheus，不启动模型。扫描全部正常普通partial，逐条对齐触发块及同输入对照。用同事件墙钟/单调锚点关联宽metrics窗口，报告慢命令桶增量、GC/分配/CPU以及未关联区间；这些都是粗关联，不能当作逐请求队列/Decode分解。方案见[离线定位登记](../../docs/worklog/2026-11-27-isolation-tail-review-design.md)。

离线复盘已完成：1344条正常partial中8条>100ms，正常基线已有4条；两条导致失败的结果在客户端Write返回后等待约120ms，同Worker宽指标窗有慢命令，但尚不能逐请求归因。全部对照、时钟校准与反向检查见[分析结果](../../docs/experiments/results/isolation-tail-review-2026-11-27/README.md)。

## 完整Gateway逐RPC命令链

```sh
python3 experiments/asrload/gateway_command_link.py --model-dir /path/to/pinned/model \
  --output /tmp/tide-gateway-command-link-new
```

复用原8路隔离负载，测试观察客户端显式附加非敏感RPC元数据，Worker测试子进程复用生产shared装配并记录Recv/命令/Send。每Worker上限24个诊断RPC、每RPC8192事件；默认旧夹具不附加元数据，生产协议/CLI不改。完成后用ID和输入SHA同时关联，正常结果和受扰恢复目标分开，停止目标保留前缀/Canceled。

Worker本地队列/执行间隔与客户端整体间隔按同结果关联，剩余是传输/Gateway/接收调度的合计，不叫纯网关开销；Send可与接收重叠。只做一轮，未出现长尾也不能说旧失败已修复。条件和取舍见[预登记](../../docs/worklog/2026-11-28-gateway-command-link-design.md)。

本轮全链路关联已完成：41个RPC、33,799命令、1,709条完整会话结果核对；正常普通partial P95=71.01ms、最大89.60ms。未复现旧118.86ms，不能声称已修复。当前样本的排队/执行分解、分类分布和独立复算见[报告](../../docs/experiments/results/gateway-command-link-2026-11-28/README.md)。

## 离线相位与自然批机会

整机短时阶梯入口：`python3 experiments/asrload/host_screen.py --model-dir /path/to/pinned/model --output /tmp/tide-host-new`。固定每模型4流/2线程，总4～32路，首个越界或无效点停止；driver含客户端和Gateway，不能直接报告稳定整机容量。首次4/8路结果、停止原因与独立复算见[首轮报告](../../docs/experiments/results/host-capacity-screen-2026-11-28/README.md)。

完整分进程基线入口：`python3 experiments/asrload/host_baseline.py --model-dir /path/to/pinned/model --output /tmp/tide-host-baseline-new`。一次执行每模型2/3/4流选择、固定流数的Worker阶梯、整数边界细化及最多两个持续候选；选型保留20ms余量，原100/200ms门槛不变。客户端、Gateway及每个模型分别独立进程，但仍同机。持续候选含两波同步20秒、固定到达20/40秒混合输入、120秒分段流及后续新场，阶段后检查缓冲、队列、逻辑名额归零和最终模型关闭。完整单元的规则见[设计](../../docs/worklog/2026-11-28-host-capacity-baseline-design.md)。

`--resume`只用于离线分析修复后继续同一冻结实验：先核对程序/源码/模型/输入/参考摘要；完整已测点须计划一致才可重算，残缺点拒绝覆盖，不重新测量已完成点。原工具与各次修订工具分别保留；不能用它反复替换性能失败点。新实验使用新目录。

```sh
PYTHONDONTWRITEBYTECODE=1 python3 experiments/asrload/phase_alignment.py \
  --archive docs/experiments/results/gateway-command-link-2026-11-28/collection.tar.xz \
  --output /tmp/tide-phase-new
```

固定源SHA，先运行原归档的纯离线验证，再以同Worker公共epoch重建命令排队、执行区间覆盖及实际Decode开始时已经排队的其他Decode。客户端同块序号Write跨度单独计算；不跨进程直接相减，不把机会快照当批调度仿真。输出新目录及冻结analyzer，`--verify-output`可只读独立复算，均不启动ASR。

一次离线分析已完成：正常baseline/probe的1,200组输入中99.08%在5ms内写出，但1,512次普通Decode开始时仅15.48%有其他已提交Decode候选。排队主要被其他流的Decode执行覆盖，仍不能确定调用内CPU或固定开销。详见[结果与解释边界](../../docs/experiments/results/phase-alignment-2026-11-28/README.md)及[分析前方案](../../docs/worklog/2026-11-28-phase-alignment-design.md)；下一项批接口隔离正确性探针，尚未改变产品调度。

Worker故障迁移前置重建入口：`python3 experiments/asrload/replay_contract.py --model-dir /path/to/pinned/model --output /tmp/tide-replay-contract-new`。冻结构建后用两个独立真实CLI Worker交换来源/目标，按原切块从段起点新建RPC重放；8类场景×2方向，逐条校验原始快照、已观察修订前缀与final，包含跨段800B首块、静音/空final及目标已有健康流。只证明固定条件下重建契约，不执行生产迁移、不声称Send是执行确认。首次完整结果和可搬移复算见[报告](../../docs/experiments/results/segment-replay-contract-2026-11-29/README.md)。

## 真实 Worker 故障迁移小拓扑

```sh
python3 experiments/asrload/worker_failover.py --model-dir /path/to/pinned/model \
  --output /tmp/tide-real-worker-failover-new
```

固定四档：关闭迁移正常、开启迁移正常、SIGKILL、SIGSTOP/CONT。两台shared CLI Worker各2名额；victim和不同输入的healthy各30秒，目标保留一个空额。Gateway独立进程，父driver只对本次自建来源进程发送信号，清理时必先CONT。新协议真实Start/Ready、revision、Fence和原切块逐条留证；正常对照有效后才执行故障。按预登记门槛在首个无效档停止，保留失败，禁止覆盖既有点。

`--continue-collection`仅用于离线工具修正：原冻结构建、初版工具、初版summary/stop和已测点保留；修订工具另存，先重算已有点，仍失败则停止，只运行从未开始的点。运行时/产品缺陷修复须新建实验目录。采样器在注入后明确标记来源不可用，不让暂停来源的HTTP超时污染健康目标的采样。

离线复算使用归档内的对应分析版本：`python3 analysis-tools/worker_failover.py --output /path/to/unpacked/collection --verify`（没有离线修订时用`tools/`）。核验原源码/工具/输入及manifest，再从RPC、客户端、信号、状态和metrics重算；不加载模型。检测与追赶为父时钟的采样区间；Fence为Gateway进程内配对等待；新有效结果必须超过原RPC观察到的结果前沿。单次故障不输出恢复P95，不将RPC总输入字节或Send成功误写为纯历史重放/模型处理确认。

本轮四档已完成并搬移离线复算通过：KILL故障→确认追赶约351～371ms，STOP约3.714～3.735s；两次均完整接续，健康流未越本轮门槛，但STOP受影响流部分结果最大迟到2.7565s。完整计时边界、初版null分析错误及全部数据见[报告](../../docs/experiments/results/real-worker-failover-2026-11-29/README.md)。只有2次注入，不统计恢复P95，也不沿用未开启迁移的容量承诺。

## 带余量的双会话 Worker 故障迁移

```sh
python3 experiments/asrload/loaded_failover.py --model-dir /path/to/pinned/model \
  --output /tmp/tide-loaded-failover-new
```

先冻结构建、生成10份输入的独立20/50或70/120秒参考，再按[固定计划](../../docs/experiments/loaded-worker-failover.md)运行6台/10路和5台/10路正常闸门。前者还计划同输入混合正常波；正常闸门通过后才执行2个关闭代表对照及5窗口×2故障。每个故障使用新6模型拓扑、保留两个分散空额，来源承载两场；八场健康流比victim多运行20秒。STOP在两种模式均固定15秒，仅对夹具自建PID注入，最终CONT和回收。

RPC按原音频指纹关联case/阶段/尝试，采集全部进程；65536事件/64MiB观察上限、Worker RSS/输出目录保护、原PCM/修订预算与期限独立。暂停来源不再HTTP采样，但本地OS RSS仍覆盖它。边界前Send/CloseSend使用测试包装器50ms以内的单次注入gate，不伪造结果或错误；精确事务竞态由可控测试证明。默认原四档不改变。

遇到第一项正常、质量、完整性或健康流SLO失败则保留并停止，不自动降低负载或重试。离线验证：`python3 offline-tools/loaded_failover.py --output /path/to/collection --verify`（没有最终离线工具版本时使用`tools/`）。核对源码/工具/输入/manifest并从所有原值重算，可失败且与原失败一致；验证通过不代表实验门槛通过。

首轮仅运行6Worker正常120秒波：完整性/结果SLO通过，但3场首次音频写入最大排期落后约66ms，超过50ms，按规则未继续混合波/探针、5台或故障。具体状态和可用证据见[首轮报告](../../docs/experiments/results/loaded-worker-failover-2026-11-29/README.md)。该档未形成合格容量点或新的真实故障恢复数据，逐块排期诊断仍有观测缺口。

## 带负载客户端排期与资源采集隔离

```sh
python3 experiments/asrload/loaded_pacing.py --model-dir /path/to/pinned/model \
  --trace-tool /path/to/matching/go-trace --output /tmp/tide-loaded-pacing-new
```

复用已核验的10份独立参考和原6Worker/10路120秒负载，重新冻结Go/工具，固定inline、external、external、inline四档。仅移动资源HTTP/OS RSS/落盘采集任务；状态轮询两组均留在客户端，并分别记录。inline采集器PID等于driver，external必须是独立PID；资源alias不得重复累加CPU/RSS。旧失败保留，不自动继续故障计划。

逐块保存计划、Read和Write，重算最大落后须等于客户端原值；每场8192事件，状态与资源各独立8192事件。两组同开flight recorder，只捕获每进程首次>50ms快照（16MiB硬限），不因未复现增加档位。快照落盘本身可能影响之后的事件，因此首次触发及后续计数区分解读。

`--verify --output /path/to/collection --trace-tool /path/to/matching/go-trace` 可从原始轨迹重新解析runtime并复算；不提供trace工具时只核验已保存的runtime-analysis及全部摘要，不能称重新解析原始trace。跨进程资源操作不直接与客户端monotonic epoch相减；同进程操作交叠也不独立证明根因。[预登记](../../docs/worklog/2026-11-29-loaded-client-pacing-design.md)。

本轮四档已完成：最大发送落后14.62/40.61/18.81/21.57ms，48,000块逐块关联有效，未复现旧66ms；根因未定，未因无复现追加档位，原失败保持。完整条件、区间分解与复算见[诊断报告](../../docs/experiments/results/loaded-client-pacing-2026-11-29/README.md)。独立采集当前只覆盖无故障诊断，不直接用于真实STOP/KILL。

## 回迁移主线的正式验证

```sh
python3 experiments/asrload/loaded_validation.py --model-dir /path/to/pinned/model \
  --trace-tool /path/to/matching/go-trace --output /tmp/tide-loaded-validation-new
```

执行原14点完整计划，观察开关不会选择ABBA单波模式：6台120秒/混合/probe、5台120秒/probe通过后才进入原故障窗口。资源采集沿用inline，首次非预期>50ms留flight快照；fast probe和故意断网目标只留完整时序，不占用健康迟到快照。阶段独立case ID、每场8192事件，资源/状态整档各16384事件，测量前固定预算。

重连分析保留每offset首次Write，包括失败尝试；后续重放次数另列。关闭对照的失败目标仅核对已写连续前缀，尾部未发送不冒充丢测量；实际失败和原始事件仍保存。`--verify --output /path/to/collection --trace-tool /path/to/matching/go-trace` 核验冻结身份并从原始trace重解析，或在无工具时只核验已有runtime分析。设计见[回主线方案](../../docs/worklog/2026-11-29-loaded-failover-return-design.md)。每次新目录，首个原门槛失败停止，不重跑替换旧失败。

仅对外部进程中断且尚未产生run.json的下一点，可在确认原夹具进程全部退出后使用同一命令加`--continue-interrupted POINT`。入口核验已通过结果和源码/工具/二进制/模型/音频身份，将部分目录和日志保留在interruptions中，再以新进程重做该未完成点；已有失败、完整点或终态计划均拒绝继续，不能借此反复替换不利结果。续跑工具单独保存于offline-tools，初版工具保留。

正式首轮已按停止规则收口：6/5台完整正常前置通过；八档开启迁移的16场均完整恢复，但end/STOP的发送排期和健康局部延迟越界。12个完整点为11通过/1未通过，resume两档未执行。首次flight快照有效；离线解析统一使用Go1.26的`-d=parsed`，旧参数错误及修订保留。见[结果与搬移复算](../../docs/experiments/results/loaded-failover-validation-2026-11-29/README.md)。

## 故障档长尾离线复盘

`loaded_tail_review.py --archive /path/to/pinned/collection.tar.xz --collection /path/to/extracted/collection --output /tmp/review.json`校验固定原归档和完整manifest后，扫描健康普通partial，关联触发块/实际RPC/唯一结果，比较各进程内部时长；不相减跨进程epoch。回调晚于记录接收须单列，Send与Recv允许交叠，歧义匹配拒绝。它不启动模型或改变原判据。6780条中唯一越界与故障前五块的分离分析见[报告与工具冻结](../../docs/experiments/results/loaded-failover-tail-review-2026-11-29/README.md)。

## 完整负载的逐RPC命令采集（尚未实测）

Go夹具plan新增`observe_commands:true`，须同时`observe_pacing:true`、不选择单波`diagnostic`，默认关闭。它选择测试驱动内的生产shared assembly，warm身份与业务物理RPC分开；业务ID在Gateway bindings的`diagnostic_id`保存，同Worker迁移新RPC另取ID。Worker停服后在其目录保存`rpc-*.json`/`warm-*.json`，包含epoch/base、原始输入摘要及命令/控制/文本发送事件；只有文本帧推进结果序号，segment/revision用于重放关联。KILL源的内存历史可丢失，不能补造。

每Worker最多16个RPC、每RPC16384事件，完整历史留在内存直到handler join后统一写盘；这属于带诊断开销的配置。新增`result-anomaly/`与原发送快照独立，首次健康普通partial>100ms触发，使用真实receivedAt和首发时间；每个触发各16MiB硬限，共用环串行WriteTo。`quality.json`记录首次结果快照前未知/失败首发，非零不能当未越界。Gateway ready新增`rpc_epoch`锚点。

当前只完成采集接线/可控测试，`loaded_validation.py`仍执行原观察计划，不会自动打开新开关或重跑矩阵。下一项先登记单点诊断并适配新schema分析，再冻结新构建做一次观察；不要用旧命令链解析器直接把Ready/FenceAck当文本。设计和边界见[工作记录](../../docs/worklog/2026-11-29-loaded-command-link-design.md)。

## 单点end/STOP命令链诊断

`loaded_command_diagnostic.py --model-dir /path/to/pinned/model --trace-tool /path/to/matching/go-trace --output /tmp/new-command-diagnostic`只冻结并运行一次新诊断配置，不循环原14点。新Worker schema按物理ID/完整PCM/控制/段revision核验后，分解健康普通partial的本场命令前缀；拒绝跨触发边界、身份混用和记录丢失。当前只预登记end/STOP，不将源取消前缀视为正常EOF。

`--output /path/to/extracted/collection --verify --trace-tool /path/to/matching/go-trace`可用归档的最终offline-tools重算。初版工具和同数据分析修正分开保存；旧普通Worker JSON日志仍严格解析，只有ObserveCommands接受指定Go测试成功包络，未知行或FAIL拒绝。

[本次结果](../../docs/experiments/results/loaded-command-diagnostic-2026-11-29/README.md)：32历史/30183命令、678健康partial关联有效，本次原判据通过、未复现旧长尾，无正式异常trace。已按计划收口，不自动追加轮次或补原resume两档。

## 客户端恢复与Worker迁移的独立覆盖

`resume_migration_overlap.py --model-dir /path/to/pinned/model --trace-tool /path/to/matching/go-trace --output /tmp/new-overlap`冻结并依次执行natural-kill/natural-stop/controlled-kill/controlled-stop；首个原判据/证据失败即停，不补跑。自然档拒绝恢复5秒；受控档在HTTP Accept前等待双Ready被持有，再以成功恢复连接的有效上行帧作见证放行，所有等待保留原期限。仅测试包装器有屏障，产品无新状态机。

`--output /path/to/extracted/collection --verify --trace-tool /path/to/matching/go-trace`重算原值、逐块关联和因果证明。不能直接相减Gateway与driver时间戳，也不要求客户端上行必须晚于Ready Write返回。完整条件、四档成功及原失败边界见[报告](../../docs/experiments/results/resume-migration-overlap-2026-11-29/README.md)。
