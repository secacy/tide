# 测试与实验运行

从仓库根目录执行。需要项目 go.mod 指定的 Go 工具链；Python 工具测试使用 Python 3 标准库。首次运行需能取得 Go 依赖，离线环境应提前准备缓存。Makefile 沿用调用方的 Go 环境，不固定机器上的缓存路径。

## 日常入口

| 命令 | 范围与用途 |
| --- | --- |
| `make test-fast` | audio 与 workerpool 两包，快速检查排期和选择算法；覆盖范围有限 |
| `make test` | 全项目默认 Go 测试，包括真实本地 WebSocket/gRPC、进程启动、信号与清理检查 |
| `make test-race` | 全项目默认 Go 测试加竞态检测，适用于并发逻辑或公共夹具变更 |
| `make test-tools` | Python 实验编排和分析工具的正确性测试，使用合成输入及模拟依赖；不运行正式容量实验 |

Go 入口使用 `-count=1`，避免测试结果缓存；`-timeout` 是每个包的测试预算。网络和进程测试需允许本机监听及启动子进程。测试里的进程可能自行构建程序，第一次运行会更慢。

`make test-race` 使用 `-p=1` 串行运行包，减少多个包同时构建和运行 race 子进程的资源争用，代价是全量回归更慢。包内的并发场景与 `t.Parallel()` 仍按原测试运行；测试中的操作期限和断言保持原值。需要默认包并行方式时可直接执行 `go test -race ./... -count=1 -timeout=5m`。

修改单个包时可以直接限定范围，例如：

```sh
go test -race ./internal/gateway -count=1 -timeout=5m
go test ./internal/gateway -run '^TestGatewaySelectorNilContract$' -count=1
```

当前没有基于 build tags 或 `testing.Short()` 的完整单元/集成分层。`make test-fast` 只是两个明确的包，`go test -short ./...` 不会自动跳过所有网络和进程测试。默认测试也包含短时保护探测，不能仅凭文件名中的 `experiment` 判断它是否运行。

## 通用执行器生命周期（M1）

```sh
go test -race ./internal/realasr -run '^TestExecutor' -count=1 -timeout=60s
```

使用可控 SharedModel 和 synctest 事件屏障检查初始化、建流/关闭期间占位、取消回滚、旧槽隔离、自然/强制停服及共享故障通知。该定向入口不加载真实模型、不监听 TCP；完整 realasr 包仍包含本地网络测试。M1范围见 [生命周期记录](worklog/2026-11-09-real-asr-executor-lifecycle.md)；后续 [M2 命令代理](worklog/2026-11-23-executor-commands.md)与 [M3 原生接入](worklog/2026-11-23-shared-worker-integration.md)已接通，完整检查还需在独立 `workers/sherpa` 模块执行 `go test -race ./...`。

## 真实 SDK 多流可行性探针

独立 `workers/sherpa` 模块中的 `TestRealMultistreamFeasibility` 默认跳过；普通根模块测试不包含该嵌套模块。显式 runner 才加载固定模型，在七种模式、三个顺序轮次中核对顺序复用、多流交错、ready 集合批解码和调用间取消/换流。工具验证入口：

```sh
PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover \
  -s experiments/asrmultistream -p 'test_*.py' -v
```

构建、执行与独立复核见 [asrmultistream](../experiments/asrmultistream/README.md)，实际结果和批解码输出差异见[首轮评审](worklog/2026-11-09-real-asr-multistream-feasibility.md)。全部原生调用由一个 goroutine 串行发起，非实时送入；不以这组结果证明任意并发安全、硬取消或稳定容量。阶段 RSS 需允许 `/bin/ps`，不能把读取失败写成零。

## v2 显式取消

v2显式取消可定向运行：

```sh
go test -race ./internal/wsprotocol ./internal/wsclient ./internal/gateway \
  -run 'TestV2CancelWire|TestV2ExplicitCancel|TestV2ClientExplicitCancel|TestSessionCancel' -count=1
```

覆盖线格式、代次/附着资格、重复取消、唯一writer与在途结果写、确认失败/期限/停服、客户端写出与确认分离、不自动重连、多Run隔离及真实WS/TCP组合。恢复窗口设为一小时的组合检查验证归零依靠cancel；可控Engine阻塞Close，验证cancelled及Gateway本地归零不等于远端模型释放。虚拟时间/可控后端结果不作为真实模型取消耗时。详见[设计记录](worklog/2026-11-28-explicit-cancel-design.md)。

## 恢复内部组件与协调验收

第六阶段内部恢复状态、身份、注册表、控制/期限、音频输入与上传协调，以及 Worker 接收任务可以单独验证：

```sh
go test -race ./internal/gateway \
  -run '^Test(WorkerReceiver|DecodeWorkerResponse|ResultBuffer|SessionWorker|WorkerUploader|SendWithTimeout|AudioInputBuffer|AudioInputState|SessionControl|ResumableSession|SessionRegistry|ResumeState|SessionIdentity)' \
  -count=1 -timeout=45s
```

`session_worker_test.go` 主要运行实际 runWithWorker/runCoordinator，以可控 Worker I/O 验证阻塞期间控制响应、代次隔离、输入预算和清理等待。待交付与损坏结果场景直接运行协调循环；提交后回复契约使用一次性接收夹具。testing/synctest 推进虚拟时间，channel 建立事件同步，不能用虚拟时间替代可变字段的同步。

`session_worker_duplex_test.go` 运行实际上传/接收任务，验证断开期间结果保存、处理进度边界、两种完成观察顺序、发送 EOF 的最终状态、固定期限、正常完成后的结果保留与双向清理。首轮发现的取消、期限选择及输入拒绝问题已修正；相同期限与 Recv EOF 先到而 CloseSend 随后失败也有覆盖，见[双向协调验收](worklog/2026-10-06-worker-coordination.md#双向协调验收2026-10-06)。

这是内部正确性验收，没有真实 WebSocket 连接恢复或性能测量；全链路需要后续网络/故障实验。当前证据与范围见[协调验收记录](worklog/2026-10-06-session-upload-coordination.md#内部协调组合验收2026-10-06)。

`result_buffer_test.go` 串行验证结果序号、字符串副本、累计确认、读取游标和双预算；环形复用与线性队列对照，确认清理/槽位复用不改变已借出的只读值。它没有 Worker 或客户端确认接入，证据见[结果缓冲验收](worklog/2026-10-06-result-retention.md#结果缓冲验收2026-10-06)。

`worker_receiver_test.go` 验证 Worker 响应解析、唯一读取的事件顺序、无缓冲交接、取消及终态发布，并用真实接收任务和 `resultBuffer` 组成受控夹具；没有接入生产协调者或真实 WebSocket 恢复，见[接收任务验收](worklog/2026-10-06-worker-receiver.md#接收任务验收2026-10-06)。

## 多轮恢复延长实验的 Go 工具

```sh
go test -race ./internal/gateway -run '^TestExtendedResume' -count=1 -timeout=90s
```

新增专用按块源、在线校验 Worker、多轮故障代理及有界 JSONL 写入器，默认执行十二秒 A/B/C probe，不运行十分钟正式实验。指定 `TIDE_EXTENDED_PROBE_OUTPUT` 可保留逐场事件与摘要；已有事件文件会明确拒绝覆盖。组件测试包含短写/满队列/写盘错误、坏音频、证据截断与强制清理反例。首次短写超时与修正见[工具验收](worklog/2026-10-12-extended-resume-harness.md)。独立采集/分析入口见下节，不能从 probe 耗时推断恢复性能。

## 多轮延长观察的独立采集与分析

```sh
PYTHONDONTWRITEBYTECODE=1 python3 docs/experiments/scripts/run_extended_resume.py \
  --mode probe --count 2 --output /private/tmp/tide-extended-tools-new

PYTHONDONTWRITEBYTECODE=1 python3 docs/experiments/scripts/summarize_extended_resume.py \
  /private/tmp/tide-extended-tools-new --output /private/tmp/tide-extended-analysis-new

PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover \
  -s docs/experiments/scripts -p 'test_extended_resume.py' -v
```

一次构建，每场独立进程；原始 JSONL 直接存盘，四种分析输出可在新目录重算与搬移。probe 一至两轮，正式模式仅允许 `--mode formal --count 2`，十分钟实验不会默认运行。完整性、行为预期与时间/资源质量分开，未知保留分母；详情见[独立工具验收](worklog/2026-10-13-extended-resume-tools.md)。

单场内部入口 `TestExtendedResumeCollectedCase` 默认跳过，由采集器提供 `TIDE_EXTENDED_MODE`、`TIDE_EXTENDED_CASE` 和独占输出目录；formal 还需 `TIDE_RUN_EXTENDED_FORMAL=1`。不与下表十六个单变量实验开关混用。

## 同一会话多次断线

```sh
go test -race ./internal/gateway \
  -run '^TestV2ClientRepeatedGatewayRecovery$' -count=5 -timeout=90s
```

新测试在每轮新音频结果应用后丢弃下一块并关闭真实连接，暂扣恢复握手期间继续读取同一源；覆盖两次接回后完成、最后一次接回后完成、再次断线不超过整场预算。核对原 RPC、音频/结果、位置和自然清理。首次真实网络三个场景通过，随后五轮 race 共 15 场景通过；相关两包 race 1400 叶级检查通过。此前监听/审批受阻记录保留，当前验收已完成；见[实现与验收](worklog/2026-10-12-repeated-recovery-validation.md)。这些短场景不作长时或恢复性能结论。

## 客户端可选随机退避

```sh
go test -race ./internal/wsclient -run '^TestV2Jitter' -count=3
go test -race ./internal/gateway \
  -run '^TestV2ClientGatewayRecovery$/^jitter_resume_ready_lost$' -count=3
```

客户端测试覆盖整数抽样/配置边界、独占随机状态、采集/取消、窗口和次数及跨次恢复语义；网络场景丢弃一次恢复 ready，核对再次接回原 RPC、音频结果完整和自然清理。这是正确性验收；另行完成的 [EXP-006-04](experiments/group-resume-jitter-comparison.md) 正式对照保留请求收益及典型等待退化，不能从这里的测试耗时推断性能。

## 共享 Gateway 的群体恢复工具验收

```sh
go test -race ./internal/gateway -run '^TestGroupResume' -count=3 -timeout=2m
```

`group_resume_harness_test.go` 通过一个公开 Gateway、共享 TCP gRPC 连接和多流位置 Worker 承载八场，按音频位置同步故障；真实占位连接占用握手名额，代理转发 Gateway 的实际 HTTP 拒绝码。`group_resume_test.go` 包含五组缩短 probe、报告反例、强制清理反例与工具配置边界。失败会输出 `GROUP_RESUME_PROBE_JSON`；Go test 的 JSON Output 可能拆分长行，需按测试拼接后解析。

这是默认执行的行为测试，不运行 EXP-006-02 的正式 15 批测量。probe 使用较短输入、退避和保留期限，race 耗时及拒绝次数不作为正式性能数据。条件和剩余工作见[群体恢复工具验收](worklog/2026-10-11-group-resume-design.md#共享夹具与行为验收2026-10-11)。

正式入口与采集/分析工具已接通。以下命令只做五批、40 场缩短版工具验收，输出目录必须不存在：

```sh
PYTHONDONTWRITEBYTECODE=1 python3 docs/experiments/scripts/run_group_resume.py \
  --mode probe --count 1 --output /private/tmp/tide-group-tools-new-run

PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover \
  -s docs/experiments/scripts -p 'test_group_resume.py' -v
```

正式测量命令见 [EXP-006-02](experiments/group-resume-baseline.md#采集与独立复核)。采集脚本构建一次非 race 测试程序，保存源码快照、配置、环境和原始事件；分析独立检查位置/字节、失败分母及自然清理。默认 Go 回归仍跳过正式入口；不能把 `-race` 或 probe 输出当作正式测量。

## 群体恢复的尝试次数比较工具

```sh
go test -race ./internal/gateway -run '^TestGroupResumeBudget' -count=3 -timeout=2m

PYTHONDONTWRITEBYTECODE=1 python3 docs/experiments/scripts/run_group_resume_budget.py \
  --mode probe --count 3 --output /private/tmp/tide-group-budget-tools-new-run

PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover \
  -s docs/experiments/scripts -p 'test_group_resume*.py'
```

新入口的逻辑轮次在程序内部执行，采集器固定 `test.count=1`；报告有独立实验标记及 round，分析按固定计划核对四条件、唯一槽位、相邻顺序、失败/未知分母和原 RPC 保留成本。probe 默认一轮，采集器可明确指定三轮；缩短条件不代表正式 500ms/2s 占位收益。旧 EXP-006-02 的五次契约保持不变。正式命令、固定条件及证据见 [EXP-006-03](experiments/group-resume-budget-comparison.md#工具验收与命令2026-10-11)。

## 群体随机退避比较工具

```sh
go test -race ./internal/gateway -run '^TestGroupResumeJitter' -count=3 -timeout=2m
PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover \
  -s docs/experiments/scripts -p 'test_group_resume_jitter.py'
PYTHONDONTWRITEBYTECODE=1 python3 docs/experiments/scripts/run_group_resume_jitter.py \
  --mode probe --count 4 --output /private/tmp/tide-group-jitter-tools-new-run
```

正式默认跳过；四轮在程序内执行，采集器 test.count=1。probe 缩短输入/保护条件，逐场固定另一组种子；独立 Python 核对生效配置和 PCG 序列，T0/实际释放两套桶分别输出。支持 amd64/arm64，旧确定性契约保持严格。正式命令见 [EXP-006-04](experiments/group-resume-jitter-comparison.md#工具条件与命令2026-10-12验收完成)，验证及范围见[工程记录](worklog/2026-10-12-group-resume-jitter-tools.md)。

## 显式实验

以下十六个实验使用环境变量开启，变量等于 `1` 时才运行。默认回归前应确保这些变量未启用；`make test` 和 `make test-race` 沿用调用方环境。

| 测试名（均在 internal/gateway） | 环境变量 |
| --- | --- |
| TestSlowWorkerBaselineExperiment | TIDE_RUN_SLOW_WORKER_EXPERIMENT |
| TestStalledWorkerExperiment | TIDE_RUN_STALLED_WORKER_EXPERIMENT |
| TestWorkerSendTimeoutExperiment | TIDE_RUN_WORKER_SEND_TIMEOUT_EXPERIMENT |
| TestWorkerPauseExperiment | TIDE_RUN_WORKER_PAUSE_EXPERIMENT |
| TestSlowReaderBaselineExperiment | TIDE_RUN_SLOW_READER_BASELINE |
| TestTailStallBaselineExperiment | TIDE_RUN_TAIL_STALL_BASELINE |
| TestTailTimeoutExperiment | TIDE_RUN_TAIL_TIMEOUT_EXPERIMENT |
| TestSessionAdmissionExperiment | TIDE_RUN_SESSION_ADMISSION_EXPERIMENT |
| TestProgressBacklogBaselineExperiment | TIDE_RUN_PROGRESS_BACKLOG_EXPERIMENT |
| TestAudioBacklogComparisonExperiment | TIDE_RUN_BACKLOG_COMPARISON |
| TestResultWriteTimeoutExperiment | TIDE_RUN_RESULT_WRITE_TIMEOUT_EXPERIMENT |
| TestProtectionCleanupExperiment | TIDE_RUN_PROTECTION_CLEANUP |
| TestClientResumeBaselineExperiment | TIDE_RUN_CLIENT_RESUME_EXPERIMENT |
| TestGroupResumeBaselineExperiment | TIDE_RUN_GROUP_RESUME_EXPERIMENT |
| TestGroupResumeBudgetExperiment | TIDE_RUN_GROUP_RESUME_BUDGET_EXPERIMENT |
| TestGroupResumeJitterExperiment | TIDE_RUN_GROUP_RESUME_JITTER_EXPERIMENT |

例如只执行尾部超时实验：

```sh
TIDE_RUN_TAIL_TIMEOUT_EXPERIMENT=1 go test ./internal/gateway \
  -run '^TestTailTimeoutExperiment$' -count=1 -timeout=5m -v
```

正式性能测量的构建方式、输入、重复次数与判据以对应[实验报告](experiments/)为准；race 检查的耗时不作为性能对照。第五阶段独立进程负载实验使用 Python 编排，入口见[运行命令](command.md)。原始结果保存到新目录，已有证据按原样保留。

## Gateway 测试组织

| 文件 | 职责 |
| --- | --- |
| `internal/gateway/session_fixture_test.go` | 真实 WebSocket 单会话入口、完整结果断言、检查意外建流的 recordingWorker |
| `internal/gateway/network_fixture_test.go` | 本机 TCP gRPC Worker 的启动/回收，以及报告毫秒换算 |
| `internal/gateway/routing_fixture_test.go` | 两种策略共用的路由后端、Gateway 夹具、音频/尾部操作、start 前退出场景 |
| 各场景 `*_test.go` | 保留输入条件及行为断言；普通轮询与加权各自检查分配顺序、次数和失败后行为 |

公共夹具留在 gateway 测试包内，可直接检查协调者与 tracker 的行为。复用连接搭建和操作步骤时保留场景断言，避免把预期结果藏进通用框架。只在故障条件与断言相同时合并重复测试；单元、真实网络、进程测试可能保护同一契约的不同层次。

当前 `TestGatewaySelectorNilContract/nil_interface` 覆盖原 `TestGatewayNilWorkerPool` 的 nil 构造行为；旧测试名已合并。加权 start 前场景的 `disconnect`、`service_shutdown` 统一命名为 `disconnect_before_start`、`shutdown_before_start`，行为和策略断言保留。

文件归类尚未构成完整的实验编译隔离，一些专用观测夹具仍由多个场景共享。后续若需要 build tags，应先检查这些依赖。历史实验源码哈希按当时版本解释，重构不改写原始归档。

## Worker 故障迁移闭环（可控后端）

默认不加载真实模型。新覆盖包含Start/Ready/revision/Fence线协议、原生owner屏障、历史与全局预算、attempt迟到事件、段边界/末段EOF丢失、目标忙/不可用/次数耗尽，以及真实WebSocket/TCP链路中的会话序列与重连/取消交叉。

```sh
go test -race ./internal/gateway ./internal/realasr ./internal/workerpool ./proto/tide/asr/v1 \
  -run 'TestFailover|TestReplay|TestExecutorFence' -count=1 -timeout=60s
go test -race ./cmd/gateway -count=1 -timeout=120s
go -C workers/sherpa test -race ./... -count=1 -timeout=120s
```

使用项目既有可写Go缓存；需要本机loopback监听。RPC失败由替身/服务端确定性注入，不是SIGKILL/STOP结果；旧事件测试特意让取消后的替身返回错误结果，不依赖真实gRPC一定会投递迟到包。真实模型前置的16组重建证据和本单元的协议测试承担不同证明，后续还需真实新协议、执行确认误判及进程故障量化。见[实施记录](worklog/2026-11-29-worker-failover-implementation.md)。

### 真实 Worker 进程故障验证

`workers/sherpa/cmd/asr-worker/worker_failover_experiment_test.go` 默认跳过真实模型实验和Gateway子进程；常规测试中的 `TestWorkerFaultSamplerSkipsUnavailableSource` 验证暂停来源不再被HTTP采样，并仍保留四个目标的缺失原因。`experiments/asrload/test_worker_failover.py` 覆盖计时区间、未知转移、结果锚点及资源采样反例。

显式四档收集/冻结与离线复算命令见[工具说明](../experiments/asrload/README.md#真实-worker-故障迁移小拓扑)。信号仅发送给夹具自建Worker，STOP清理必须先CONT；不得拿任意PID或生产实例运行。真实故障实验按固定规则保留所有失败，不通过重复替换结果求通过。

### 带负载的双场迁移验证

根模块新增 `failover_loaded_test.go` 验证共享来源上两场同时迁移到两个剩余名额、目标健康流保持原RPC，以及尚未确认保存的final不能推进检查点。`failover_end_resume_test.go` 通过真实WebSocket验证Ready阻塞期间end接纳后换generation仍保留终点，较早收尾期限可以终止阻塞迁移并清理。

Sherpa默认测试覆盖输入绑定/来源双场布局、RPC事件与字节预算及自建暂停进程的OS RSS。`loaded_failover_test.go` / `loaded_failover_proxy_test.go` 的模型参考、Gateway子进程和正式实验入口均须显式环境变量启用，默认跳过。工具判据/故障分母/健康窗口反例见 `experiments/asrload/test_loaded_failover.py`；执行与离线验证命令见[说明](../experiments/asrload/README.md#带余量的双会话-worker-故障迁移)。首轮按预检失败规则停止，不能将未执行的真实注入当作测试通过。

### 带负载客户端排期诊断

`loaded_pacing_test.go` 复用pacingRecorder/pacingSource及flight recorder，默认诊断关闭。测试验证独立资源采集子进程的ready、stdin EOF停止、幂等join，以及客户端/状态/资源记录不混用预算；`test_loaded_pacing.py` 覆盖读取延迟分解、采集区间交叠与缺块/溢出反例。

显式诊断入口为 `experiments/asrload/loaded_pacing.py`：固定inline/external/external/inline四档，资源采集可分进程，Gateway始终分进程；只跑10场120秒正常波，不运行Worker故障。>50ms是要捕获的观察而非追加重测理由；仍报告原门槛，完整性/记录失效会停止。runtime解读须核对触发块、同进程anchor和匹配Go trace工具，交叠本身不是因果证明。

### 正式多阶段负载的时序证据

`TestLoadedPacingMainlineBudgetAndExpectedReplayCapture` 验证整档资源/状态16384上限与故意重放不触发健康快照；原默认8192保持。`test_loaded_validation.py` 检查观察开关不裁剪14点计划、失败控制的连续前缀、失败首发不被重放覆盖、健康失败/重复与缺块反例，以及fast probe不套实时排期。

正式入口 `experiments/asrload/loaded_validation.py` 复用原数据参考并重新冻结构建，原停止规则与50ms门槛不变。原66ms失败、ABBA未复现与新正式验证分开归档；任一诊断事件溢出仍为无效证据，不能扩大预算后替换。

续跑测试另覆盖外部中断的部分数据原样保留、已有终态/失败/完整点拒绝、冻结可执行文件变化拒绝。该入口不提供故障点失败后的重测通道；真实进程退出须由操作者先行检查。

`test_pacing.py`核对当前Go trace的`-d=parsed`模式及stderr保留；`test_loaded_validation.py`确保解析失败也不覆盖既有SLO失败，缓存和重新解析判定一致。实际异常快照已从原始数据重解析并对齐五个迟到块，仍保留该档失败。

### 已归档故障长尾的离线关联

`test_loaded_tail_review.py`覆盖Gateway epoch任意平移不影响持续时间分解、歧义/错误RPC拒绝、失败触发音频与不可能因果拒绝、Send与Recv交叠、接收和应用回调区分、相邻采样区间不算交叠，以及固定原归档/manifest/原始文件的双重校验。原始证据未修改，没有新增Go或原生测试需求。

### 完整故障夹具的命令关联与独立快照

`loaded_command_test.go`将CommandObserver接到真实Worker/Executor+可控Engine，验证Replay Start base、Ready/FenceAck分类、绝对音频摘要、文本段/revision及handler退出后flush；另覆盖metadata opt-in、16条RPC/16384事件预算和32方身份竞争。`loaded_result_flight_test.go`验证首发与实际接收、100ms边界、失败首发不替换、角色/刷新排除，以及独立双触发共用WriteTo锁、缺失首发质量计数。

真实模型诊断通过plan的ObserveCommands显式选择TestLoadedCommandWorkerChild，默认测试跳过它。无需将诊断代码接入产品命令；目前未提供新schema的完整离线关联验收或真实模型性能数据。

### 单点诊断离线分析

`test_loaded_command_diagnostic.py`验证Worker时钟平移后分解不变、跨输入边界/失败命令拒绝、重放base/摘要/控制Ack/EOF/预算和受损前缀、真实JSON tag映射、严格Go成功日志包络及未知/FAIL反例、健康异常快照覆盖。最终142项Python检查通过；一次真实end/STOP有32条RPC/30183命令匹配，不能将本次未复现当作旧异常已修复。

### 新代次下的迁移交错与传输屏障

`failover_overlap_lifecycle_test.go`使用实际WS、可控Worker补恢复后end/cancel、旧代cancel拒绝和恢复/迁移/尾部期限组合；End实际ACK后才解除Ready，超时观察不能被更长的其他期限代替，并实际重新取得存活Worker名额。`overlap_tools_validation_test.go`以synctest/真实WS验证双屏障、取消/超时、固定预算和代理丢块/有效上行见证。`test_resume_migration_overlap.py`覆盖无跨进程时钟相减的因果证明、Write可与上行交叠、错误身份/屏障/预算反例及固定四档顺序。

四档真实覆盖与原始数据已单独归档；这是有限同机行为证据，不等于恢复P95或旧时延失败修复。
