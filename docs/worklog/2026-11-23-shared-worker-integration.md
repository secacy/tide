# M3：共享模型与真实多 RPC 接入

2026-11-23。承接工作区 M1/M2。本轮接 native SharedModel、显式 shared 模式、Worker N 名额、清理终态与停服，不进行容量阶梯实验。待审核心代码继续留在工作区，不因本轮混入提交。

直接复用 resident 的 active 标志会让第二条流继续失败，因此新增独立共享适配：owner 加载一个 recognizer，每次 OpenStream 创建独立原生状态，stream.Close 只删除该流，model.Close 最后删除 recognizer。所有方法均经现有执行器串行调用，不引入 SDK 并发依赖。旧 per-session/resident 默认仍一场，显式 shared 配置 N，RPC 名额与执行器逻辑槽采用同一上限。

Worker 用统一清理出口 Close 代理后读取冻结终态，原流程成功时才能转为正常 RPC EOF。final 之后出现的共享故障不被丢弃。已存在的业务/传输错误保留；容量/载荷预算映射 ResourceExhausted，停止/共享故障映射 Unavailable，参数错误 InvalidArgument，其余模型异常维持固定 Internal 提示，不能将原生内部信息回显。

shared 服务同时观察退出信号、Serve 终态和 executor.Failed。故障时立即取消网络 RPC，再等待 owner 的实际流/模型释放，解除卡在 Recv/Send 的 handler；正常退出先停新准入、自然收尾，期限到后 Abort 并 Stop，最后 Wait。服务不承诺在原生调用永久不返回时固定时间退出。启动监听或指标地址失败也必须回滚模型。

CLI 新增 model-lifecycle=shared、max-sessions 和 shared-sample-bytes（float32 命令预算，包含在途）。旧模式拒绝多场配置，避免把 resident 单流守卫误当共享。共享模式暂不复用旧的 observe-segments 同步日志包装：owner 不执行阻塞日志；依靠每实例模型边界日志、执行器指标以及结果锚点观察。旧选项在 shared 下明确拒绝，分段识别本身照常支持。

验证包含可控模型的多 RPC、满额、取消、慢 Send 不持 owner、共享故障、final 后失败、分段及停服；真实模型使用固定公开音频和静音，比较共享 RPC 与独立单流参考的完整响应，并验证取消后替代场。使用实际 TCP gRPC 与 Gateway v2 WebSocket 完成闭环；只证明功能及资源所有权，新的延迟和稳定路数需下一轮单独测量。

## 实现与验收

本轮已接通。`native/shared.go` 仅建立一个 recognizer，每条流借用它并独占自己的 online stream；关闭流不会删除模型。`shared_setup.go` 先校验/构造 Worker，再在 owner 初始化模型，避免限额配置失败后遗留模型。旧模式默认仍为一场，显式 shared 才可配置多场。`shared_serve.go` 在共享故障时先取消网络再等待释放；可控测试将实际 Close 阻塞，验证等待 Recv 的另一场会先收到取消。慢 Send 不阻塞 owner、final 后共享故障不返回成功也已覆盖。

`MaxSessions` 同时用于外层 RPC 和执行器逻辑槽；名额仍覆盖实际释放，两层释放时点不必完全重合。错误分类保留固定提示。清理出口只从共享代理读取冻结终态，旧 Engine 的 Close 无错误返回语义保持，未把普通旧路径 Close 中出现的取消追溯改写成失败。

Prometheus 增加固定命令标签的排队/执行直方图、命令终态计数，以及会话槽、排队、执行和在途 float32 字节 gauge。Decode 执行时间包括取快照，不命名为纯原生 Decode。未启用 metrics 时不安装该计时观察器；共享模式不在 owner 做逐段日志 I/O。原生细粒度 trace 仍可通过场上下文使用，但本轮没有将其变为高容量原始采集器，也未新增 Grafana 面板。

真实验证用当前待审工作区构建非 race Worker，固定 SDK 1.13.8、原 Zipformer int8、两原生线程。模型/二进制/源码身份和原始结果见[烟测归档](../experiments/results/shared-worker-smoke-2026-11-23/README.md)。没有下载或更换模型。

- **真实进程：** 两场在同一模型下同时存活，第三 RPC 返回 ResourceExhausted；取消 A 后 B 继续完成，静音替代场无继承文本；空闲停服只记录一次 model_created 和一次 model_closed。无效 gRPC 与 metrics 地址分别验证已加载模型的启动回滚。
- **真实 Gateway/v2：** 两份不同公开语音，单段与一秒固定分段分别运行。10 秒输入验证恰好分段边界，5.1 秒输入验证短尾。两条流都已产出非空结果、仍保持 RPC 时读取执行器占用为 2。Gateway 总上限设 3、池上限设 2，额外场返回 worker_unavailable，未多发 RPC。
- **真实断线续传：** 第一条流的 offset=6400 音频块在代理处丢弃并关闭真实 socket；它接回一次，第二条流无断网。整批仍只有两个 Worker RPC，输入 SHA 完整一致；消费者每条快照、顺序、final 与输入锚点与独立原生单流参考一致。本地 Lease 和执行器槽均归还。
- **逐条结果：** 单段两场共 29 条更新（2 个 final）；固定分段两场共 38 条更新（16 个 final）。合计 67 条完整快照/锚点对照一致，客户端全部关联成功、没有测量预算丢弃。它们是功能断言的分母，不是容量成绩。

真实链路先使用普通测试驱动通过，再使用 race 驱动复核通过；两次 Worker 均为同一非 race 程序。输入在两秒前缀后通过门控保持并发，随后尽快发送，因此不发布时延或容量分位数。Gateway 使用生产处理器的程序化 `NewWithAllocator` 装配，CLI 尚无每 Worker 容量选项；不能将这次夹具闭环描述为 Gateway CLI 已增加该选项。

## 回归情况

```sh
# 根模块
GOCACHE=/private/tmp/tide-observability-gocache GOPROXY=off go test -race ./internal/realasr -count=1 -timeout=120s
GOCACHE=/private/tmp/tide-observability-gocache GOPROXY=off go vet ./...
# workers/sherpa
GOCACHE=/private/tmp/tide-observability-gocache GOPROXY=off go test -race ./... -count=1 -timeout=120s
GOCACHE=/private/tmp/tide-observability-gocache GOPROXY=off go vet ./...
```

上述通过。额外执行根模块完整 `go test -race ./... -count=1 -timeout=180s`，核心包均通过（含 Gateway、恢复客户端、Worker 和调度池），四个 CLI 进程测试包出现 5/8 秒子进程超时；首次与其他模块编译/测试并行运行，不能据此确定具体系统原因。未改长超时或更改产品代码，随后使用 `go test -race -p 1 ./cmd/asr-worker ./cmd/gateway ./cmd/gateway-sampler ./cmd/worker-sampler -count=1 -timeout=120s` 逐包复验，四包均通过。失败与复验日志均保留，未声称首轮全仓命令一次通过。

M1/M2/M3 核心继续未暂存、未提交，方便一并审查；未混入既有其他修改。下一步进入已评审 A/B/C 拓扑的实时时间轴负载对照，首先完成工具和运行条件冻结，测排队、响应、进程资源及发送排期，再寻找达标路数和边界。本步尚未证明省多少内存、降低多少延迟或稳定承载多少流。

## 2026-11-27 Git 与复核更新

用户再次明确授权 Git 管理后，将关联 M1/M2/M3 核心、可选命令观测及默认关闭的融合路径组织为 `95bc939`（feat: support bounded multistream ASR on a shared model）。完整 realasr 包和 Sherpa 模块 race/vet 复核通过。正文“待审、未提交”保留当时状态；性能工具与原始实验证据单独组织提交，提交本身不扩大验收范围。
