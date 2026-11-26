# sherpa 流式 ASR Worker

独立 Go 模块，复用根模块的 `internal/realasr` 和 protobuf 服务。当前目标为 **macOS + cgo + CPU**，使用固定 `sherpa-onnx-go-macos v1.13.8` 和中英流式 Zipformer int8；没有 Linux/GPU 构建或医疗质量结论。

本模块提供真实模型运行入口。[探针](../../experiments/asrprobe/README.md)继续独立保留实验行为与原始证据。根目录的 `go test ./...` 不包含本嵌套模块，需单独测试。

## 准备与运行

在仓库根目录下载已固定 revision/摘要的资源到新目录：

```sh
python3 experiments/asrprobe/fetch_assets.py /tmp/tide-sherpa-model
```

若已有该下载器核对的相同资源，可以复用原目录。随后进入本模块：

```sh
cd workers/sherpa
go mod download
go test -race ./...
go vet ./...
CGO_ENABLED=1 go build -o /tmp/tide-sherpa-worker ./cmd/asr-worker
/tmp/tide-sherpa-worker -model-dir /tmp/tide-sherpa-model
```

| 参数 | 默认 | 含义 |
| --- | --- | --- |
| `-model-dir` | 必填 | 四份 int8 模型/词表文件目录 |
| `-model-lifecycle` | per-session | per-session 按场加载；resident 常驻单流；shared 常驻单模型、多流串行执行 |
| `-max-sessions` | 1 | 整场 RPC/执行器逻辑槽上限；大于 1 仅允许 shared 模式 |
| `-shared-sample-bytes` | 0 | shared 命令 float32 副本预算，含在途；0 为 max-sessions×6400B，非零至少 6400B |
| `-fuse-accept-ready` | false | 仅shared可开启：同一轮转执行Accept+Ready；预取失败立即由Accept返回，Decode仍独立轮转 |
| `-metrics-listen` | 关闭 | 独立 Prometheus HTTP 地址；shared 额外提供命令排队、执行及占用指标 |
| `-threads` | 2 | 原生 CPU 线程数，允许 1～16 |
| `-listen` | 127.0.0.1:50051 | gRPC 监听地址；`:0` 可分配临时端口 |
| `-max-audio-bytes` | 960000 | 整场原始 PCM 上限，正偶数；默认 30 秒 |
| `-segment-audio-bytes` | 0 | 0 为单段模式；正偶数启用固定长度分段，不得大于整场上限 |
| `-observe-segments` | false | 旧模式的分段观察；shared 拒绝此同步日志包装，分段本身可正常启用 |
| `-result-input-anchors` | false | 显式为 gRPC 识别结果附加 RPC 内累计输入位置和生成阶段 |

`-h` 帮助退出 0；参数、文件、监听和服务错误退出 1。启动先检查文件；per-session 在每场取得名额后创建模型，resident/shared 在监听前创建；`listening` 日志的 `model_loaded=false` 不代表模型已成功加载。`model_created` 记录每场加载耗时，`engine_closed` 只在原生释放调用返回后记录，均不记录转录文本。

per-session/resident 固定一个整场名额，shared 使用显式配置的名额；默认原始 PCM 最多 960000B（30 秒）、每块最多 3200B、每个文本快照最多 4096B；gRPC 接收消息限制为 4096B。超限明确失败。输入为 16kHz、单声道、PCM S16LE，不发送 WAV 容器；不足 100ms 的末块只需保持两字节样本对齐。

融合默认关闭，要求后端Ready/Result查询不推进就绪状态，查询值在本流修改前稳定；本项目固定共享模型用于显式实验。开启会前移Ready错误的暴露位置，已接收的原生输入不回滚。命令指标以`accept_ready`表示联合事务，不能把消失的独立Ready计时当作查询成本为零。设计与同构建对照见[融合计划](../../docs/worklog/2026-11-26-accept-ready-fusion-comparison.md)。

本机[ABBA实测](../../docs/experiments/results/accept-ready-fusion-2026-11-26/README.md)的两对partial P95均未下降，当前不据此默认开启。保留实验选项用于复现，减少命令次数不等于改善响应时间。

输出使用同一 segment ID 的完整可修订快照；消费者应替换同片段文字。正常半关闭输入后完成尾部解码，发送一次 final 再结束 RPC。单个片段 final 与 Gateway 的整场 completed 不同。

可显式启用固定分段，例如允许整场 120 秒、每段 30 秒：

```sh
/tmp/tide-sherpa-worker -model-dir /tmp/tide-sherpa-model \
  -max-audio-bytes=3840000 -segment-audio-bytes=960000
```

分段模式在同一 RPC 内复用 recognizer，满段立即刷新、发送 final 并删除当前 online stream；有下一段音频才建新流，片段 ID 依次为 1/2/3，整场持续占有名额。边界 EOF 不多建空段。固定边界可能截断词句，未启用自然端点或重叠拼接。逐段原始输入数不是模型处理确认。

已按固定条件完成[一次 120 秒基线](../../docs/worklog/2026-10-27-segmented-120s-results.md)，四段原始样本摘要一致、完整完成和清理通过；资源采样质量通过但 RSS 未回预热值，无长期稳定容量结论。工具、开关开销和时间定义见 [asrsegment](../../experiments/asrsegment/README.md)。观察默认关闭，不把该基线的时间值当作无观察开销的性能。

随后使用同一 Worker 程序完成[一次 600 秒延长观察](../../docs/worklog/2026-10-27-segmented-600s-results.md)：20 段完整完成，边界等待未持续增长，采样质量通过；RSS 有小幅变化且未回预热值。该观察不等于稳定并发容量或任意时长资源有界。

分段 CLI、真实原生流和独立 gRPC 进程的短验证已通过，复现入口及原始日志见[证据说明](../../docs/experiments/results/segmented-worker-smoke-2026-10-27/README.md)；Gateway/v2 多段完成与失败清理使用可控 Engine 验收，见[接入记录](../../docs/worklog/2026-10-27-segmented-worker-validation.md)。

## 真实运行验证

普通测试无需模型文件，但编译/链接需要上述原生依赖。真实模型测试显式启用：

```sh
TIDE_SHERPA_MODEL_DIR=/tmp/tide-sherpa-model \
  go test -v -count=1 ./internal/native -run '^TestRealModelLifecycle$'

TIDE_SHERPA_MODEL_DIR=/tmp/tide-sherpa-model \
TIDE_SHERPA_WORKER_BIN=/tmp/tide-sherpa-worker \
TIDE_SHERPA_EVIDENCE_DIR=/tmp/tide-sherpa-evidence-new \
  go test -v -count=1 ./cmd/asr-worker -run '^TestRealWorkerProcess$'
```

证据目录必须尚不存在。进程测试使用固定示例 0/1、静音、出字后取消和取消后新场，保存逐条结果、摘要、启动/释放日志、帮助与错误退出输出。它依赖本机 TCP 监听权限，不是并发负载实验。正式验证使用非 race Worker 二进制；摘要中的首字等待从 RPC 发起计时，包含本场模型加载，尾部从 CloseSend 调用开始至 EOF 计时。

可用 `python3 verify.py /tmp/tide-sherpa-evidence-new` 独立核对摘要、逐条消息与创建/释放日志。[本机证据归档](../../docs/experiments/results/sherpa-worker-smoke-2026-10-26/README.md)保留一次完整接通运行。

生产 Gateway 处理器和 v2 客户端的真实网络闭环另行启用：

```sh
TIDE_SHERPA_MODEL_DIR=/tmp/tide-sherpa-model \
TIDE_SHERPA_WORKER_BIN=/tmp/tide-sherpa-worker \
TIDE_SHERPA_GATEWAY_EVIDENCE_DIR=/tmp/tide-sherpa-gateway-evidence-new \
  go test -v -count=1 ./cmd/asr-worker -run '^TestRealWorkerGatewayV2$'
```

该验证在临时 HTTP 端口组装生产 Gateway/V2Client，Worker 是独立进程；它检查音频转发 SHA、快照替换、completed 和自然清理，不覆盖 cmd/gateway 启动与演示客户端。保留默认十秒恢复窗口，因此取消场景会等待窗口到期，全部场景约三十秒。消息中不保存 ready 凭据。最终结果、首次计时修正及复核命令见[闭环证据](../../docs/experiments/results/real-asr-gateway-v2-2026-10-26/README.md)。


## 连续会话与资源采样

同一 Worker 进程的五轮取消/正常会话基线见 [asrbackend 工具说明](../../experiments/asrbackend/README.md)。显式设置 `TIDE_SHERPA_BACKEND_EVIDENCE_DIR` 才启用 `TestRealWorkerBackendBaseline`；它保留默认十秒恢复窗口，约三分钟，使用非 race 驱动和 Worker。运行前冻结源码与输入/模型/程序摘要，运行后独立核对逐场证据、原生创建/释放、网关归零及 500ms 资源采样。

该实验区分客户端返回、原生释放返回与 Gateway 会话归零。RSS 包含原生堆、映射与分配器缓存，Go 堆包含客户端及工具；五轮结果只描述重复短会话行为。

两个真实进程的旧轮询/本地占用策略对照，见 [asradmission 工具](../../experiments/asradmission/README.md)。仅设置 `TIDE_SHERPA_ADMISSION_EVIDENCE_DIR` 才启用 `TestRealWorkerAdmissionComparison`，包含固定暖机、错峰配对及超额拒绝验证；运行前冻结、运行后独立复核，不代表稳定容量测试。

## 当前边界

- 不发送 AudioProgress。专用 Gateway 接通配置必须显式 `MaxPendingAudioBytes=0`；这项处理积压保护当前不可用，不能用模型接收量或文本位置代替。
- 默认每场重新加载并独占 recognizer；resident 显式模式复用单模型、顺序建立独立流，shared 模式允许独立流同时存活并由唯一 owner 轮转；可显式分段并逐段创建/释放 stream。每段 300ms/600ms 前后 padding 不计入原始音频；不启用 endpoint/reset。共享多流已通过短时功能验证，稳定容量、长时资源趋势及自然分段仍待验证。
- 取消在原生调用之间观察；不会并发删除正在使用的对象。SIGINT/SIGTERM 先等待五秒自然结束，超时后取消 RPC 并等待 handler 清理，退出 1。原生永久卡住时不能保证进程在五秒退出。
- 部分绑定方法不返回错误，Go stream 包装对象也不暴露底层 C 指针状态；不承诺捕获全部原生故障。没有新增处理位置、说话人或准确率保证。
- 动态库按 SDK 自带 rpath 加载，移动二进制仍需保留相应原生库路径；当前没有自包含分发包。

原生接入边界见[组装记录](../../docs/worklog/2026-10-26-sherpa-engine-assembly.md)，短音频完整链路见[Gateway/v2 验收](../../docs/worklog/2026-10-26-real-asr-gateway-v2.md)。

## 单会话常驻模型

显式使用 `-model-lifecycle=resident` 时，模型在启动阶段加载成功后才监听。每场取得独占使用权并建立新的 stream，正常或取消后实际关闭 stream 才可接下一场。分段换流继续占有本场使用权。停服等待 handler 全部退出后释放模型。

常驻模式记录一次 model_created，各场的 stream_created/stream_closed 带 session_id，停服实际释放后记录 model_closed。listening 包含 model_loaded 与 startup_ms。显式分段观察另外记录 segment_observed_created/closed，不记录转录原文。普通启动日志与按场日志继续沿用既有格式。

运行固定交叉对照使用 `python3 experiments/asrcapacity/resident_comparison.py --model-dir "$MODEL_DIR" --prometheus "$PROMETHEUS_BIN"`。每种模式各两批、每批十二场，单场二十秒，每二十五秒开始下一场。

## 结果输入锚点

开启 -result-input-anchors 后，gRPC 结果携带可选 input_anchor。end_offset 为本 RPC 成功提交到模型的累计原始 PCM 字节终点，跨片段累计，排除 padding。origin 为 AUDIO_CHUNK、SEGMENT_END 或 INPUT_END，表示普通输入处理、固定分段收尾或输入 EOF 后收尾。收尾阶段的 partial 和 final 使用同一来源。

同次输入可以生成多条结果并共享相同位置。恰好分段边界的 EOF 不额外生成 final，保留该段原有 SEGMENT_END。该位置用于测量关联，与 AudioProgress 和字级音频位置分别定义。Gateway 已透传至 WebSocket；客户端逐条测量的定义及查询见[观测说明](../../observability/README.md)。


## 共享模型多流

```sh
/tmp/tide-sherpa-worker -model-dir /tmp/tide-sherpa-model \
  -model-lifecycle=shared -max-sessions=2 -result-input-anchors \
  -metrics-listen=127.0.0.1:9093
```

模型在监听前初始化一次。每场有独立原生 stream、片段计数和快照，所有 native 调用由一个 owner 串行执行；每次 Decode 后立即取快照，再给其他场执行机会。这里没有多个 goroutine 并行 Decode，也没有等待凑批。每场最多一个排队/执行命令，音频副本受全局预算限制，预算包含执行中载荷；RPC 网络 Send/Recv 在 owner 外运行。

名额包含创建到实际 Close。满额或命令载荷预算耗尽明确失败，不排队等待容量。取消仅退休本场；未知模型错误使共享模型停止准入、取消所有 RPC 并等待实际释放。停服先自然收尾，五秒到期后取消 RPC，仍须等待不可中断的原生调用返回。模型共享也扩大了原生崩溃/卡死的影响范围。

Gateway 程序化装配使用 `NewWithAllocator`，为这个后端设置与 Worker 一致的本地上限 N；恢复保留原 Lease 和 RPC。此次真实闭环夹具已这样组装，Gateway CLI 尚未增加该容量配置选项。真实模型继续设置 `MaxPendingAudioBytes=0`。命令预算约束应用副本，不代表模型内部积压或进程 RSS 有界。

显式真实功能验证（独立 Worker 二进制应由当前工作区构建）：

```sh
TIDE_SHERPA_MODEL_DIR=/tmp/tide-sherpa-model \
TIDE_SHERPA_WORKER_BIN=/tmp/tide-sherpa-worker \
TIDE_SHERPA_SHARED_EVIDENCE_DIR=/tmp/tide-shared-evidence-new \
  go test -v -count=1 ./cmd/asr-worker -run '^TestRealShared' -timeout=120s
```

使用新证据目录。包含两个真实流同时存活、满额、取消/静音替代、启动回滚、停服，以及生产 Gateway/v2 的完整快照对照、故意丢块断线后的原 RPC 续传、音频 SHA 和本地名额归还。单段及一秒固定分段分别验证，输入为固定公开语音；这是功能烟测，输入经门控后尽快发送，不以其时间推断稳定容量。实现和边界见 [M3 记录](../../docs/worklog/2026-11-23-shared-worker-integration.md)。
