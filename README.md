# Tide

**面向长时临床对话的实时语音流式处理系统。**

Tide 的业务背景是 AI 医生助理：在问诊过程中实时转录医患对话，问诊结束后根据完整对话生成病历草稿。本仓库聚焦其中的流式 ASR 后端，使用 Go 构建客户端、Gateway 与 ASR Worker 之间的全双工流式链路，解决长会话生命周期管理、背压与有界内存、客户端断线恢复、分段 Worker 故障转移、自适应慢节点治理及高并发运行时稳定性问题。

## 系统结构

```mermaid
flowchart LR
    C["Go 客户端 / cmd/v2-loadgen"] <-->|"WebSocket /v2/asr"| G["Go Gateway"]
    G <-->|"gRPC 双向流 (StreamingRecognize)"| W1["ASR Worker (Mock / Sherpa)"]
    G <-->|"gRPC 双向流 (StreamingRecognize)"| W2["ASR Worker (Mock / Sherpa)"]
    G -->|"GET /metrics & /debug/*"| O["Prometheus / Grafana / 诊断快照"]
    W1 -->|"GET /metrics"| O
```

详细模块划分、并发所有权与核心不变量见 [当前架构说明](docs/ARCHITECTURE.md)。

## 当前能力

| 能力 | 实现范围 |
| --- | --- |
| **WebSocket v2 可恢复会话** | 默认启用 `/v2/asr`：逻辑会话身份与连接代次、音频字节偏移确认与重放、结果序号确认与去重、`completed`/`completed_ack` 收尾、显式 `cancel`/`cancelled` 与运行期 `failed` 通知 |
| **分段 Worker 故障转移** | 显式启用 `-enable-worker-failover`：逻辑会话与物理 gRPC `attempt` 解耦、`ReplayStart`/`ReplayReady`/`ReplayFence` 控制面、`replay_profile` 校验、故障隔离（Quarantine），以及基于 `(committedFinalSeg, deliveredEnd, replayWatermark)` 的非确定性重放去重 |
| **自适应调度与慢节点迁移** | `internal/workerpool` 统一调度池：支持 `p2c_ewma`、`fullscan_ewma`、`swrr`、`healthy_max_free`；基于 `WorkerTiming` 非对称 Peak-EWMA 与 `Healthy`/`SlowDegraded`/`HalfOpen` 单流探测状态机，配合 `slow_drain` 与 `slow_prefuse` 两级主动迁移 |
| **真实 ASR 共享多流执行器** | 独立模块 `workers/sherpa/`（macOS/cgo `sherpa-onnx`）+ `internal/realasr/`：单写者串行多流 `Executor`、有界 float32 载荷预算、固定分段流重建、输入锚点（`ResultInputAnchor`）与可控运行时降速注入（`/debug/slow`） |
| **高并发与可观测性** | Gateway 端 `selectgo` 锁优化与 WS 读缓冲复用、HTTP/2 流控调优、Prometheus `/metrics`、`/debug/gateway` `/debug/workers` `/debug/runtime`、pprof 及 `cmd/v2-loadgen` 稳态压测工具 |

## 快速开始

需要 **Go 1.26 或兼容工具链**，以下命令在仓库根目录执行，无需 GPU、外部 ASR 服务或音频文件（生成的 protobuf 代码已入库）。

分别打开三个终端，依次执行：

**终端一：启动 Mock Worker**（默认监听 `:50051`）：

```sh
go run ./cmd/asr-worker
```

**终端二：启动 Gateway**（默认监听 `:8080` 并启用 `/v2/asr`）：

```sh
go run ./cmd/gateway
```

**终端三：运行两场、每场两秒静音的 v2 压测请求**：

```sh
go run ./cmd/v2-loadgen \
  -url=ws://127.0.0.1:8080/v2/asr \
  -sessions=2 \
  -audio-seconds=2 \
  -start-delay=0s \
  -scrape-linger=0s
```

成功时会向标准输出打印每场 JSON 报告，两场 `outcome` 均为 `completed`。Mock 返回预设中文文本，与静音输入无关。

- 完整 CLI 启动参数以各二进制 `-h` 为准：`go run ./cmd/gateway -h`、`go run ./cmd/asr-worker -h`、`go run ./cmd/v2-loadgen -h`
- 真实 Sherpa ASR Worker 构建与运行见 [workers/sherpa/README.md](workers/sherpa/README.md)
- Prometheus 抓取与 Grafana 仪表盘见 [流式链路观测](observability/README.md)

## 代表性实验结果

| 阶段 / 问题 | 条件与关键结果 | 依据 |
| --- | --- | --- |
| **v2 客户端断线恢复** | 10 分钟、6 轮断线、滑动 60s 尝试预算，完成率 **0/2 → 2/2**（每场 19.2MB / 6,001 条结果） | [预算策略对照](docs/worklog/2026-10-14-recovery-budget-comparison-results.md) |
| **真实 ASR 整机基线** | 6 进程 Sherpa（每进程 2 流，共 12 路）6 分钟固定负载：普通 partial **P95/P99 = 76.04 / 81.34 ms** | [整机容量基线](docs/experiments/results/host-capacity-baseline-2026-11-28/README.md) |
| **分段 Worker 故障转移** | 6×2 真实 Sherpa 负载下 KILL/STOP 故障验证与 160 次可靠性评估收口（含恢复与迁移交错） | [可靠性统一报告](docs/experiments/results/reliability-fixed160-2026-11-30/README.md) |
| **P2C+EWMA 与慢节点迁移** | 真实 6×2 Sherpa 集群下 E1–E6（含 OS 级限速与 30 分钟 E3 soak）验证健康 FSM 闭环与两级主动迁移 | [P2C+EWMA 与慢迁移记录](docs/worklog/2026-12-01-p2c-ewma-slow-migration-log.md) |
| **Gateway 并发与运行时调优** | Mock Replay 模式消除 `selectgo` 锁争抢（-94%~-96%）与 WS 分配（-56%），稳态容量 **750 → 1,250（I1–I4 达 1,750）路**，15 分钟 **95,688 会话**零泄漏 soak | [Gateway 容量调优记录](docs/worklog/2026-12-02-gateway-capacity-runtime-log.md) |

## 测试与开发

```sh
make help
make test-fast   # audio 与 workerpool 快速检查
make test        # 主模块默认 Go 测试
make test-race   # 主模块全量竞态检测（按包串行）
make test-sherpa # 嵌套模块 workers/sherpa 默认测试
make test-tools  # 全仓 Python 实验与分析工具单测
make proto       # 修改 asr.proto 后重新生成 gRPC/Protobuf 代码
```

长时恢复与真实模型实验默认跳过（需显式 `TIDE_RUN_*` 或 `TIDE_SHERPA_MODEL_DIR` 环境变量开启，详见 `experiments/*/README.md`）。

```text
cmd/                       gateway、asr-worker（Mock）、v2-loadgen
workers/sherpa/            独立 CGO 模块：真实 sherpa-onnx ASR Worker
internal/gateway/          v2 会话生命周期、恢复、背压、分段 Failover 与慢迁移
internal/workerpool/       自适应调度池（P2C+EWMA/SWRR/FullScan）、健康 FSM 与多连接封装
internal/realasr/          单写者共享模型 Executor、分段识别与 Replay 服务端
internal/mockasr/          可控延迟、处理名额与 Replay 模拟后端
internal/loadgen/          v2 压测引擎（batch/steady 并发、分位数统计与 Prometheus 观测）
internal/wsclient/         v2 流式客户端、音频重放与恢复协调
internal/wsprotocol/       WebSocket v2 消息与协议校验
internal/audio/            PCM 格式与发送节拍
internal/telemetry/        Prometheus HTTP 暴露封装
internal/streamtrace/      有界诊断事件追踪
proto/tide/asr/v1/         gRPC 流式接口及生成代码
observability/             Prometheus 与 Grafana 配置
experiments/               实验与工具脚本：asrload（压测/调度/Failover）、v2resume（v2 恢复）、asrprobe（模型资产）
docs/                      架构说明、ADR、里程碑、工程记录与实验文档
```
