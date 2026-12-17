# sherpa 流式 ASR Worker

独立 Go 模块，复用根模块的 `internal/realasr` 和 protobuf 服务。当前目标为 **macOS + cgo + CPU**，使用固定 `sherpa-onnx-go-macos v1.13.8` 和中英流式 Zipformer int8；不包含 Linux/GPU 构建或医疗识别准确率结论。

根目录的 `go test ./...` 不包含本嵌套模块，可在仓库根目录执行 `make test-sherpa`，或进入本目录单独测试。

## 准备与运行

在仓库根目录下载固定摘要的模型资源：

```sh
python3 experiments/asrprobe/fetch_assets.py /tmp/tide-sherpa-model
```

随后在本目录编译与测试：

```sh
cd workers/sherpa
go mod download
go test -race ./...
go vet ./...
CGO_ENABLED=1 go build -o /tmp/tide-sherpa-worker ./cmd/asr-worker
/tmp/tide-sherpa-worker -h
```

### 推荐生产/压测启动方式（共享模型 + 分段 Replay + 锚点）

```sh
/tmp/tide-sherpa-worker \
  -model-dir=/tmp/tide-sherpa-model \
  -model-lifecycle=shared \
  -max-sessions=2 \
  -threads=2 \
  -max-audio-bytes=19200000 \
  -segment-audio-bytes=640000 \
  -enable-replay \
  -result-input-anchors \
  -listen=127.0.0.1:50051 \
  -metrics-listen=127.0.0.1:9093
```

### 核心参数摘要（完整列表以 `-h` 为准）

| 参数 | 默认 | 说明 |
| --- | --- | --- |
| `-model-dir` | 必填 | 四份 int8 模型/词表文件目录 |
| `-model-lifecycle` | `per-session` | `per-session` 按场加载；`resident` 常驻单流；`shared` 常驻单模型、多流单写者串行执行 |
| `-max-sessions` | `1` | 逻辑槽上限；大于 1 仅允许 `shared` 模式 |
| `-shared-sample-bytes` | `0` | `shared` 命令 float32 副本预算（含在途）；`0` 默认 `max-sessions × 6400B` |
| `-threads` | `2` | 原生 CPU 线程数（1–16） |
| `-listen` | `127.0.0.1:50051` | gRPC 监听地址（`:0` 分配临时端口） |
| `-max-audio-bytes` | `960000` | 整场原始 PCM 上限（正偶数，默认 30 秒） |
| `-segment-audio-bytes` | `0` | `0` 为单段；正偶数启用固定分段（如 640000 = 20 秒） |
| `-enable-replay` | `false` | 启用分段 Replay/Fence/WorkerTiming 协议（配合 Gateway `-enable-worker-failover`） |
| `-result-input-anchors` | `false` | 在结果中附带 `InputAnchor`（累计已提交原始 PCM 终点与触发阶段） |
| `-metrics-listen` | 空 | 独立 Prometheus `/metrics` 地址；`shared` 模式额外暴露 `tide_asr_executor_*` |
| `-slow-inject-listen` | 空 | 仅 `shared` 模式有效，暴露运行时可控降速端点 `GET/POST /debug/slow` |

> 历史上曾评估的 `-fuse-accept-ready` 实验开关已在 ABBA 对照证实无 P95 收益后移除（详见 [ADR-010](../../docs/adr/010-shared-serial-executor.md)）。

## 输入契约与运行边界

- **输入格式**：16 kHz、单声道、PCM S16LE（不发送 WAV 容器），单块最多 3200B，末块保持 2 字节样本对齐。
- **快照与分段**：同一 `segment_id` 内返回可修订完整快照，消费者应按段替换文本；固定分段满段立即刷新 `is_final=true` 并重建 `OnlineStream` 复用同一 `OnlineRecognizer`（每段前后 300ms/600ms 零填充不计入原始音频）。
- **单写者执行模型（`shared`）**：模型在监听前初始化一次，所有 CGO 原生调用收敛到唯一 owner goroutine 串行调度，网络 Send/Recv 在 owner 外运行；每场最多 1 个在途普通命令，满额或载荷预算耗尽明确拒绝。
- **Gateway 配合**：真实 Worker 不发送 `AudioProgress`，Gateway 侧须保持 `-max-pending-audio-bytes=0`；Failover 模式下通过 `-worker-capacity=N` 与 Worker `-max-sessions=N` 对齐本地租约上限。
- **取消与停服**：取消在原生调用边界观察，不并发销毁在用对象；`SIGINT/SIGTERM` 先宽限 5 秒自然收尾，超时后取消 RPC 并等待已发起原生调用返回。
- **原生库路径**：动态库按 SDK 自带 rpath 加载，移动二进制仍需保留对应原生库路径。

## 真实模型显式测试入口

普通 `make test-sherpa` 不需要模型文件；提供本地模型与二进制后可显式触发真实烟测（证据目录须尚不存在）：

```sh
TIDE_SHERPA_MODEL_DIR=/tmp/tide-sherpa-model \
  go test -v -count=1 ./internal/native -run '^TestRealModelLifecycle$'

TIDE_SHERPA_MODEL_DIR=/tmp/tide-sherpa-model \
TIDE_SHERPA_WORKER_BIN=/tmp/tide-sherpa-worker \
TIDE_SHERPA_SHARED_EVIDENCE_DIR=/tmp/tide-sherpa-shared-smoke \
  go test -v -count=1 ./cmd/asr-worker -run '^TestRealShared' -timeout=120s
```

更多历史实验编排、资产冻结与离线复算脚本见 [experiments/asrload/README.md](../../experiments/asrload/README.md) 与 [experiments/asrprobe/README.md](../../experiments/asrprobe/README.md)。
