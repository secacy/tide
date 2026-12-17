# 测试与实验运行

> 最后核对：2026-12-17。全部命令默认在仓库根目录执行；Go 依赖与工具链沿用调用方环境，Python 工具测试仅依赖 Python 3 标准库。

## 日常回归入口

| 命令 | 范围与用途 |
| --- | --- |
| `make test-fast` | `internal/audio` 与 `internal/workerpool`，快速校验音频排期与 Worker 选择算法 |
| `make test` | 根模块全量默认 Go 测试（含本地 WebSocket/gRPC 网络、子进程与优雅关闭检查） |
| `make test-race` | 根模块全量 Go 测试 + `-race`（以 `-p=1` 串行跑包，避免多包并发构建/竞态子进程互相抖动） |
| `make test-sherpa` | 独立嵌套模块 `workers/sherpa` 全量 Go 测试（默认跳过需真实模型权重的用例） |
| `make test-tools` | 全部 Python 编排与分析工具单测（覆盖 `docs/experiments/scripts/` 与 `experiments/*/`） |

所有 Go 入口均带 `-count=1` 禁用缓存。修改单个包或特性时可直接定向运行：

```sh
# 单包竞态测试
go test -race ./internal/gateway -count=1 -timeout=5m

# v2 显式取消
go test -race ./internal/wsprotocol ./internal/wsclient ./internal/gateway \
  -run 'TestV2CancelWire|TestV2ExplicitCancel|TestV2ClientExplicitCancel|TestSessionCancel' -count=1

# Worker 故障迁移、Replay 与 Executor Fence 闭环（可控后端，不加载真实模型）
go test -race ./internal/gateway ./internal/realasr ./internal/workerpool ./proto/tide/asr/v1 \
  -run 'TestFailover|TestReplay|TestExecutorFence' -count=1 -timeout=60s

# 共享执行器生命周期（synctest，无网络/无真实模型）
go test -race ./internal/realasr -run '^TestExecutor' -count=1 -timeout=60s

# Sherpa 嵌套模块带竞态检查
cd workers/sherpa && go test -race ./... -count=1 -timeout=2m
```

## 显式环境变量实验（默认跳过）

以下长时或大样本实验默认跳过，仅在显式设置对应环境变量为 `1` 时执行；跑常规回归前请确认未残留这些变量。

### Gateway 恢复实验（`internal/gateway`）

| 测试名 | 环境变量 | 说明 |
| --- | --- | --- |
| `TestClientResumeBaselineExperiment` | `TIDE_RUN_CLIENT_RESUME_EXPERIMENT=1` | 单会话断网恢复开关对照 |
| `TestGroupResumeBaselineExperiment` | `TIDE_RUN_GROUP_RESUME_EXPERIMENT=1` | 共享 Gateway 群体恢复基线 |
| `TestGroupResumeBudgetExperiment` | `TIDE_RUN_GROUP_RESUME_BUDGET_EXPERIMENT=1` | 群体恢复尝试次数预算对照 |
| `TestGroupResumeJitterExperiment` | `TIDE_RUN_GROUP_RESUME_JITTER_EXPERIMENT=1` | 群体随机退避（jitter）对照 |
| `TestExtendedResumeCollectedCase` | `TIDE_RUN_EXTENDED_FORMAL=1`（由脚本注入） | 10 分钟多轮恢复采集入口，见 `docs/experiments/scripts/run_extended_resume.py` |
| `TestAttemptWindowResumeCollectedCase` | `TIDE_RUN_ATTEMPT_WINDOW_FORMAL=1`（由脚本注入） | 滑动恢复窗口正式采集入口，见 `docs/experiments/scripts/run_recovery_budget.py` |
| `TestHeapDiagnosticCollectedCase` | `TIDE_RUN_HEAP_FORMAL=1`（由脚本注入） | 10 分钟堆诊断正式采集入口，见 `docs/experiments/scripts/run_heap_resume.py` |

示例：

```sh
TIDE_RUN_CLIENT_RESUME_EXPERIMENT=1 go test ./internal/gateway \
  -run '^TestClientResumeBaselineExperiment$' -count=1 -timeout=5m -v
```

### 真实 Sherpa 模型与容量实验（`workers/sherpa` & `experiments/`）

- 真实模型用例需同时提供 `TIDE_SHERPA_MODEL_DIR`（及对应实验输出目录变量，如 `TIDE_SHERPA_BACKEND_EVIDENCE_DIR`、`TIDE_FAULT_OUTPUT` 等），默认全部跳过。
- 正式实验编排、资产冻结与离线复算脚本位于：
  - [workers/sherpa/README.md](../workers/sherpa/README.md)：真实 Sherpa Worker 编译与运行说明；
  - [experiments/asrload/README.md](../experiments/asrload/README.md)：共享多流、故障迁移、P2C+EWMA 慢迁移与 Gateway 容量压测脚本；
  - `docs/experiments/scripts/`：阶段 6 恢复与堆诊断采集/分析脚本。

## Gateway 核心测试夹具说明

| 文件 | 职责 |
| --- | --- |
| `internal/gateway/session_fixture_test.go` | 真实 WebSocket 单会话夹具、结果断言与 `recordingWorker` |
| `internal/gateway/websocket_pair_fixture_test.go` | 轻量内存 WebSocket 连接对夹具 |
| `internal/gateway/network_fixture_test.go` | 本机 TCP gRPC Worker 启停与毫秒指标换算 |
| `internal/gateway/routing_fixture_test.go` | 多 Worker 路由后端、Gateway 夹具与启动前异常场景 |

> **说明**：性能/容量正式结论一律使用非 `-race` 构建与独立实验脚本采集；`-race` 测试耗时仅用于正确性与竞态验证，不作为性能基准。
