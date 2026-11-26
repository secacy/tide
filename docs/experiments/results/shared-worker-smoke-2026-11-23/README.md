# 共享模型：真实双流功能验证

2026-11-23，macOS/CPU、Go 1.26.5、Sherpa macOS SDK 1.13.8，固定 Zipformer int8、NumThreads=2。使用当前未提交的 M1/M2/M3 工作区构建，**不能仅从 HEAD 重建本次程序**。归档保存相关 Go 源码、两模块依赖清单、逐文件摘要及 Worker 二进制摘要；HEAD 仅作为历史参照。模型和动态库不重复打包。

[实现与方案记录](../../../worklog/2026-11-23-shared-worker-integration.md)说明唯一 native owner、独立流、名额和故障边界。本轮只验证可用性、输出一致性和所有权，没有运行实时容量阶梯。

## 实际结果

真实独立进程同时保留两条有声流，额外 RPC 被拒绝；取消一场后另一场正常完成，静音替代场无残留文本。无效 gRPC/指标监听均回滚已加载模型，正常停服只释放一次模型。

生产 Gateway 处理器通过 `NewWithAllocator` 对这个后端配置两个本地名额，总会话上限设三；额外会话在池层拒绝，不增加 Worker RPC。两份不同公开音频通过实际 TCP/WebSocket 链路，单段和一秒固定分段分别运行。音频 0 截取到 10 秒以检查准确边界，音频 1 为 5.1 秒以检查短尾；完整 WAV 摘要固定于测试源码。

| 模式 | 输入 | 结果更新 | final | 成功恢复连接 |
| --- | --- | ---: | ---: | ---: |
| 单段 | 10 秒语音 0 | 17 | 1 | 1 |
| 单段 | 5.1 秒语音 1 | 12 | 1 | 0 |
| 1 秒分段 | 10 秒语音 0 | 22 | 10 | 1 |
| 1 秒分段 | 5.1 秒语音 1 | 16 | 6 | 0 |

每组主动丢弃第一场 offset=6400 的音频块并关闭该 socket；接回后仍只有原来的两个 Worker RPC。核对输入 SHA、每条快照/seq/final/锚点与独立单流参考一致。全部 67 条结果的客户端锚点关联有效，无测量丢弃；完整 completed/ACK、池名额和原生槽归还均通过。普通驱动及 race 驱动各通过一次，Worker 使用同一非 race 二进制。

这些输入经门控保持两场同时存活，再尽快发送；表格是功能断言分母，不是稳定容量、准确率或性能收益。原始客户端时间只用于关联检查，不计算或发布延迟分位数。全仓回归中的 CLI 超时及串行复查均如实保留，详见 worklog。

## 复现与核对

在 `workers/sherpa` 目录：

```sh
go build -o /tmp/tide-shared-worker ./cmd/asr-worker
TIDE_SHERPA_MODEL_DIR=/path/to/pinned/model \
TIDE_SHERPA_WORKER_BIN=/tmp/tide-shared-worker \
TIDE_SHERPA_SHARED_EVIDENCE_DIR=/tmp/tide-shared-evidence-new \
  go test -v ./cmd/asr-worker -run '^TestRealShared' -count=1 -timeout=120s
```

证据目录使用新路径。测试源码及固定 WAV 摘要见归档 `source/workers/sherpa/cmd/asr-worker/shared_integration_test.go`。启动模型、发流、网络握手/取消和原生实际释放都由测试检查；模型释放日志在实际 Wait 完成后才发布。

[collection.tar.xz](collection.tar.xz) SHA-256：`54066a4f1f97512c41ff3f2f2341c45eb19e1061a01b6f6b816043db25c7f122`。包含 338 个文件（含 manifest），`functional` 为普通驱动结果，`race-driver` 为 race 驱动复核；`identity.json` 保存源码/程序/模型身份；`summary.json` 与这里的[结果汇总](summary.json)对应。

解压到新目录后，在 `collection` 内执行，可独立核对文件完整性和逐条对照：

```sh
python3 - <<'PY'
import hashlib, json
from pathlib import Path
for name, sha in json.loads(Path('manifest.json').read_text()).items():
    assert hashlib.sha256(Path(name).read_bytes()).hexdigest() == sha, name
for run in ('functional', 'race-driver'):
    cases = sorted(Path(run).rglob('case-*.json'))
    assert len(cases) == 4
    for path in cases:
        d = json.loads(path.read_text())
        assert d['reference'] == d['shared'], path
        c = d['client']
        assert c['Completed'] and c['CompletionAckWritten']
        assert c['FinalOffset'] == d['input_bytes']
        assert c['AppliedSeq'] == len(d['shared'])
        l = c['ResultLatencies']
        assert l['results_seen'] == len(d['shared'])
        assert l['dropped_results'] == l['dropped_chunks'] == 0
        assert all(s['status'] == 'measured' for s in l['samples'])
print('manifest and all response comparisons verified')
PY
```

RPC 数量和音频转发摘要在测试运行时断言；公开 case JSON 保存完整输入摘要、参考和共享输出及客户端结果，不包含恢复凭据。
