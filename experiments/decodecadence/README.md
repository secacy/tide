# 原生 Decode 节奏与线程数实验

固定模型和 20 秒音频，在直接调用引擎时对照 fast/realtime × 1/2 原生线程。复用当前原生封装与 trace，每次在相同原始前缀比较，不引入网络链路或生产执行器改造。条件和八进程顺序见[预登记设计](../../docs/worklog/2026-11-23-decode-cadence-design.md)。

先提交探针与工具，采集入口只从 HEAD 快照构建，排除其他未提交工作。预计三到四分钟，保持主机唤醒。

```sh
GOCACHE=/private/tmp/tide-observability-gocache GOPROXY=off PYTHONDONTWRITEBYTECODE=1 python3 experiments/decodecadence/run.py --model-dir /path/to/model
PYTHONDONTWRITEBYTECODE=1 python3 experiments/decodecadence/analyze.py /path/to/collection --output /tmp/decode-cadence-summary.json
PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover -s experiments/decodecadence -p 'test_*.py'
```

每进程先做一次 fast 预热，再运行两个正式条件，每场前统一空闲 500ms。主统计仅使用 audio 阶段的 Decode，EOF 刷新另存。逐场及同前缀配对统计并存，文本快照严格比较，跨线程差异单独披露。累计进程 CPU 包含所有线程、Go 和可能的空闲期自旋，不能替代单次解码 CPU 时间或 CPU 运行态采样。

本轮支持判断节奏敏感性和线程配置敏感性；不能只据墙钟差异确定唤醒/降频，也不推断多流容量或网络延迟收益。

首次完整八进程结果与可独立复算的原始证据见 [2026-11-23 实验报告](../../docs/experiments/results/decode-cadence-2026-11-23/README.md)。
