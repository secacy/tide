# 逐条结果响应延迟诊断

从已提交源码构建独立快照，在真实模型、实际 WebSocket / TCP gRPC 下记录每条输出及其输入锚点。固定 18 场顺序与判据见 [实验设计](../../docs/worklog/2026-11-23-result-latency-experiment.md)。约需六分钟，保持主机唤醒。

```sh
GOCACHE=/private/tmp/tide-observability-gocache GOPROXY=off python3 experiments/resultlatency/run.py --model-dir /path/to/model
python3 experiments/resultlatency/analyze.py /path/to/collection --output /tmp/result-latency-summary.json
python3 -m unittest discover -s experiments/resultlatency -p test_analyze.py
```

运行入口需先提交夹具及工具，runner 只使用 HEAD 归档，不引入工作区其他变更。首次失败和未通过发送节奏检查的数据必须保留；不将筛除后的场次包装成完整实验。采集数据写在单独临时目录，不覆盖旧证据。

主指标是客户端块首次 Write 尝试至对应结果完整接收，包含模型解码及传输。INPUT_END 从实际 end Write 开始；SEGMENT_END 从包含该终点的块开始。按 origin 和 partial/final 分开统计，包含空文本更新，仅 mapper 实际发出的结果计样本。

逐条按 seq 关联 Worker、Gateway 与客户端事件。Gateway 输入等待与输出等待先在每条样本上相加，再计算分位数。复算器验证全部传递、原始偏移、累计结果数与阶段闭合，输出 nearest-rank P50/P95/P99 及原始派生行。单进程只用于可靠时钟关联，不能替代独立进程并发容量实验。

首次完整采集与归档复算结果见 [2026-11-23 实验报告](../../docs/experiments/results/result-latency-2026-11-23/README.md)。
