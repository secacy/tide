# 固定 SDK 多流可行性探针

本步评审真实 Worker 的模型复用与多会话执行架构，不修改产品模型生命周期、Gateway 准入或默认名额。固定 SDK `sherpa-onnx-go-macos v1.13.8`、原 bilingual/int8、CPU/每 recognizer 两线程、greedy、关闭 endpoint。模型和两个公开 WAV 使用既有下载器及摘要。

## 运行前固定的问题和条件

1. 同一 recognizer 上串行交错多个独立 stream，是否与逐场独立识别得到相同最终快照？
2. 对所有 ready 的流使用 `DecodeStreams`，是否正常完成？批大小、单次调用耗时如何？
3. 取消并释放一条已执行过解码的流后，其他流能否完成，并在相同 recognizer 上创建新流？
4. 模型创建（含首流）、流创建、解码、释放的调用成本及阶段 RSS/CPU 是多少？

七种模式：`solo` 逐场新模型参考；`reuse` 单模型顺序重建流；`independent` 三模型、三流交错；`shared_serial` 单模型三流逐步轮转；`shared_batch` 单模型对 ready 集合批解码；`cancel_serial` / `cancel_batch` 在对应共享模式中取消第一个语音流，再创建替代流。

每种模式一个独立、非 race 测试进程；预登记三轮，顺序为正序、反序、正序，共 21 个进程槽位。每进程从两个不同语音（10.053125s / 5.1s）和 2.035s 静音创建三场输入。取消在第一个语音接纳至少 16000 原始样本且已执行解码后发生；取消不算完成。替代流重新识别示例 0，原来的两场继续。输入按 1600 样本分块但**不等待实时排期**，短末块保留，沿用 300ms/600ms padding。

所有原生调用在一个 goroutine 串行执行；批 API 内部的并行/向量化由 SDK 决定。每次从所有 ready 流各执行一步，然后重新检查；不等待凑批。**不测试任意并发 API 安全，不测试硬中断，不推算实时稳定容量或调度公平上界。** 独立三模型各两线程，共享模型两线程，资源拓扑不同；这不是同 CPU 配额的性能 A/B，也不报告吞吐提升倍数。

输入/模型、SDK Go 绑定/header/原生库、源码和程序摘要在运行前固定，执行后再核对。每个槽位保留日志、逐调用时间、逐流提交量/快照/终态及释放记录；失败或超时保留，不补场。进程预算 90s。

RSS 使用进程内 `/bin/ps` 在固定阶段观察；累计进程 CPU 使用 getrusage。这些检查在原生调用计时之外，但会影响整进程开销。RSS 包含输入、Go 运行时、调用记录、原生缓存与映射，阶段值不是峰值或模型独占内存。三模型模式在整个输入阶段同时保留三个模型；`solo` 每场结束即释放。不同进程仍共享操作系统文件缓存，不称冷启动。

## 执行与复核

从仓库根目录执行，输出目录必须不存在：

构建从独立模块执行：

```sh
cd workers/sherpa
env GOCACHE=/private/tmp/tide-multistream-gocache GOPROXY=off GOSUMDB=off \
  go test -c -o /private/tmp/tide-multistream-probe ./internal/native
cd ../..
PYTHONDONTWRITEBYTECODE=1 python3 experiments/asrmultistream/run.py \
  --model-dir /private/tmp/tide-multistream-assets-20261109-retry \
  --binary /private/tmp/tide-multistream-probe \
  --output /private/tmp/tide-multistream-collection-new
PYTHONDONTWRITEBYTECODE=1 python3 experiments/asrmultistream/verify.py /private/tmp/tide-multistream-collection-new
PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover -s experiments/asrmultistream -p 'test_*.py' -v
```

普通 Go 测试跳过 `TestRealMultistreamFeasibility`；runner 显式提供三个环境变量。工具不启动 gRPC/WebSocket，不构建产品调度器，不宣称输入提交量就是处理确认。

最终快照与同轮 `solo` 原始输出严格比较；不将其当人工参考或准确率评价。中间快照逐项比较但单独报告，批解码可能有数值差异；差异不会被规范化或改参考掩盖。清理/状态检查与文字比较分别报告。

## 批接口隔离探针（2026-11-28）

```sh
cd workers/sherpa
GOCACHE=/private/tmp/tide-observability-gocache GOPROXY=off \
  go test -c -o /private/tmp/tide-batch-probe ./internal/native
cd ../..
PYTHONDONTWRITEBYTECODE=1 python3 experiments/asrmultistream/batch.py \
  --model-dir /path/to/pinned/assets-with-test-wavs \
  --binary /private/tmp/tide-batch-probe --output /tmp/tide-batch-new
PYTHONDONTWRITEBYTECODE=1 python3 experiments/asrmultistream/batch_verify.py /tmp/tide-batch-new
PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover -s experiments/asrmultistream -p 'test_*.py'
```

模型目录须包含原四文件和`test_wavs/0.wav`、`1.wav`，逐份校验既有SHA；不自动切换模型。两轮正/反顺序共20独立进程：复现旧三流，再比较四流serial、batch1/2/4、reverse、identical与取消换流；逐Decode保存原始输入位置、步号、finished、文本/tokens/模型时间戳。每项90秒外部预算，基础设施失败停止并保留其余未运行槽位；文本差异作为结果保留，不补场。

`batch_analysis.py`是完成测量后的纯离线追加对照，直接比较forward/reverse及同音频不同伙伴，并复算/核对初始verified.json；不运行模型。固定条件与门槛见[实施前设计](../../docs/worklog/2026-11-28-batch-decode-probe-design.md)。

本轮已完成：单成员批与串行逐步等价，多成员混合输入的差异可重复；同输入批等价、反转成员顺序不改变同批结果。产品串行执行器保持不变，详细结果/成本/边界及独立复算见[报告](../../docs/experiments/results/batch-decode-isolation-2026-11-28/README.md)。
