# 单模型多流：实时阶梯筛查

2026-11-23（Asia/Taipei）。固定 Apple M2 Pro/32GiB、macOS、Go 1.26.5、Sherpa macOS SDK 1.13.8、Zipformer int8，每 recognizer 配置两原生线程。按[预登记设计](../../../worklog/2026-11-23-multistream-load-design.md)冻结未提交工作区，独立生产 Worker 进程经真实 TCP/WebSocket 连接生产 Gateway 和客户端。

**4 路共享满足本轮短场判据，8 路首次因普通结果 P95 超过 100ms 未达标。共享显著降低相同路数的 Worker RSS/CPU，但当前单 owner 方案的延迟达标路数没有超过多 Worker 基线。** 5～7 路尚未测，不能说单模型最多只有四路。

## 相同负载下的结果

每组一波完整 fast 预热，之后一波同步起流、20 秒实时输入。固定 PCM 640000B，SHA-256 `f51ebd66caf66c5b51d58386ab9611e9653d6b9f34b0c41c810265a150e045d9`，3200B/100ms；不分段、不重连。A 按场加载，B 每路一个常驻 Worker/模型，C 一个模型共享 N 条流。各档顺序交替 A/B/C 和 C/B/A；本轮尚无重复波或错峰组。

下表 partial 为原输入块首次 Write 尝试到完整结果 Read 的精确样本分位数，单位 ms；不是字级音频延迟。RSS 为同轮各 Worker 的 `process_resident_memory_bytes` 求和后取采样峰值，单位 MiB；CPU 为约 21 秒共同采样括号内的进程 CPU 核当量。RSS 包含共享页，不能当作去重后的物理内存。

| 路数 | 拓扑 | partial P95 / P99 | final 最大 | Worker RSS 峰值 | CPU 核当量 | 判据 |
| ---: | --- | ---: | ---: | ---: | ---: | --- |
| 1 | A 按场加载 | 30.65 / 32.75 | 29.90 | 594.9 | 0.27 | 通过 |
| 1 | B 常驻单流 | 31.04 / 32.09 | 39.39 | 502.6 | 0.26 | 通过 |
| 1 | C 共享多流 | 31.45 / 32.32 | 30.95 | 618.5 | 0.26 | 通过 |
| 2 | A 按场加载 | 30.56 / 33.43 | 34.88 | 927.8 | 0.53 | 通过 |
| 2 | B 常驻单流 | 34.05 / 34.44 | 24.70 | 1010.4 | 0.50 | 通过 |
| 2 | C 共享多流 | 51.94 / 56.19 | 60.43 | 489.2 | 0.42 | 通过 |
| 4 | A 按场加载 | 43.71 / 58.74 | 37.68 | 2190.7 | 1.05 | 通过 |
| 4 | B 常驻单流 | 41.48 / 43.44 | 45.33 | 1987.7 | 1.01 | 通过 |
| 4 | C 共享多流 | 71.36 / 82.72 | 92.41 | 443.8 | 0.65 | 通过 |
| 8 | A 按场加载 | 75.70 / 89.71 | 78.81 | 4361.7 | 2.23 | 通过 |
| 8 | B 常驻单流 | 77.02 / 122.23 | 76.43 | 2970.2 | 1.93 | 通过 |
| 8 | C 共享多流 | 108.59 / 117.98 | 196.28 | 619.1 | 1.10 | partial P95 未达标 |

4 路 B→C：Worker 合计 RSS 采样峰值降低 **77.7%**，共同窗口累计 CPU 降低 **35.6%**；代价是 partial P95 从 41.48ms 增至 71.36ms，仍低于本轮 100ms 门槛。这是本机单波部署对照，不是相同 CPU 硬配额对照，也不是生产容量保证。N=1 共享组 RSS 反而更高，不用单个旧 Worker 的历史 RSS 乘以路数代替实测；新进程的原生缓存/分配状态仍有变异，后续须重复观察。

## 为什么 8 路未达标

全部 45 场正式尝试均完成 completed+ACK，音频 SHA/字节和 RPC EOF 正确，逐条快照与独立单流参考一致；没有拒绝、补场、缺失测量或泄漏名额。共享 8 路并非功能失败：是 P95=108.59ms 超过预登记 100ms；P99、final、发送排期及采样质量均通过。最慢一场 partial P95 为 117.98ms，最大响应 120.89ms；每流统计在 report/summary 中保留。

执行器固定桶的窗口差给出以下 **直方图估计**，包含普通与收尾 Decode+快照命令；与客户端精确分位数属于不同样本总体：

| 共享路数 | Decode+快照命令数 | 排队 P95 估计 | 执行 P95 估计 |
| ---: | ---: | ---: | ---: |
| 1 | 65 | 0.01ms | 48.19ms |
| 2 | 130 | 41.45ms | 46.04ms |
| 4 | 260 | 50.00ms | 26.79ms |
| 8 | 520 | 83.33ms | 24.46ms |

随着共享并发增加，命令执行区间缩短，排队增加；这支持“保持计算活跃可能降低单步成本，但串行轮转等待抵消收益”的解释。没有把两个 P95 相加，也没有把执行区间称纯原生 Decode。同步起流造成的解码突发、调度与原生耗时各有多少贡献，仍需逐命令 trace 和错峰对照，不能直接归因于 CPU 降频或线程唤醒。

共享 8 路 Worker Go 堆采样峰值约 3.95MiB、分配约 2.41MiB/s；GC 近期最大暂停约 1.30ms（包含预热，非正式窗口的精确 GC P99）。当前证据更支持优先约束单模型扇入和检查排队；未将对象池列为已证明必要的优化。

## 测量质量与边界

共 1260 个普通 partial、45 个输入结束 final；相同音频的更新存在相关性，不是 1305 份独立录音。final 每点仅 N 个，表格给最大值，不用几个尾部样本声称稳定 P99。每流发送最大落后≤50ms、读块间隙≤250ms、发起落后≤50ms，完整输出与清理均通过。

每 500ms 保存原始 metrics。十二点全部有测量前/后的完整括号，无失败抓取；最大采样间隔 527.30ms，跨目标跨度最大 137.86ms，墙钟/单调时钟最大偏差 0.483ms。驱动（Gateway、客户端、观察器）成本单列在 report.json，不与 Worker 混算。

这是短时同步筛查，最高已测共享达标点为 4 路；8 路仅比门槛高 8.6ms，需重复确认。按预登记规则停止扩大，没有测 16/32，也没有虚构上限。下一步在 4～8 间细化并重复边界；再比较错峰以及“两个共享模型各带若干流”的部署，最后做多波/长分段与持续到达验证。

## 失败记录、源码与复算

工具首次在正式测量前因 fast 预热耗尽默认客户端重放缓存失败；统一设置实验缓存后，第二次 A/1 波的资源采样缺少结束括号，按判据无效并停止。两次目录、源码、日志与身份全部保留，未混入正式统计；第三次冻结完成上述十二点，没有替换不利点。详见 worklog。

[collection.tar.xz](collection.tar.xz) SHA-256：`0af1fd548126e9fda7f175ba2a90595e015c8e537ea2c6d7cac7534e37cc11c8`，3229 个文件。包含 screen 的冻结源码、身份、原始 metrics、全部会话与 RPC 观测、两次工具试运行，以及测量和后处理工具。模型/二进制不重复归档，摘要在 identity；HEAD 仅作参照，不能从 HEAD 单独重建待审的共享实现。

[summary.json](summary.json) 是预登记判据结果；[report.json](report.json) 增加命令直方图和运行时诊断，不修改任何通过/失败判定。测量使用的 run.py/analyze.py 与预冻结摘要一致；扩展后的测试及后处理另外记摘要，原始测试版本也保留。

解压到新目录，在 collection 内执行：

```sh
python3 - <<'PY'
import hashlib, json
from pathlib import Path
for name, sha in json.loads(Path('manifest.json').read_text()).items():
    assert hashlib.sha256(Path(name).read_bytes()).hexdigest() == sha, name
import sys
sys.path.insert(0, 'tools')
from analyze import summarize
root = Path('screen')
reference = json.loads((root/'reference.json').read_text())
for expected in json.loads((root/'summary.json').read_text()):
    point = root / f"{expected['streams']:02d}-{expected['mode']}"
    assert summarize(point, reference) == expected
print('manifest and all twelve points verified')
PY
python3 tools/report.py screen
```

后续已完成[边界重复与双模型部署对照](../multistream-boundary-2026-11-23/README.md)：细化到5路三波全部会话达标，6路出现整体达标而个别会话超标；2模型×4流总8路两轮通过。后续8模型基线的一轮出现P99越界，未补跑；原首轮数据保持不变，不能将它的一次通过外推为每轮稳定通过。
