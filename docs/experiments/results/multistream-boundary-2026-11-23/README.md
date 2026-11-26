# 共享模型：4～8 路边界重复与双模型部署

2026-11-23（Asia/Taipei）。依据[预登记设计](../../../worklog/2026-11-23-multistream-boundary-design.md)，完成三轮 4/5/6/7/8 路同步短场，以及两轮总8路的三种部署交叉对照。保持上一轮的 M2 Pro/32GiB、固定 Zipformer int8、SDK 1.13.8、每模型两原生线程、20秒PCM、100ms分块和响应计时定义。每点新进程，先完整fast预热，再一波实时输入；没有替换失败点。

**单模型5流是本轮三次短场均满足整体与逐会话判据的最高已测档位；两模型各4流的总8路部署两轮均达标，显著节省相对8模型的Worker RSS和CPU。** 这提供了候选部署的依据，尚未验证连续到达或长时稳定容量。

## 边界为何不能只看总体P95

主判据沿用 partial P95≤100ms、P99≤200ms、输入结束final P95≤500ms，另需完成/ACK、音频/快照、发送节奏、资源采样和清理均通过。本轮在推荐条件中额外要求**每个会话**的partial P95≤100ms，主判据与附加条件分别保存，没有回改历史判定。

| 单模型路数 | 三波总体P95范围 | 主判据通过 | 主判据及全部会话P95均通过 | 三波最慢会话P95范围 |
| ---: | ---: | ---: | ---: | ---: |
| 4 | 70.98～76.76ms | 3/3 | 3/3 | 72.06～79.76ms |
| 5 | 81.43～88.59ms | 3/3 | 3/3 | 84.49～96.44ms |
| 6 | 90.16～93.09ms | 3/3 | 1/3 | 94.33～106.39ms |
| 7 | 100.96～108.06ms | 0/3 | 0/3 | 102.34～118.27ms |
| 8 | 108.39～112.36ms | 0/3 | 0/3 | 110.24～119.59ms |

6路的两波虽然整体达标，部分会话已经越线。它没有发生丢音频或饥饿，不能据此认定轮转实现有公平性bug；但总体P95确实不足以证明每个会话的体验。5路最慢会话已接近门槛，因此候选8路部署预先选择每模型4流，保留一定余量。本轮不能给出任意环境、任意输入下的硬上限。

## 总8路：多保留一份模型是否值得

按轮次配对，所有值都保留；RSS为同轮各Worker的 `process_resident_memory_bytes` 求和后取采样峰值，CPU为相同采样括号内的进程累计CPU除以窗口长度。RSS包含共享页，不等于去重的物理内存；线程数随模型数不同，不是同CPU硬配额实验。

| 轮次 | 部署 | partial P95 / P99 | final最大 | Worker RSS峰值 | CPU核当量 | 判据 |
| ---: | --- | ---: | ---: | ---: | ---: | --- |
| 1 | 8模型×1流 | 66.37 / 70.65ms | 78.66ms | 3492.3MiB | 1.94 | 通过 |
| 1 | 1模型×8流 | 106.81 / 115.27ms | 189.41ms | 525.8MiB | 1.11 | P95越界 |
| 1 | 2模型×4流 | 81.40 / 117.46ms | 274.02ms | 879.7MiB | 1.39 | 通过且全部会话P95达标 |
| 2 | 2模型×4流 | 77.84 / 88.74ms | 104.03ms | 1150.9MiB | 1.36 | 通过且全部会话P95达标 |
| 2 | 1模型×8流 | 110.75 / 116.59ms | 188.11ms | 511.5MiB | 1.10 | P95越界 |
| 2 | 8模型×1流 | 85.61 / 242.32ms | 107.76ms | 3170.9MiB | 1.94 | P99越界 |

相对同轮8模型基线，2模型×4流：

- Worker合计RSS采样峰值降低 **74.8% / 63.7%**，共同窗口累计CPU降低 **28.5% / 29.7%**。
- 相对1模型×8流，P95由106.81→81.40ms、110.75→77.84ms；代价是增加一份模型及CPU消耗。
- 两轮最慢会话P95为91.57/88.74ms，均在100ms内。第一轮final最大274ms，虽然低于500ms门槛，仍显示收尾波动，不能声称所有延迟维度均改善。

8模型第二轮的P99异常完整保留，不能删除、补跑或引用它的P95来宣称整轮达标。两波不足以确定该尾部波动的成因，也不足以宣称双模型在所有条件下尾延迟更稳定。

该部署复用已有shared Worker与 `CapacityRoundRobin`，未引入并行调用同一recognizer、批Decode、透明重试或迁移。两个独立owner可同时计算，各自最多四条流。真实指标在两轮各40个采样周期观察到两个Worker同时各有4条流；各进程分别有8个RPC（4个预热＋4个正式），各创建/释放一份模型。本地总名额8、每Worker名额4，不能把仅有配置的4+4当作实测分配。

## 完整性、质量与限制

全部21个点按登记顺序完成，138场正式尝试均完成completed+ACK；4002条更新与冻结独立单流参考逐条一致。全部原始PCM摘要、字节、RPC EOF、无测量丢弃、名额归还和模型实际关闭通过。主判据失败均为响应门槛，而非功能失败。没有预热失败、采样无效或补场。

全部正式采样有前后括号和完整目标，最大间隔513.40ms、最大跨目标采样跨度224.95ms、最大墙钟/单调时钟偏差0.483ms，均在登记范围内。驱动成本和逐流结果保留在report中。每点只有N个final，报告其最大值，不将它们当稳定尾概率；同一音频的结果也不等于独立录音样本。

三轮边界的运行顺序交错，两轮部署的顺序反转；每点新进程，原生缓存/分配状态仍会波动。RSS区间和单波响应如实保留，不把模型数减少比例当作内存减少比例，不用合并所有波的P95掩盖某波失败。

**下一步验证2模型×4流候选的同实例多波、持续到达和长分段行为**，观察资源是否累积以及退出后能否反复复用。之后再扩大总路数或引入更多调度策略。本轮没有取得稳定生产容量，也没有补齐可信AudioProgress、严格原生调用取消或长问诊完整记录承诺。

## 证据与复算

[aggregate.json](aggregate.json)列出每档逐波结果与推荐条件；[summary.json](summary.json)保留原判据，[report.json](report.json)附加命令桶和运行时诊断，[comparison.json](comparison.json)包含配对资源收益和实际负载分布，[conditions.json](conditions.json)保存全部21个登记点。

[collection.tar.xz](collection.tar.xz) SHA-256：`d63ac211d9cd6f448dfc0ba442d8f309a2e3ba3fb93c4d1e201357814a65472f`，3132个文件。包含实际冻结Go源码、运行时Python工具、全部点的原始metrics/结果/进程日志、独立参考身份和后处理工具。模型与二进制不重复归档，摘要在identity；核心M1/M2/M3仍未提交，不能仅从HEAD重建本次程序。

解压后在collection目录执行：

```sh
python3 - <<'PY'
import hashlib, json, sys
from pathlib import Path
for name, sha in json.loads(Path('manifest.json').read_text()).items():
    assert hashlib.sha256(Path(name).read_bytes()).hexdigest() == sha, name
root = Path('collection-data')
identity = json.loads((root/'identity.json').read_text())
for name, sha in identity['source_sha256'].items():
    assert hashlib.sha256((root/'source'/name).read_bytes()).hexdigest() == sha
for name, sha in identity['tools_sha256'].items():
    assert hashlib.sha256((root/'tools'/name).read_bytes()).hexdigest() == sha
sys.path.insert(0, str(root/'tools'))
from boundary import score, aggregate
reference = json.loads((root/'reference.json').read_text())
plan = json.loads((root/'conditions.json').read_text())['jobs']
expected = json.loads((root/'summary.json').read_text())
assert len(expected) == len(plan) == 21
actual = [score(root, reference, job) for job in plan]
assert actual == expected
assert aggregate(actual) == json.loads((root/'aggregate.json').read_text())
print('all 21 points, tools and frozen source verified')
PY
python3 postprocessing-tools/compare.py collection-data
```

后处理不更改判据。测试新增了采样遗漏整目标、NaN/计数器倒退、RPC分配、完成应用位置及推荐条件的反例；旧十二点用增强分析器重算，结果字段完全一致。

后续已完成[同实例持续观察](../multistream-sustained-2026-11-23/README.md)：功能与复用通过，严格性能未全过，包含一次轻微会话P95越界及末尾探针发送节奏超标。本页短测数据不变，不能将它外推为稳定生产容量。
