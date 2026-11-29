# 带负载故障档：两类长尾的离线复盘

2026-11-29。[分析前方案](../../../worklog/2026-11-29-loaded-failover-tail-review-design.md)。只读[原固定负载归档](../loaded-failover-validation-2026-11-29/README.md)，未运行模型、未产生新容量点、未修改运行时；原end/STOP档继续未通过，两档resume重叠仍未执行。

**结论：两类异常应分开处理。目前有等待区间和执行变慢的线索，还没有足够证据选择产品优化。**

## 故障前的客户端迟到

五块迟到55.93～106.20ms，发生于进程epoch约47.35～47.49秒；STOP在50.1065秒，flight轨迹结束于48.4166秒。因此该发送迟到不是本次STOP或故障重放引起；异常快照的写盘也在首个触发之后，不能反向解释触发块。

| 场 / offset | 计划→Read开始 | Read耗时 | Read结束→Write开始 | Write调用（另列） |
| --- | --- | --- | --- | --- |
| 00 / 1513600 | 55.881ms | 0.001ms | 0.050ms | 0.059ms |
| 02 / 1510400 | 54.914ms | 0.001ms | 26.120ms | 0.119ms |
| 03 / 1507200 | 62.736ms | 0.003ms | 0.028ms | 0.024ms |
| 05 / 1504000 | 36.965ms | 0.001ms | 25.965ms | 0.015ms |
| 09 / 1497600 | 63.025ms | 0.001ms | 43.173ms | 26.139ms |

五块都在原始runtime快照覆盖范围内，read日志匹配，迟到区间无STW交叠；快照内最大已记录STW为0.243ms。source协程读取前主要处于select等待，也有Running状态。不能由Waiting直接判定定时器缺陷，也不能把Running的wall区间当CPU执行时间。02/05/09在读后还有明显等待，09的Write调用本身也长，不能写成“全部延迟都在读取前”。

同进程状态采样与五块的排期区间交叠，资源采样没有交叠；status操作和客户端可能共同受调度影响。与历史ABBA隔离无稳定收益相结合，目前不支持“移动采集器即可修好”的结论，更没有Go GC调参或对象池的依据。

## 故障后的健康partial

扫描全部已完成的十个故障点（两关闭、八开启）中健康八场的普通partial，共6780条，唯一超过100ms的是end/STOP的formal-01、seq75、音频end_offset1644800。该场在非迁移目标Worker上；局部7条/恢复5条窗口中的同一慢结果造成原P95门槛失败，不能以样本少为由撤销失败。

| 同一结果的计时范围 | 时长 |
| --- | --- |
| 对应音频首次Write开始→客户端记录接收 | 100.760416ms |
| Gateway gRPC Send开始→同一结果Recv记录 | 96.826750ms |
| 该音频gRPC Send调用 | 0.010125ms |
| 两段持续时间之差 | 3.933666ms |
| 客户端记录接收→应用回调记录 | 0.037084ms |

原夹具arrival_ns在回调中采集，略晚于客户端ResultLatencies的接收时刻；首版尝试将两者等同被校验拒绝。现使用已保存的延迟与首次Write重建接收坐标，回调滞后另列，不改原数据。Gateway没有epoch，表中只比较各进程内部持续时间，没有直接相减两个进程的时间戳。

96.83ms涵盖gRPC传输/服务端接纳、Worker排队/执行/发送及Gateway Recv调度；3.93ms涵盖该区间以外的客户端/Gateway进出与协议处理，均不能叫纯网关或单向网络开销。相同variant/seq/音频锚点在另外九个故障点的延迟为13.69～16.98ms，但故障时机和系统状态不同，仅作描述性比较。

目标结果约在51.5593秒接收，原flight快照48.4166秒已结束，不能拿故障前快照解释它的运行时状态。覆盖该结果的完整聚合采样括号为51.2516～51.7692秒：Worker-01两次decode_snapshot执行累计105.012ms，其中一次位于(50,100]ms，两次累计排队约0.000584ms；Gateway和该Worker的Go GC累计暂停增量均为0，客户端为0.183ms。这里还有另一场的工作，没有逐RPC命令身份，故只能作为执行侧变慢线索，不能确认这次慢命令对应seq75，也无法把执行wall时长分为模型计算和OS抢占。

## 方案决定与复算

本轮不改准入、背压、原生线程、GC或重放策略。贸然降并发不能解释故障前抖动；迁移限速也无法修复这类早于故障的事件。若下一轮需要实测，优先复用已有逐RPC命令观察：给该完整夹具接通身份关联和固定预算，在健康结果越界时保存相应的运行轨迹；再按预登记做一次定点验证，不反复重跑到通过。这是后续建议，本轮未接线或执行。

新增linked_result验证实际Worker/RPC、触发块和唯一结果匹配，只使用同进程持续时间；允许Send与Recv交叠。135项Python检查通过，涵盖独立epoch平移不改变分解、歧义/错误所有者拒绝、回调与接收区分、因果反例、原归档与manifest双绑定。初版测试用1ns差异触发已有2ns舍入容差，修正反例到3ns；初版失败和最终日志保留。没有Go变更，不重复跑原生模型或Go全量测试。

[analysis.json](analysis.json)保存逐块runtime状态、采样交叠、唯一慢结果的RPC关联、九个同输入对照与聚合指标。[identity.json](identity.json)记录原归档与分析工具身份；[tools.tar.xz](tools.tar.xz)包含冻结Python工具、测试和日志，不重复打包原音频/模型。用原归档解包出的collection复算：

```sh
mkdir review-tools
cd review-tools
tar -xJf /path/to/tools.tar.xz
PYTHONDONTWRITEBYTECODE=1 python3 tools/loaded_tail_review.py \
  --archive /path/to/loaded-failover-validation-2026-11-29/collection.tar.xz \
  --collection /path/to/extracted/collection --output reproduced.json
```

入口校验固定原归档SHA、归档内manifest与实际解包文件，随后重算。工具搬到独立目录运行，与保存的analysis逐字段一致，见verification.json；这证明离线复算一致，不代表原性能失败已解决。
