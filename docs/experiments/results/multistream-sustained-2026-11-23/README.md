# 两模型×4流：同实例持续运行观察

2026-11-23（Asia/Taipei）。按[预登记计划](../../../worklog/2026-11-23-multistream-sustained-design.md)，同一Gateway及两个shared Worker连续运行约488秒，期间不重启、不强制GC、不补场。固定M2 Pro/32GiB、SDK 1.13.8、Zipformer int8、每模型两原生线程、每Worker四个名额。独立pilot先通过完整性、采样及短尾校验，不计正式性能成果。

**完整性、资源复用、持续到达和120秒分段流已有有效证据，但本轮没有通过全部性能门槛。** 第三波有一场P95轻微越界；末尾新场探针发送节奏不达标。不能把一次短测的“两模型8流达标”升级为稳定容量结论。

## 实际负载和响应

先8场fast预热，再五波同步8×20秒；接着固定每4秒发起20/40/20秒循环的40场，计划不依赖前场完成；再8×120秒流，最后8×20秒新场探针。每阶段自然清理后观察5秒空闲。共96场正式会话，另8场预热；到达阶段采样最高7路，长流阶段采样8路，不称全程恒定8路。

Worker整场上限120秒，每20秒换一个online stream，保持原RPC及模型占用。Gateway/客户端缓存仍为1MiB/256块，未随整场时长扩大；120秒源有1200块，时序测量预算未耗尽。独立单流分段参考在另一个已退出进程生成，避免其原生模型内存污染驱动RSS。音频为固定20秒源循环，不代表真实问诊质量或自然分段效果。

下表普通partial从原音频块首次Write尝试到完整结果Read计时。各场P95≤100ms、普通P99≤200ms、刷新P95≤500ms；发送落后≤50ms是单独的负载质量判据。

| 阶段 | 普通partial P95 | 最慢会话partial P95 | 判定 |
| --- | ---: | ---: | --- |
| 第1波8路 | 89.11ms | 93.09ms | 通过 |
| 第2波8路 | 92.35ms | 96.95ms | 通过 |
| 第3波8路 | 92.45ms | **100.24ms** | 一场P95越界 |
| 第4波8路 | 88.86ms | 93.41ms | 通过 |
| 第5波8路 | 94.05ms | 96.70ms | 通过 |
| 固定到达40场 | 56.52ms | 79.60ms | 通过；实际采样最高7路 |
| 8条120秒流 | 86.26ms | 90.09ms | 通过 |
| 末尾8路探针 | 83.74ms | 90.89ms | **7场发送落后超50ms**；不计达标容量 |

第三波 `wave-3-002` 的P95为100.239333ms，超过100ms门槛，未四舍五入为通过。整波P95低于100ms不足以证明每个会话都达标。

探针七场最大发送落后为58.9～64.3ms，读块最大间隙约159～163ms；全部完成，但没有维持登记的发送节奏。相近幅度不证明它们发生在同一时刻，当前仅有每场最大值，缺少逐块时间线。来源可能涉及负载端调度、共享运行时或链路等待，尚未定位，不能直接归因于Worker。采集器报告的近期GC最大暂停约1.67ms，也不能直接解释约60ms发送落后；它不是与该事件对齐的原始GC轨迹。

这些失败均保留，不重跑替换、不放宽门槛。严格总判定为false（summary中的wave-3及probe失败），性能验收与功能完成分开。

## 120秒流的六个窗口

同一场RPC内六段，每段20秒，末尾恰好分段边界，不多发空段final。按窗口单独复算，避免120秒总体P95掩盖退化：

| 段 | 8场汇总普通partial P95 | 窗口内最慢会话P95 |
| ---: | ---: | ---: |
| 1 | 85.44ms | 92.64ms |
| 2 | 89.74ms | 93.62ms |
| 3 | 89.13ms | 92.65ms |
| 4 | 84.54ms | 90.50ms |
| 5 | 81.45ms | 83.31ms |
| 6 | 84.62ms | 89.44ms |

长流在本次120秒内未观察到持续延迟恶化；这不等于任意问诊时长均有保证。每个segment final及整场completed/ACK分别检查，原始输入锚点跨段累计，不冒充可信处理确认。

## 资源与完整性

- 96场正式会话全部completed+ACK，4321条更新与独立参考逐条一致；音频字节/SHA及RPC EOF完整。104条RPC包含8场预热，没有恢复、重试或隐式新RPC；每个Worker全程仅创建一个模型，末尾实际关闭。
- 每个空闲期，Gateway活动会话、Worker槽/命令/在途样本预算、音频/结果保留量均观察归零，八份本地Lease均可取得再归还。末尾历史观测trace保留数为0。
- Worker空闲goroutine合计约28～29，驱动各空闲期均31，未见随阶段累积。驱动包含Gateway、客户端、输入和观测，不能把其heap除以路数当作网关单会话成本。
- Worker RSS采样峰值约1067.4MiB。空闲RSS中位数预热后1054.6MiB、长流后485.7MiB、探针后392.8MiB；没有持续上升，但RSS下降不能解释为模型已提前释放。原生分配器/页面驻留的具体贡献未分解，本轮不拿它计算新的优化比例。
- 长流后的驱动空闲heap约67.6MiB，后续探针后约7.4MiB，期间没有强制GC。每场结束后即落盘并释放历史对象；输入及长场观测的暂态分配与真正资源泄漏分别看待。

资源采样每500ms，所有阶段都有前后括号及完整目标，最大间隔508.68ms、目标间跨度80.09ms、墙钟/单调偏差10.78ms，采样质量均通过。发送质量失败不等于资源采样失败。模型持续寿命约486秒，测试进程整体约488秒。

## 下一步

优先定位发送滞后并校准负载工具：分离客户端与Gateway进程，收集有界的逐块实际读取/写入时刻，再与运行时/GC/链路事件关联。当前不能断言是模型退化，也不应继续堆短测次数直至“碰到通过”。保持原数据及门槛，定位后再评估两模型4流的延迟余量、部署扇入或其他拓扑。

本轮证明了候选在已覆盖场景下的传输完整、分段和资源复用；严格持续性能尚未通过。可信AudioProgress、原生硬取消、长期多样输入和异常恢复仍是独立能力边界。

## 证据与复算

[summary.json](summary.json)保留全部phase/会话的判据及失败原因；[details.json](details.json)含六段窗口和空闲资源趋势；[plan.json](plan.json)保存所有到达时间和时长。fast预热只验完整性、采样和清理，其响应时长不参加实时SLO，JSON中realtime=false。

[collection.tar.xz](collection.tar.xz) SHA-256：`cb9b41cdf0eebf259c3293ba7b1f8ecc15d6c6fc7aed7e2b4d8c1f12b441ccef`，3823个文件。formal及pilot分别保留实际冻结源码、Python工具、参考、原始metrics、逐场结果和进程日志；postprocessing-tools另存窗口复算工具。模型/二进制不重复打包，摘要在identity；不能仅从不含待审代码的HEAD重建。

解压后在collection内执行，可核对文件与两次完整判定（包括false）：

```sh
python3 - <<'PY'
import hashlib, json, sys
from pathlib import Path
for name, sha in json.loads(Path('manifest.json').read_text()).items():
    assert hashlib.sha256(Path(name).read_bytes()).hexdigest() == sha, name
for name in ('formal', 'pilot'):
    root = Path(name)
    identity = json.loads((root/'identity.json').read_text())
    for path, sha in identity['source_sha256'].items():
        assert hashlib.sha256((root/'source'/path).read_bytes()).hexdigest() == sha
    for path, sha in identity['tools_sha256'].items():
        assert hashlib.sha256((root/'tools'/path).read_bytes()).hexdigest() == sha
sys.path.insert(0, 'formal/tools')
from sustained_analysis import analyze
for name in ('formal', 'pilot'):
    root = Path(name)
    assert analyze(root) == json.loads((root/'summary.json').read_text())
print('formal and pilot recomputed, including failed gates')
PY
python3 postprocessing-tools/sustained_details.py formal
```
