# 带负载客户端发送排期：固定四档诊断

2026-11-29。[预登记](../../../worklog/2026-11-29-loaded-client-pacing-design.md) · [实现记录](../../../worklog/2026-11-29-loaded-client-pacing-results.md)。原[约66ms预检失败](../loaded-worker-failover-2026-11-29/README.md)保留，没有替换或重新标成通过。

**四档均未复现>50ms发送迟到，不能宣称旧问题已修复或已找到根因。** 已补齐逐块记录和资源采集隔离能力；这次最慢块主要等待在Read之前，也有读后到Write开始的等待，实际Write调用很短。两种采集位置没有可据以宣称的稳定优劣。

## 条件与结果

同一冻结工作树/非race构建，M2 Pro/32GiB、原模型/SDK1.13.8/profile、6个独立shared Worker、每模型2槽/2线程，融合关闭、20秒分段、整场上限600秒；Gateway独立，10场不同移位音频各120秒、100ms块、50ms启动间隔。四档各新建拓扑并直连预热，固定A-B-B-A，不做故障、混合波或fast probe。原参考经旧归档SHA核验后复用，模型/输入和实际profile再次核对。

A为HTTP/OS RSS/落盘资源采集与driver同进程；B将该任务移到独立子进程。两组状态轮询均留在driver，周期不变。两组同开有界逐块观察和flight recorder，因此属于有诊断开销的比较，不是原无诊断构建容量验收。

| 档位 | driver / collector PID | 首次音频Write最大排期落后 | >50ms块数 | 普通partial P95/P99 |
| --- | --- | --- | --- | --- |
| A1 inline | 99841 / 99841 | 14.62ms | 0 | 23.97 / 28.93ms |
| B1 external | 907 / 991 | 40.61ms | 0 | 24.24 / 26.98ms |
| B2 external | 1839 / 1860 | 18.81ms | 0 | 24.72 / 31.52ms |
| A2 inline | 2603 / 2603 | 21.57ms | 0 | 24.87 / 27.62ms |

每档12,000块均逐块关联，重算最大lag与原客户端MaxAudioWriteLag一致；四档共48,000块无丢记录。每档1,488个普通partial；全部40场正常completed/ACK，输入、快照、revision、全局锚点和结果seq/final与独立参考匹配。每档6个模型各创建/关闭一次，零误迁移、结束后Gateway/原生预算归零，本地12个Lease归还。

逐场/20秒音频窗口partial及刷新、发送/资源采样的本次120秒波数值门槛均通过；最差音频窗口P95分别31.50/27.47/34.56/32.41ms。**不等于原完整故障前置已通过**：同实例50/70秒混合、真实新场probe、5模型预检和真实故障仍未在本单元执行。各档重新建模，也不能写成同实例连续8分钟。

## 最慢块具体等在哪里

所有分解均为同一客户端进程单调时钟：

`Write开始−计划 = Read开始−计划 + Read耗时 + Write开始−Read结束`

Write调用耗时另列。Read前包括定时器等待/唤醒、goroutine调度、读取前分配等；读后到Write开始包括事件交付、协调、编码和writer调度，不直接称网络或纯队列延迟。

| 档位 / 最慢块offset | Read前 | Read耗时 | 读完→Write开始 | 实际Write调用 |
| --- | --- | --- | --- | --- |
| A1 / 48000 | 14.597ms | 0.001ms | 0.023ms | 0.030ms |
| B1 / 3552000 | 40.599ms | 0.000667ms | 0.011ms | 0.350ms |
| B2 / 2326400 | 16.650ms | 0.001ms | 2.163ms | 0.013ms |
| A2 / 809600 | 17.120ms | 0.002416ms | 4.447ms | 0.037ms |

Read前占各档最慢块落后的79.37%～99.97%。可以定位这些块的主要等待区间，但没有runtime快照时仍不能细分为定时器、分配或调度原因，更不能将它套回旧66ms。

同进程资源HTTP/ps/扫描和状态轮询已记录。A2最慢块与一次62ms状态HTTP操作交叠；A1/B1有较短状态交叠，B2没有。操作可能同时受调度影响，**重叠不证明状态HTTP阻塞了源读取**。external资源拥有独立epoch，未与客户端monotonic数值直接相减。所有原值供进一步按同进程/粗wall锚点区分。

## 观测开销与局限

- 每场8192事件，状态与资源各独立8192事件；observer只追加有界内存，全部客户端Run结束后才保存时间线，避免逐场落盘扰动仍在跑的其他场。
- 资源采集两组包含同样目标集合。inline的collector/driver为同PID alias，不能将其CPU/RSS重复相加；external有真实独立PID及EOF停止/join记录。Worker RSS使用OS PID读数，包括暂停源的能力已由自建暂停进程测试验证；本轮没有暂停Worker。
- 每进程只在首次>50ms时保存一个16MiB硬限flight快照。四档均未触发，因此**没有异常runtime trace**，不能借本轮定位旧STW或source状态。若触发，后续快照写盘可能影响后来事件，首个触发与后续计数必须区分。
- ABBA只给四次同机有限观察，温度、系统背景等未完全控制；B1最大值大于两次A，不足以反向宣称inline更好，也不支持“外部采集已解决旧迟到”。没有为了复现追加第五档或降低快照阈值。

## 验证和复算

Sherpa全模块默认race、vet、118项Python检查通过。新增测试覆盖独立collector的ready/EOF/幂等join、记录预算归属、延迟分解、交叠和缺块反例。诊断/采样开关默认不影响原故障夹具工作负载；产品代码、50ms门槛和Worker调度策略未改。

[collection.tar.xz](collection.tar.xz)包含冻结Go、原始及最终工具、引用参考/出处、四档全部客户端/逐块/RPC/状态/资源记录、日志与检查。[identity.json](identity.json)和[archive.json](archive.json)记录源码/二进制/模型/归档身份；程序和模型不打包。最终离线工具仅增强摘要、trace工具身份校验及可再生成解析文本清理，不改原数据；初版工具和summary保留。

```sh
mkdir /tmp/tide-loaded-pacing-check-new
cd /tmp/tide-loaded-pacing-check-new
tar -xJf /path/to/collection.tar.xz
PYTHONDONTWRITEBYTECODE=1 python3 collection/offline-tools/loaded_pacing.py \
  --output collection --verify
```

有runtime快照时，可加`--trace-tool /path/to/matching/go-trace`从原始trace重解析；不提供则只核验缓存runtime分析。**本轮无快照**，提供工具只核验版本/摘要，不会产生旧异常的运行时证据。搬移后的复算重现四档“记录有效、未复现迟到”。

本诊断单元收口，根因仍未定。下一项回迁移主线，保留有界逐块证据，先补齐正式正常预检，再依原规则推进；没有依据修改Worker或加对象池。当前external实现仅用于无故障诊断；若要用于真实STOP/KILL还需停采源的跨进程交接，不能直接打开当成已接通。也可沿用inline采集并保留诊断，不强制用尚无性能收益证据的隔离方案。
