# 带负载Worker迁移：完整预检与首轮窗口验证

2026-11-29。[实施前方案](../../../worklog/2026-11-29-loaded-failover-return-design.md) · [结果记录](../../../worklog/2026-11-29-loaded-failover-return-results.md) · [原固定计划](../../loaded-worker-failover.md)。

**12个完整点中11个通过，最后end/STOP档未通过，按原规则不再启动两档resume重叠。** 八次开启迁移的注入影响16场，会话均完整恢复、逐条转录匹配；健康64场也全部完成，但最后一档的发送排期和健康局部延迟未全达标，不能称全场景SLO验收通过或生产可用性证明。原66ms预检失败及ABBA未复现证据继续保留，没有覆盖旧结果。

## 条件与时序观察

冻结基点7444d74的实际工作树（源码/程序/模型哈希见identity），M2 Pro/32GiB、SDK1.13.8、固定十种移位音频。每模型2槽/2线程、串行owner、融合关闭；20秒独立分段、整场600秒上限。Gateway和Worker独立进程，客户端与inline资源采集同进程；没有外部负载机或生产数据。每档重新建拓扑，直接预热十场后复用同批模型；参考来自已校验旧归档，实际profile和模型/音频再次核对。

6台正常预检为10×120秒、2×50+8×70秒混合以及10×20秒尽快输入的新场probe；5台为10×120秒和同样probe。故障每档6模型/10场，源模型两场50秒、健康八场70秒，初始分布[2,2,2,2,1,1]；源故障后剩余5×2名额恰好容纳十场。STOP固定15秒后CONT，KILL核验真实退出信号。关闭对照的源隔离由夹具执行，不冒充产品能力。

ObservePacing只启用证据，不裁剪完整负载阶段。每场8192事件、整档资源和状态各16384事件，RPC65536事件/64MiB，flight快照16MiB硬限。结果与事件均有预算/丢失检查；本轮无丢记录。全部点使用原50ms发送、100/200ms partial及500ms收尾门槛；fast probe仅核对新场完整性/实际资源复用，不套实时输入SLO。

## 完整点结果

| 点 | 实时阶段完成 | 两场均追赶观测区间 | 最坏健康局部partial P95 | 最大首次Write落后 | 判定 |
| --- | --- | --- | --- | --- | --- |
| normal-w6 | 10/10 / 10/10 | — | 41.07ms | 11.15ms | 通过 |
| normal-w5 | 10/10 | — | 20.35ms | 2.01ms | 通过 |
| control-mid-kill | 8/10 | — | 44.21ms | 0.54ms | 通过 |
| control-mid-stop | 8/10 | — | 36.39ms | 0.54ms | 通过 |
| enabled-mid-kill | 10/10 | 0.369～0.389s | 36.04ms | 7.41ms | 通过 |
| enabled-mid-stop | 10/10 | 3.931～3.952s | 36.43ms | 0.52ms | 通过 |
| enabled-boundary-kill | 10/10 | 0.975～0.995s | 35.12ms | 5.93ms | 通过 |
| enabled-boundary-stop | 10/10 | 4.575～4.595s | 40.00ms | 0.39ms | 通过 |
| enabled-second-kill | 10/10 | 0.213～0.234s | 36.52ms | 0.68ms | 通过 |
| enabled-second-stop | 10/10 | 3.691～3.712s | 36.98ms | 19.20ms | 通过 |
| enabled-end-kill | 10/10 | 0.415～0.435s | 35.42ms | 0.90ms | 通过 |
| enabled-end-stop | 10/10 | 3.595～3.615s | 100.76ms | 106.20ms | 未通过 |

表中normal-w6的两项依次为长波/混合波。每点另有10场fast probe全部完成。关闭对照的8/10属于预期的两场失败；开启迁移各10/10，受影响16场的结果seq/final、完整快照/revision/锚点与参考匹配。两场均追赶来自约20ms状态采样区间，是同一故障的集群观测，不把两场当成两次独立注入；它也不同于收到新的非空结果。逐场新文本时间见compact/原summary，不输出小样本恢复P95。

各完整点的Gateway会话、迁移/保留预算、本地占用及存活Worker原生状态最终归零，可复用名额数符合隔离后的拓扑；每模型创建一次，正常退出关闭一次（KILL源无法记录Close）。全部新场probe的原生Ready、音频、输出和EOF经过实际RPC验证。这里没有声称本地归还等于远端释放。

检查点符合窗口：mid/boundary从0、second从640000、end从1280000重建；更早段没有重算。边界/end用有界发送屏障定位可观察时机，不能据此替代可控测试里的精确final提交竞态。

## 停止点与已捕获的异常

end/STOP档十场转录及后续probe全部完成，两场均追赶在故障后3.595～3.615秒，受影响场完成观测上界3.511/3.627秒。但formal-00/02/03/05/09各一个首次Write排期超50ms，分别55.93/81.04/62.77/62.93/106.20ms；该档未通过。formal-01在注入后0～5秒及恢复窗口各有同一个100.760ms partial，局部窗口P95越100ms（该场窗口7条/恢复5条；不能当作大量独立尾部样本）。

五个迟到块发生在进程epoch约47.35～47.49秒，STOP在50.1065秒：**本次发送迟到早于故障，不能归因于重放或STOP。** 快照触发于formal-05 offset1504000，783134字节；原始轨迹重解析后五块均覆盖、读日志与逐块记录一致。对应区间无STW交叠；快照全部已记录STW最大0.243ms，不能把这些迟到解释成相同量级的Go GC暂停。例formal-09的106.20ms包含读取前63.02ms、读后到Write43.17ms，Write本身另耗26.14ms；formal-05读后约25.97ms也需保留，不能统称全在定时器。

source协程有select等待，部分区间Go状态为Running；这仍是wall状态，不能区分OS调度、定时器、观测路径和实际执行的原因。未追加实验或改调度/GC策略。健康formal-01属于非迁移目标Worker；迁移目标原有两场在恢复窗口最坏局部P95为20.86ms，其他六场为100.76ms，均保留原分母，见healthy-groups。其时间交叠不能证明或排除整机竞争，局部越界仍按失败处理。

初版离线工具误用旧trace参数-d=1，Go1.26要求-d=parsed。初版summary、stderr、原工具保留；只修分析参数及解析失败时保留原业务判据，不改运行时/数据。重算后快照有效，原SLO失败不变，没有继续剩余两档。

## 中断、检查与独立复算

首个5台尝试因会话中断随进程退出，只有部分资源采样，无run.json/阶段终态。已确认无遗留进程；原目录和日志保存在interruptions，不计完成分母。续跑核验已通过6台结果和全部冻结身份，以相同二进制和新夹具重做5台；这不是对已失败点重测。原工具、续跑工具及离线参数修订分别保留，已有终态/完整/失败点不能使用续跑入口。

Sherpa默认全模块race/vet通过，129项Python检查通过。初版一项expected_chunks摘要错误及修正、中断续跑和trace错误处理回归日志均在checks；本轮没有修改产品代码、开关默认值或超时，不重复执行无关根模块全量测试。

[collection.tar.xz](collection.tar.xz)包含冻结Go、初版/离线工具、参考出处、所有完整点与中断尝试的原始客户端/RPC/资源/状态/信号/日志、异常快照及初版/最终summary。程序和模型不打包。[archive.json](archive.json)记录压缩包SHA，[identity.json](identity.json)记录运行身份。搬到新目录后按以下方式核验并复算，预期为11通过、end/STOP未通过，剩余两点未执行：

```sh
mkdir /tmp/tide-loaded-validation-check-new
cd /tmp/tide-loaded-validation-check-new
tar -xJf /path/to/collection.tar.xz
PYTHONDONTWRITEBYTECODE=1 python3 collection/offline-tools/loaded_validation.py \
  --output collection --verify --trace-tool /path/to/matching/go-trace > verification.json
```

[搬移复算已完成](verification.json)：全部哈希及12点摘要一致，原始快照重新解析并覆盖全部五块，保持最后一档未通过。

trace工具须匹配记录的SHA；提供它会从原始快照重新解析。不提供只核验缓存runtime分析。初版trace-tool.json保留当时失败的-d=1调用，offline-analysis-changes记录离线更正；执行的工具身份没有变化。

本单元按停止规则收口。下一项先复用本次原始数据，分别分析故障前的客户端等待和故障后的健康流结果链，再决定是否需要最小运行时修改；尚未启动。resume重叠两档及更广重复注入仍未验证，不称完整故障矩阵通过。迁移保持默认关闭，Gateway自身故障、节点重新入池、过载迁移和生产容量继续不在已完成承诺内。
