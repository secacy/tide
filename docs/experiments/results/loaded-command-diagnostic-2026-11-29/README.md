# 单次end/STOP命令链诊断

2026-11-29。[预登记](../../../worklog/2026-11-29-loaded-command-diagnostic-plan.md)。只执行一次诊断，没有策略优化或追加复现；[旧end/STOP失败](../loaded-failover-validation-2026-11-29/README.md)保持未通过，最后两档resume重叠仍未验证。

**本次未复现旧长尾。** 32条物理RPC、30183条唯一命令记录关联有效；10场正式会话与10场新场probe均完整，逐条转录及结果位置与参考一致。正常结束及清理符合原判据。工具现在能分解本次最慢样本，但不能将它当作旧100.76ms异常的根因或性能修复。

## 条件与结果

冻结bc9b1ba的Go工作树、非race驱动和固定SDK1.13.8/模型/音频。M2 Pro/32GiB，6个独立shared Worker各2槽/2线程，Gateway独立进程，客户端/inline采集同进程。20秒独立分段、融合关闭；源两场50秒，健康八场70秒，50ms启动间隔，十场20秒尽快输入预热及后续probe。所有参考经旧归档SHA和模型/profile核验后复用。

与旧档相比，本次显式打开ObserveCommands：保留有界命令历史至停服后统一落盘，双flight各一次/16MiB，Worker测试驱动附加metadata。这些是诊断开销，不能作为无诊断容量对照，也不能把两档差异归因于性能改进。

| 指标 | 本次观察 |
| --- | --- |
| 物理RPC历史 | 32：10预热、12正式（含2替代）、10 probe |
| 唯一命令 | 30183，跨RPC无Session/Command身份混用 |
| 健康普通partial | 678条，P50/P95/P99=13.60/24.80/29.35ms，最大32.19ms |
| 最坏健康局部partial P95 | 32.19ms，原100ms门槛通过 |
| 首次Write最大排期落后 | 1.589ms，原50ms门槛通过 |
| 两场均追赶完成观测区间 | 故障后3.644～3.665秒；不是恢复P95 |
| 迁移起点 | 两场均1280000字节，即40秒独立段起点 |
| 模型资源 | 六模型RSS采样总峰约2567.8MiB，仅作诊断配置背景 |

客户端保持原逻辑会话，seq/final/锚点与参考一致；Worker0恢复后没有旧结果混入，所有存活模型最终关闭且各只创建一次。本地占用、原生会话/队列/输入保留、Gateway会话与活动迁移归零；隔离源后10个空额可复用。probe不适用实时输入的时延判据，不混入678条健康结果的分布。

发送>50ms和健康partial>100ms均为0，因此两种flight都没有正式异常快照。quality.json的未知/失败首发计数为0，本档不能提供一次真实健康异常触发的runtime证据；该机制有可控测试，不能与本次未触发混为一谈。

## 一条结果的实际分解

最慢健康结果为formal-03/seq72，end_offset1705600，Worker3/rpc-001。全部计时为各进程自身的持续时间，再比较因果包含范围；没有直接相减独立epoch。

| 同一结果的组成 | 时长 |
| --- | --- |
| 首发音频Write开始→客户端记录接收 | 32.193ms |
| Worker接纳触发块→Send开始 | 30.221ms |
| 其中本场命令排队 | 13.871ms，主要在Accept等待 |
| 其中本场执行 | 16.290ms，主要在decode_snapshot |
| Worker其他等待 | 0.060ms |
| Worker上述区间以外的合计 | 1.973ms |

排队/执行/其他三项属于同一结果，能够相加；总体各项P95不能直接相加。命令时间含OS调度等wall成本，不能称CPU用量；不同结果可能共享同一触发前缀，不累计成工作量或RTF。1.973ms包含进出Worker的传输/Gateway/客户端处理，不能命名为纯网关开销。gRPC Send→Recv在同一结果中为31.787ms，Send调用约0.021ms，Worker实际Send调用约0.009ms；这些是重叠的范围，不再与总时长相加。

分析逐条核验物理身份、绝对PCM摘要、Start/Ready、Fence/Ack、EOF、文本段/revision及所有命令唯一性，再只对健康普通partial关联前缀。两场源RPC允许取消的合法前缀和Skipped，不将其装成正常完成；两个替代RPC及其他完整RPC必须完整输入/正常EOF。缺少记录、预算耗尽或命令跨触发边界均会拒绝关联，不裁剪时间凑结果。

## 工具修正和复算

原生driver正常退出0。初版离线分析先因诊断日志的Go测试RUN/PASS包络失败，随后发现新增segment/revision字段使用小写JSON tag；均只修分析，不改原始数据、运行程序或重跑模型。初版工具、首个异常日志、offline-changes和最终工具分别保留。日志包络仅在ObserveCommands时严格接受指定测试名和成功行，未知行/FAIL不静默丢弃。首轮单元fixture遗漏Failed字段的记录和修正也在checks保留。

最终142项Python检查通过，覆盖字段映射、命令边界/分区、实际控制坐标/摘要、损坏源与完整流、日志严格性及快照覆盖。Go代码本轮未改，沿用上一步的Sherpa race/vet记录，没有重复运行无关Go检查。

[collection.tar.xz](collection.tar.xz)含冻结Go、初版/最终工具、全部原始记录及参考出处、日志、摘要和分析修订；不打包程序/模型。[compact.json](compact.json)保留便于阅读的结果，[identity.json](identity.json)和[archive.json](archive.json)记录身份。将压缩包搬到新目录解包后：

```sh
PYTHONDONTWRITEBYTECODE=1 python3 collection/offline-tools/loaded_command_diagnostic.py \
  --output collection --verify --trace-tool /path/to/matching/go-trace
```

核验所有原值/摘要后重算，应该得到32历史、30183命令、678健康partial、0条>100ms，原判据本次通过。不存在异常trace时不会伪造runtime结论。

[搬移复算已通过](verification.json)：压缩包及全部manifest核验后，用最终工具重算得到相同32条历史/30183命令/678健康结果和本次通过的判据。没有异常trace，未声称重新解析了一份不存在的快照。

本次诊断收口，不再因无复现继续跑。保留有界触发器供后续既定测试使用；旧根因未定，不据此调整准入、GC、线程或迁移限速。下一项可回到恢复与迁移重叠的独立覆盖设计，单列旧性能不确定性，不把它作为续跑旧失败批次或已覆盖场景。
