# 逐条结果延迟测量链路

2026-11-23。承接结果输入锚点，整体验证 Gateway 保留、恢复重放、客户端计时和负载工具导出。本次不运行真实容量实验，不产生新的 P95 结论。

Gateway 将 protobuf 锚点复制为自有值，随结果一起进入有界环形缓冲，输出增加可选 inputAnchor。endOffset 使用十进制字符串，origin 沿用 AUDIO_CHUNK / SEGMENT_END / INPUT_END。旧 Worker 缺省字段，旧客户端可忽略新增字段。未知 origin 透传，但不参加延迟计算。锚点不参与处理进度、背压或结果确认。

客户端新增显式 ObserveResultLatencies。测量独立于音频重放缓存，因为网关接收确认可能早于识别结果。保留原始音频写入尝试的开始时间及区间，不保留 PCM。重连和重发不刷新计时起点，结果沿用 seq 去重。Write 报错仍可能已经送达，因此首次尝试也保留，恢复等待计入延迟。INPUT_END 使用首次实际 end 写入尝试，不改变既有成功 end 到 completed 指标。

采用协调者保存写回执和结果接收时间、退出清理完成后关联的方案。它避免引入跨任务共享计时表，也避免结果先于写回执到达时误判。代价是逐条直方图在该场退出后发布，与现有负载工具一致，不用于实时告警。相较在线共享表，当前实验没有必要增加锁和中间状态。

普通及分段结果映射到 start < endOffset <= end 的原始音频块，允许分段边界位于块内。INPUT_END 必须匹配该场 end 终点。按 origin 与 partial/final 分开统计，包括空文本更新。此指标是块写入开始到结果完整接收，包含解码、传输和恢复等待，不是字级延迟或纯系统附加耗时。

块时间表和结果观测分别有配置上限，默认各 4096 条。超限保留前缀并统计丢弃量，不淘汰旧时间、不终止会话、不将缺失当零延迟。缺锚点、未知来源、位置非法、时间缺失及负时长分开标记。记录所有已校验且非重复的结果，包括失败会话的已有结果，业务回调执行前复制测量字段。无结果场次仍通过 outcome 保留分母。

v2-loadgen 通过显式开关启用，JSONL 会话报告包含有界逐条样本与完整性计数，Prometheus 按固定 kind/status 标签累计。精确分位数使用原始样本另算，不能从小样本桶估计中制造精度。样本关联、兼容性、跨块边界、恢复重放、回执竞态、预算耗尽及失败场次导出由测试验收。网关内部开销仍通过既有同进程 trace 单独核对，后续实验再扩展到逐条总体。

## 实现和验收

本步完成完整接线。Gateway 在解析时复制锚点，协调者与结果环形缓冲保留该值，writer 为每次投递构造独立可选对象。恢复时保留相同 seq、位置和来源。原有处理确认、准入和清理流程未改变。

客户端的两张有界元数据表均由协调者操作，实际 socket 写入时间仍在 writer 内紧邻 Write 采集，经既有回执通道交付。清理排空回执后统一关联，避免新建共享锁或第三个 I/O 任务。业务回调失败时仍保留已经读到的结果样本，返回值 V2RunResult.AppliedSeq 记录实际应用位置，JSONL 的 outcome 保留整场完成或失败事实。

新增测试覆盖 Worker protobuf 指针复制、未知来源透传、进度独立、结果重放不可变、客户端回执迟到、失败写入后恢复重发、重复结果去重、回调修改诊断指针、ACK 回收音频后结果迟到、块内分段位置、空输入收尾、非法位置和负时间、预算耗尽、缺少锚点，以及失败场次导出。真实 TCP gRPC + WebSocket 测试覆盖四类结果从 Worker 到客户端的计时，旧 Worker 缺锚点及测量条目耗尽时转录均完整完成。

首次恢复测试的夹具在客户端已经应用 seq=1 后，错误地构造 AckedResultSeq=0 的 ready，被既有协议校验拒绝，导致夹具等待未出现的写入。修正 ready 的累计确认位置为 1 后通过，未修改业务校验来迁就测试。

验证命令通过

```sh
GOCACHE=/private/tmp/tide-observability-gocache GOPROXY=off go test -race ./internal/wsprotocol ./internal/wsclient ./internal/gateway ./cmd/v2-loadgen -count=1 -timeout=6m
GOCACHE=/private/tmp/tide-observability-gocache GOPROXY=off go vet ./internal/wsprotocol ./internal/wsclient ./internal/gateway ./cmd/v2-loadgen
```

完整验证后补充的 ACK 回收音频测试也以定向 race 验证通过。Gateway 完整 race 包括真实网络与已有恢复场景；未重跑真实模型负载，不将可控测试延迟作为性能成果。Prometheus 注册与样本导出经过测试，查询和开关见 [观测说明](../../observability/README.md)，现有 Grafana 面板尚未新增逐条结果查询。

下一步用既定真实模型和固定音频开启两端开关，先核对结果数、来源及缺失/丢弃计数，再统计各类有效结果的精确 P50/P95/P99，并用逐条 trace 核对网关内部开销。块到结果响应包含解码和链路耗时，不能直接重命名为“纯系统附加延迟”。

随后已完成[真实模型逐条实验](../experiments/results/result-latency-2026-11-23/README.md)，537 条结果均有效，普通 partial 的块响应 P95 为 32.017ms，对应网关内部协调 P95 为 0.180ms。条件、样本边界和分段收尾另见报告。
