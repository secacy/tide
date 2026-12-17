# Tide 流式链路观测

Gateway 在独立 HTTP 地址暴露活跃会话、入口拒绝、v2 会话终态、音频和结果保留量、内部上下行转发延迟、gRPC Send 耗时、Failover 迁移以及 Adaptive Worker（P2C + Peak-EWMA + 健康态）指标。v2 压测客户端暴露首条文字、整场收尾、逐条锚点延迟、发送排期落后和恢复指标，并在 stdout 保存逐场 JSON Lines 或稳态汇总 JSON。Gateway、客户端及两个 Worker 命令各有 Go 运行时和进程指标（Mock Worker 另暴露 `tide_mock_worker_*`，Sherpa shared 模式暴露 `tide_asr_executor_*`）。端口默认采用显式启用，以下示例均绑定回环地址。

## 本机运行

在仓库根目录的不同终端启动。先启动 Gateway、Worker 和 Prometheus，再发起压测。

```sh
go run ./cmd/asr-worker -listen 127.0.0.1:50051 -metrics-listen 127.0.0.1:9093
go run ./cmd/gateway -workers 127.0.0.1:50051 -metrics-listen 127.0.0.1:9091 -max-pending-audio-bytes 32000
prometheus --config.file observability/prometheus.yml --web.listen-address 127.0.0.1:9090 --storage.tsdb.path /tmp/tide-prometheus-data
go run ./cmd/v2-loadgen -sessions 6 -interval 2s -scrape-linger 12s > /tmp/tide-v2.jsonl
```

在同机 Grafana 添加 Prometheus 数据源，地址填 `http://127.0.0.1:9090`。导入 [grafana-tide.json](grafana-tide.json) 并选择该数据源。抓取状态可从 Prometheus 的 Targets 页面核对。压测退出后其目标会显示停止抓取，可回看实验时间窗口。

过载对照可用相同命令重新启动 Mock Worker，只增加 `-processing-delay 200ms`。先单场检查正常与降速的差别。降速时预期出现 Gateway 的 `processing_backlog` 会话终态，客户端以失败状态退出并保留 JSONL。查看活跃会话及缓冲最终归零。短时峰值可能落在两次抓取之间，单场保留音频峰值由 Gateway 在清理时观测。

真实 Worker 使用相同的 `-metrics-listen 127.0.0.1:9093` 参数，通过独立 Sherpa 模块启动。Gateway 接真实模型时将 `-max-pending-audio-bytes` 设为 `0`。真实模型缺少可信处理确认。客户端可用 `-pcm /path/to/input.pcm` 发送固定 16 kHz 单声道 S16LE 输入。

## 读数口径

- Gateway 现已统一为 v2 协议（v1 链路已下线），活跃数包含尚未结束清理和等待恢复的逻辑会话。一场 Gateway `completed` 终态表示已收到整场 ACK 且本地正常清理。
- 网关缓冲统计本地保留量。音频包含在途块，结果包含未确认的更新。按处理确认触发的 `processing_backlog` 属于另一类限制，gRPC Send 计时也只覆盖发送操作。
- 客户端从 Run 开始计首条非空结果，从首次成功写出 end 的开始计到已核实 completed 的接收。客户端在一场结束后上报时延样本。观察到首条文字或 completed 的场次可以进入相应直方图，即使随后失败。缺失时长在 JSONL 为 null。
- 发送落后按首次尝试写入的音频位置计算，每场报告最大值。重放不会重复计样本。恢复的拨号次数与接回次数均在整场退出后上报。
- 逐场 JSONL 还记录 `planned_start_at`（到达计划）、`started_at`（开始此次尝试，含本地准备）、`run_started_at`（开始客户端 Run，未进入时为 null）及 `finished_at`（客户端已返回，尚未写报告）。`start_lag_seconds` 从同进程时钟计算实际发起晚点。失败场可带 `failure_kind` 和已知的 `entry_error_code`。按 `session` 核对计划，文件行顺序随各场完成次序变化。
- 用逐场报告计算批次完整完成率。仪表盘上的滑动窗口发起和完成数可能包含不同批次。P50/P95/P99 基于直方图估算，结合样本量阅读。进程采集器可用字段依系统和构建环境而异。
- 面板中的 `increase(...[1m])` 是一分钟窗口内的估算增量，可能是小数。比较两个很短的实验时，可让前一组的窗口结束与后一组的窗口开始至少相隔一分钟，精确事件数以原始计数器和 JSONL 为准。

## 按结果输入锚点测量响应延迟

真实 Sherpa Worker 增加 `-result-input-anchors`，客户端显式开启逐条测量。

```sh
go run ./cmd/v2-loadgen -pcm /path/to/input.pcm -sessions 12 -interval 2s -result-latencies > /tmp/tide-results.jsonl
```

`result_latencies.samples` 保存每个非重复结果的 `seq`、`end_offset`、`kind`、`status`、`seconds`。没有锚点的旧 Worker 正常工作，样本标记 `missing_anchor`，时长为 null。新指标在每场退出后发布，失败场次的已有结果也保留，用 `outcome` 区分。

| kind | 计时起点 | 结果类别 |
| --- | --- | --- |
| `audio_partial` / `audio_final` | 包含输入终点的原音频块首次 Write 尝试开始 | 普通解码更新 / 定稿 |
| `segment_partial` / `segment_final` | 包含分段终点的原音频块首次 Write 尝试开始 | 固定分段刷新更新 / 定稿 |
| `input_end_partial` / `input_end_final` | 该场首次 end Write 尝试开始 | 输入结束刷新更新 / 定稿 |

终点位于块内时关联包含该终点的块，恰好位于块尾时关联前一块。重放不刷新音频或 end 起点，结果按 seq 去重。失败 Write 可能已经送达，因此也保留首次尝试，恢复等待计入响应时长。既有 `end_to_completed` 仍使用成功 end Write，含义未变。

Prometheus 新增 `tide_loadgen_v2_result_response_seconds`，按 `kind`、`outcome` 区分。以下 P95 为直方图估计，精确分位数应从 JSONL 的 `status=measured` 原始样本计算，同时披露场次、结果数及未测量比例。

```promql
histogram_quantile(0.95,
  sum by (le, kind, outcome) (
    rate(tide_loadgen_v2_result_response_seconds_bucket[5m])
  )
)
```

`tide_loadgen_v2_result_latency_samples_total{kind,status,outcome}` 统计保留观测的有效或缺失状态，`tide_loadgen_v2_timing_dropped_total{kind="chunks"或"results"}` 统计预算超限丢弃的测量。每场 `results_seen = len(samples) + dropped_results`。`-max-timing-chunks`、`-max-timing-results` 默认各 4096 条，只保存元数据，不额外保留 PCM。超限不终止转录，不能将保留前缀伪称为全场分布。

时长统一结束于完整结果消息的客户端 Read 返回，包含模型解码、链路及恢复等待。锚点表示已提交音频前缀，不是该文字对应的真实音频位置，也不是处理确认。这一指标称为**音频块到结果的响应延迟**；网关内部开销可通过 `tide_gateway_internal_*` 直方图或同进程 trace 测量。上述查询已纳入 [grafana-tide.json](grafana-tide.json)（Panel 17–18）。

同进程真实网络链路的首次完整逐条采集已完成，条件、分组分位数与原始证据见 [2026-11-23 结果响应实验](../docs/experiments/results/result-latency-2026-11-23/README.md)。

## 首轮本机验证

用 Prometheus 3.13.5 抓取 Gateway、Mock Worker 和 v2 客户端，三个目标均可读。每组只运行一场 6 秒静音，网关处理确认预算为 32,000B。

| Mock 逐块延迟 | 客户端终态 | Gateway 终态 | 首条结果 | 收尾 |
| --- | --- | --- | ---: | ---: |
| 0ms | 完整处理 192,000B，60 个首次写样本 | completed | 460.0ms | 53.0ms |
| 200ms | 失败 | processing_backlog | 1057.3ms | 缺失 |

两组退出后都核对了活跃会话、音频字节和结果条目归零。Prometheus 校验了抓取配置并接受仪表盘的 25 条查询。验证采用本机临时端口 19090，默认的 9090 在首次准备时发生绑定冲突。以上是埋点和采集验证，容量和延迟分布需要独立负载实验。

后续已通过 Grafana 实际导入、数据源映射和显示核对。两组浏览器截图、查询及逐场记录见 [Grafana 显示链路验收](../docs/worklog/2026-11-22-grafana-acceptance.md)。

## shared 模型执行器

Sherpa Worker 显式使用 `-model-lifecycle=shared -max-sessions=N -metrics-listen=...` 时额外暴露：

| 指标 | 含义 |
| --- | --- |
| `tide_asr_executor_sessions` | 包括建流、活动和实际清理的逻辑槽 |
| `tide_asr_executor_queued_commands` / `running_commands` | 等待与已选中的普通命令；运行数至多 1，不包括建流 |
| `tide_asr_executor_retained_sample_bytes` | 排队/在途 Accept 的 float32 副本有效载荷，非 RSS |
| `tide_asr_executor_queue_seconds{command}` | 命令受理到 owner 开始；撤销且未执行的命令不进入分布 |
| `tide_asr_executor_execution_seconds{command}` | owner 命令耗时；Decode 包括取快照及本地收尾，不能称纯 native Decode |
| `tide_asr_executor_commands_total{command,outcome}` | 固定命令类别与 completed/failed/skipped 次数 |

不以会话 ID 作为标签。缓存 Result 不额外排队，不新增队列样本。未启用 metrics 地址时，此适配器不安装命令计时观察器。模型初始化与建流不属于上述普通命令直方图；生命周期和容量判定仍结合结果、会话及进程指标阅读。上述指标已纳入 [grafana-tide.json](grafana-tide.json)（Panel 23–24）。

```promql
histogram_quantile(0.95,
  sum by (le, command) (rate(tide_asr_executor_queue_seconds_bucket[5m]))
)
```

## Gateway 内部延迟、Failover 迁移与 Adaptive Worker

Gateway 启用 `-metrics-listen`（以及 `-enable-worker-failover`）后暴露以下核心指标，已全部纳入 [grafana-tide.json](grafana-tide.json)（Panel 17、19–22）：

| 指标 | 类型 | 含义 |
| --- | --- | --- |
| `tide_gateway_internal_ingress_to_grpc_send_seconds` | Histogram | 上行内部延迟：WS 音频帧读出至物理 gRPC Send 完成 |
| `tide_gateway_internal_grpc_recv_to_ws_write_seconds` | Histogram | 下行内部延迟：Worker gRPC Recv 至 WS Write 完成 |
| `tide_gateway_replay_pcm_bytes` | Gauge | Failover 迁移历史保留的 PCM 字节数（含 staged 与 in-flight） |
| `tide_gateway_migrations_active` / `tide_gateway_slow_migrations_active` | Gauge | 持有迁移许可的活跃会话数 / 慢迁移追赶中的会话数 |
| `tide_gateway_migration_events_total{event}` | Counter | Worker 故障迁移与慢节点迁移事件累计（按固定 event 标签分类） |
| `tide_gateway_worker_ewma_ms{worker}` | Gauge | 各 Worker 时间衰减 Peak-EWMA Decode 耗时（毫秒） |
| `tide_gateway_worker_active_leases{worker}` / `catching_up{worker}` | Gauge | 各 Worker 当前持有的本地租约数与 Replay 追赶迁移数 |
| `tide_gateway_worker_health_state{worker}` | Gauge | 健康态枚举（`0=healthy`、`1=slow_degraded`、`2=half_open`、`3=unhealthy`） |
| `tide_gateway_worker_admissions_total{worker}` / `decode_samples_total{worker}` | Counter | 各 Worker 累计新会话路由次数与真实 Decode 样本数 |

## Mock Worker 指标

`cmd/asr-worker` 启用 `-metrics-listen` 后暴露以下 6 项运行时指标：

- `tide_mock_worker_active_streams`（Gauge）：当前活跃识别流数量
- `tide_mock_worker_streams_total`（Counter）：累计受理的识别流总数
- `tide_mock_worker_chunks_processed_total`（Counter）：累计处理的音频块总数
- `tide_mock_worker_fences_processed_total`（Counter）：累计处理的 Replay Fence 总数
- `tide_mock_worker_processing_in_use` / `tide_mock_worker_processing_waiting`（Gauge）：受限处理槽位占用数与等待队列长度
