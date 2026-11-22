# Tide 流式链路观测

Gateway 在独立 HTTP 地址暴露活跃会话、入口拒绝、v2 会话终态、音频和结果保留量以及 gRPC Send 耗时。v2 压测客户端暴露首条文字、整场收尾、发送排期落后和恢复指标，并在 stdout 保存逐场 JSON Lines。Gateway、客户端及两个 Worker 命令各有 Go 运行时和进程指标。端口默认采用显式启用，以下示例均绑定回环地址。

## 本机运行

在仓库根目录的不同终端启动。先启动 Gateway、Worker 和 Prometheus，再发起压测。

```sh
go run ./cmd/asr-worker -listen 127.0.0.1:50051 -metrics-listen 127.0.0.1:9093
go run ./cmd/gateway -workers 127.0.0.1:50051 -enable-v2 -metrics-listen 127.0.0.1:9091 -max-pending-audio-bytes 32000
prometheus --config.file observability/prometheus.yml --web.listen-address 127.0.0.1:9090 --storage.tsdb.path /tmp/tide-prometheus-data
go run ./cmd/v2-loadgen -sessions 6 -interval 2s -scrape-linger 12s > /tmp/tide-v2.jsonl
```

在同机 Grafana 添加 Prometheus 数据源，地址填 `http://127.0.0.1:9090`。导入 [grafana-tide.json](grafana-tide.json) 并选择该数据源。抓取状态可从 Prometheus 的 Targets 页面核对。压测退出后其目标会显示停止抓取，可回看实验时间窗口。

过载对照可用相同命令重新启动 Mock Worker，只增加 `-processing-delay 200ms`。先单场检查正常与降速的差别。降速时预期出现 Gateway 的 `processing_backlog` 会话终态，客户端以失败状态退出并保留 JSONL。查看活跃会话及缓冲最终归零。短时峰值可能落在两次抓取之间，单场保留音频峰值由 Gateway 在清理时观测。

真实 Worker 使用相同的 `-metrics-listen 127.0.0.1:9093` 参数，通过独立 Sherpa 模块启动。Gateway 接真实模型时将 `-max-pending-audio-bytes` 设为 `0`。真实模型缺少可信处理确认。客户端可用 `-pcm /path/to/input.pcm` 发送固定 16 kHz 单声道 S16LE 输入。

## 读数口径

- Gateway 的活跃数包括 v1/v2，包含尚未结束清理和等待恢复的逻辑会话。缓冲及 Send 指标仅来自 v2。一场 Gateway `completed` 终态表示已收到整场 ACK 且本地正常清理。
- 网关缓冲统计本地保留量。音频包含在途块，结果包含未确认的更新。按处理确认触发的 `processing_backlog` 属于另一类限制，gRPC Send 计时也只覆盖发送操作。
- 客户端从 Run 开始计首条非空结果，从首次成功写出 end 的开始计到已核实 completed 的接收。客户端在一场结束后上报时延样本。观察到首条文字或 completed 的场次可以进入相应直方图，即使随后失败。缺失时长在 JSONL 为 null。
- 发送落后按首次尝试写入的音频位置计算，每场报告最大值。重放不会重复计样本。恢复的拨号次数与接回次数均在整场退出后上报。
- 逐场 JSONL 还记录 `planned_start_at`（到达计划）、`started_at`（开始此次尝试，含本地准备）、`run_started_at`（开始客户端 Run，未进入时为 null）及 `finished_at`（客户端已返回，尚未写报告）。`start_lag_seconds` 从同进程时钟计算实际发起晚点。失败场可带 `failure_kind` 和已知的 `entry_error_code`。按 `session` 核对计划，文件行顺序随各场完成次序变化。
- 用逐场报告计算批次完整完成率。仪表盘上的滑动窗口发起和完成数可能包含不同批次。P50/P95/P99 基于直方图估算，结合样本量阅读。进程采集器可用字段依系统和构建环境而异。
- 面板中的 `increase(...[1m])` 是一分钟窗口内的估算增量，可能是小数。比较两个很短的实验时，可让前一组的窗口结束与后一组的窗口开始至少相隔一分钟，精确事件数以原始计数器和 JSONL 为准。

## 首轮本机验证

用 Prometheus 3.13.5 抓取 Gateway、Mock Worker 和 v2 客户端，三个目标均可读。每组只运行一场 6 秒静音，网关处理确认预算为 32,000B。

| Mock 逐块延迟 | 客户端终态 | Gateway 终态 | 首条结果 | 收尾 |
| --- | --- | --- | ---: | ---: |
| 0ms | 完整处理 192,000B，60 个首次写样本 | completed | 460.0ms | 53.0ms |
| 200ms | 失败 | processing_backlog | 1057.3ms | 缺失 |

两组退出后都核对了活跃会话、音频字节和结果条目归零。Prometheus 校验了抓取配置并接受仪表盘的 25 条查询。验证采用本机临时端口 19090，默认的 9090 在首次准备时发生绑定冲突。以上是埋点和采集验证，容量和延迟分布需要独立负载实验。

后续已通过 Grafana 实际导入、数据源映射和显示核对。两组浏览器截图、查询及逐场记录见 [Grafana 显示链路验收](../docs/worklog/2026-11-22-grafana-acceptance.md)。
