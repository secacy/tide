# Grafana 显示链路验收

日期：2026-11-22（Asia/Taipei）。依据 [观测方案和验收计划](2026-11-22-observability-review.md) 与 `4e691e6` 中的仪表盘。**本机 Grafana、Prometheus 与 v2 客户端逐场结果核对通过。** 这一步验证了观测链路，对真实 ASR 容量没有新增结论。

## 条件与结果

使用临时 Grafana OSS 13.3.1、Prometheus 3.13.5 和 Chrome 157。Grafana 监听 `127.0.0.1:13000`，Prometheus 监听 `127.0.0.1:19090`，三个指标目标为 `9091`、`9092` 和 `9093`，抓取间隔两秒。把仓库中的仪表盘原样导入，并映射到该 Prometheus 数据源。查询 API 核对全部 16 个面板和 25 条表达式，浏览器检查图例、时区、时间范围和实际曲线。Grafana 官方发布包的 SHA-256 已核对。见 [Grafana 13.3.1 发布包](https://grafana.com/grafana/download/13.3.1?edition=oss&platform=mac)。

固定每组一场 6 秒静音输入和 32,000B 处理预算，只改变 Mock Worker 的逐块延迟。两组查询窗口相隔约 64 秒，覆盖原仪表盘的一分钟回看区间。两组均在零值已被抓取后开始，保留终态抓取时间。窗口内按两秒评估的 `up` 值均为 1，正常组 24 个评估点，降速组 18 个评估点。

| 条件 | 本机面板窗口 | 客户端与 Gateway 终态 | 首条文字 | 整场收尾 | 客户端最大发送落后 |
| --- | --- | --- | ---: | ---: | ---: |
| 0ms/块 | 20:16:34.586～20:16:48.781 | 1/1 完成，192,000B、60 个首次写样本，Gateway `completed` 增加 1 | 460.179ms | 51.896ms | 3.488ms |
| 200ms/块 | 20:17:52.570～20:18:04.441 | 0/1 完成，Gateway `processing_backlog` 增加 1 | 1063.564ms | 缺失 | 4.710ms |

正常场的活跃会话曲线从 0 升到 1 再回到 0，Grafana 有一个有限的收尾 P95 图点。降速场的首条文字仍有样本，收尾面板无有限样本，终态图里仅 `processing_backlog` 上升。两组清理后，活跃会话、保留音频字节和结果条目均归零。截图与查询能对应到同一窗口。见[正常场截图](../experiments/results/grafana-acceptance-2026-11-22/normal.png)、[降速场截图](../experiments/results/grafana-acceptance-2026-11-22/slow.png)和[汇总证据](../experiments/results/grafana-acceptance-2026-11-22/evidence.json)。

`increase(...[1m])` 对窗口边界外推，单场曲线可显示约 1.1。表中事件数取原始计数器与逐场 JSONL。直方图图点也会因桶插值不同于单场原始延迟。两秒抓取中保留音频曲线为零，表示采样点没有捕捉到占用。读这张图时仍要结合单场峰值与失败分类判断。见 [Prometheus 的 `increase` 口径](https://prometheus.io/docs/prometheus/latest/querying/functions/#increase)。

## 首次尝试与归档

官方包首轮下载超时，续传后核对完整摘要。首次 Grafana 验收中，正常场业务与查询核对通过，浏览器等待条件超时，因此降速场未启动。复验换用普通仪表盘视图，等待面板标题和实际查询响应，再保存截图。重新执行了完整的两组条件，仪表盘、PromQL、业务代码和判据未改。

[原始查询归档](../experiments/results/grafana-acceptance-2026-11-22/query-evidence.tar.xz) 包含首次正常场结果及复验两组 JSONL、Prometheus 原始响应、Grafana 查询和浏览器检查摘要。归档内 11 个文件已读回并逐项核对。临时服务均已退出。

下一步是**先登记网关转发与真实 Worker 通路的容量实验**。确定输入、到达计划、负载档位、完整完成及延迟判据，再跑首个校准档。面板用于定位趋势，逐场输出作为完成率与时延的计算依据。
