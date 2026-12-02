# 工程日志：Tide Mock 网关极限压测与 Go 运行时分析

关联 SPEC：[2026-12-02-gateway-capacity-runtime-spec.md](2026-12-02-gateway-capacity-runtime-spec.md)

> 记录原则：不记流水账，仅记录 **意外**、**Profile 证据**、**采纳/否决决策** 与 **带条件的实验数据**。

---

## M0：压测底座、埋点与 E0 预检（2026-12-02）

### 底座排查与意外发现

1. **gRPC-Go Lazy Dial 导致的“假泄漏”基线偏差**
   - **现象**：E0 首轮测试结束后，I5 在 6 台 Mock（1 conn/Worker）下精确报 `fd_delta=+6, goroutine_delta=+12`；在 2 conns/Worker 下精确翻倍为 `fd_delta=+12, goroutine_delta=+24`。
   - **根因**：`grpc.NewClient` 默认采用 Lazy Dial，Gateway 启动空载采基线时 6 条 TCP/HTTP2 长连接尚未建立；流量到达后建连并常驻连接池（每条 HTTP/2 连接占 1 FD + 2 常驻 reader/writer goroutine）。
   - **修正**：在采集 `baseline` 前增加一轮极短连接预热会话并排空 + `runtime.GC()`。修正后 100 路干净基线实测 **`goroutine_delta = 0`（40→1140→40）、`fd_delta = 0`（18→18）**。

2. **gRPC 默认 64KB HTTP/2 流控窗口成为 720 路下的首个传输瓶颈（关闭 Q3）**
   - **现象**：同为 6 台 Mock Worker、720 路全功能生产路径（`20s` 满段、`~23 MiB/s` 原始音频入口，归档：`docs/experiments/results/capacity-e0-precheck-2026-12-02/summary.json`）：
     - **默认 64KB 窗口（1 conn）**：Gateway 上行内部 P99 `5.0ms`、合计内部 P99 `6.5ms`、客户端 `audio_partial` P99 `6.25ms`、`loadgen send_lag` P99 `16.92ms`（I1 失真）、Gateway CPU `189.8%`。
     - **放大窗口至 `1MiB` 单流 / `8MiB` 连接（1 conn）**：Gateway 上行内部 P99 降至 **`3.0ms` (-40%)**、合计内部 P99 **`4.5ms` (-31%)**、客户端 P99 **`4.55ms` (-27%)**、`send_lag` P99 **`8.11ms` (-52%, I1 PASS)**、Gateway CPU **`159.2%` (-16%)**。
     - **放大窗口 + 2 conns/Worker**：反略差于单连接大窗口（合计内部 P99 `7.0ms`、Gateway CPU `167.0%`、`send_lag` `22.63ms`），因单连接 8MiB 窗口已消除 HTTP/2 流控排队，加倍连接只增加了 HTTP/2 读写循环与上下文切换。
   - **决策（关闭 Q3）**：E1–E4 统一采用 **`1MiB / 8MiB` HTTP/2 窗口 + 单连接/Worker**，既消除传输层假瓶颈，也避免盲目堆连接。另实测确认 gRPC-Go 服务端未设 `MaxConcurrentStreams` 时默认无硬上限（但显式配 `4096` 防止跨版本默认漂移）。

3. **`runtime/trace` 抓取开销必须与 SLO 压测彻底隔离**
   - **现象**：E0-4（100 路）在 `30s` 稳态窗内同时触发 `pprof/trace?seconds=2`，导致 STW P99 从 `0.52ms` 抬升至 `1.84ms`、内部 P99 从 `2.25ms` 抬升至 `10.5ms`、`send_lag` 达 `48.7ms`。
   - **决策**：严格执行 E1（纯容量与 SLO 扫描，不抓 trace/CPU profile）与 E2（单独在目标档抓 `cpu/allocs/heap/mutex/block/goroutine/trace`）分离；同时确保 `ramp_s >= audio_s`（`20s` 音频至少 `22s` 爬坡），避免稳态窗前半段活堆仍在爬坡。

4. **本机环境与 Mock 底座容量预检**
   - **环境边界**：`go1.26.5 darwin/arm64`，Apple M2 Pro（`12 核 = 8P + 4E`，`32 GiB`），`ulimit -n = 1,048,575`，临时端口 `49152..65535`（16,384 个），**`kern.ipc.somaxconn = 128`**（高并发爬坡需控制每秒建连速率远低于 128）。
   - **单 Mock Worker 能力**：1 台 Mock Worker 承载 **500 并发**全功能 Replay 流（`179,200` 音频块 + `69,350` 次 Fence），自身处理延迟 **`P50/P95/P99 = 0.05ms`**、CPU 仅 **`2.1%`**、RSS `31.55 MiB`——证实 6 台 Mock 总能力远超 `3,000+` 路，不会成为假瓶颈。

### E0 干净 100 路全功能基线实测（供 Q1 定标）

- **条件**：6 台 Mock（Replay 模式，`1MiB/8MiB` 窗口，1 conn/Worker），100 路全功能路径（`20s` 满段、`250ms Fence`、`P2C/EWMA` + 慢迁移），`ramp=22s`、`steady=40s`，无 trace 干扰（归档：`docs/experiments/results/capacity-e0-precheck-2026-12-02/e0-4b-clean-baseline-100-full/summary.json`）。
- **结果（I1–I5 全部通过，据此收紧并冻结 Q1 SLO 门槛为：内部附加延迟与客户端净延迟 P95 < 5ms、P99 < 15ms，STW P99 < 10ms）**：
  - 稳态场次：`300/300`（100% 完成，0 错序，0 误慢降级），`loadgen send_lag P99 = 6.72ms < 10ms`；
  - Gateway 内部附加延迟：**上行 P95/P99 `0.50 / 1.50ms`，下行 P95/P99 `0.30 / 0.75ms`，合计上界 P95/P99 `0.80 / 2.25ms`**；
  - 客户端 `audio_partial`：**P50 `0.55ms` / P95 `1.98ms` / P99 `3.29ms`**；
  - Go 运行时：**Alloc Rate `20.15 MB/s`（`~201 KiB/s/路`，约为原始音频入口 `32 KiB/s` 的 6.3 倍）**，GC `32.9/min`，GC CPU `0.13%`，STW P99 **`0.52ms`**；
  - 单路常驻成本：**Live Heap `582.5 KiB/路`、RSS `919.3 KiB/路`、Goroutine `11.00 个/路`**；排空 + GC 后 **`goroutine_delta = 0, fd_delta = 0`**。

| 日期 | 阶段/实验 | 现象（含路数、配置与 commit） | Profile 证据 | 采取动作（采纳 / 否决） | 前后对比数据 |
| --- | --- | --- | --- | --- | --- |
| 2026-12-02 | M0 / E0-3b | 720 路全功能路径下默认 gRPC 64KB 窗口触发流控排队，CPU 达 189.8%，`send_lag` P99 16.92ms | 上行内部 P99 `5.0ms`、对比大窗口与双连接实测 | **采纳**：HTTP/2 窗口 `1MiB/8MiB` + 单连接；**否决**：2 conns/Worker | 上行 P99 `5.0→3.0ms`(-40%)，合计 P99 `6.5→4.5ms`，CPU `189.8%→159.2%`，`send_lag` `16.92→8.11ms` |
