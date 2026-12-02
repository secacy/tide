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

---

## M1：优化前基线阶梯扫描（E1）与拐点深度 Profile 归因（E2）（2026-12-02）

### 测量口径修正（Run 1 → Run 2）

- **Run 1 踩坑（原始归档保留：`docs/experiments/results/capacity-m1-e1-e2-2026-12-02`）**：初版 `loadgen` 用单场 200 块音频的 `MaxAudioWriteLag` 再取 700+ 场的 P99，统计学上等同于全集群 **P99.995 极值**，导致 macOS 单次 35ms 定时器抖动就让 I1 误报失败并在 `N=500` 提前止步。
- **修正**：在 `internal/wsclient` 与 `cmd/v2-loadgen` 新增无分配逐块直方图 `AudioWriteLagBuckets`，按 SPEC §3.1 统计真实的**逐块 `chunk_send_lag` P99**（Run 2 实测 250–1250 路均稳定在 `0.5–1.0ms << 10ms`，彻底排除压测端失真）。

### E1 优化前基线容量阶梯曲线（120s 稳态，冻结 SLO：P95 < 5ms / P99 < 15ms / STW P99 < 10ms）

- **实验条件**：M2 Pro（8P+4E, 32GiB），`go1.26.5`，6 台独立 Mock Worker（`1MiB/8MiB` HTTP/2 窗口，单连接），Gateway `MaxSessions=4096`、`GlobalReplayBytes=3GiB`、`FenceInterval=250ms`、`P2C/EWMA + 慢迁移`，按每 ~200 路拆分独立 `v2-loadgen` 进程，`caffeinate -i` 防休眠。
- **归档路径**：`docs/experiments/results/capacity-m1-e1-e2-r2-2026-12-02/summary.json`（100 路基线见 Run 1 归档）。

| 路径模式 | 并发路数 N | 稳态场次 / 失败 | `chunk_send_lag` P99 (ms) | Gateway 内部 P95 / P99 (ms) | 客户端 `partial` P95 / P99 (ms) | Alloc Rate (MB/s) | GC (/min) / CPU% / STW P99 | Live Heap / RSS (单路 KiB) | Goroutine (/路) | GW CPU% | 判定 (I1–I5) |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| **全功能 (20s)** | 100 (R1) | 700 / 0 | — (maxP99 8.8) | 0.50 / 1.75 | 1.68 / 3.06 | 20.1 | 32.4 / 0.12% / 0.52ms | 57.9M (592) / 119.7M (935) | 11.0 | 44.0% | **PASS** |
| | 250 | 1750 / 0 | 0.50 | 0.20 / 0.70 | 0.47 / 1.39 | 50.2 | 32.0 / 0.17% / 0.20ms | 144.2M (591) / 257.1M (935) | 11.0 | 56.0% | **PASS** |
| | 500 | 3498 / 0 | 0.50 | 0.60 / 3.75 | 1.55 / 4.15 | 100.5 | 31.5 / 0.25% / 0.26ms | 291.6M (597) / 493.1M (951) | 11.0 | 105.0% | **PASS** |
| | **750 (最高达标)** | **5248 / 0** | **0.50** | **2.00 / 7.00** | **4.63 / 8.43** | **150.6** | **31.0 / 0.28% / 0.46ms** | **456.0M (623) / 768.3M (1010)** | **11.0** | **181.9%** | **PASS** |
| | **1000 (首个拐点)** | 7000 / 0 | 0.50 | **8.00 / 25.00** | **18.15 / 55.59** | 200.6 | 30.9 / 0.34% / 0.39ms | 587.6M (602) / 1001.5M (996) | 11.0 | 259.5% | **FAIL (I3)** |
| | 1250 (拐点恶化) | 8697 / **13** | 1.00 | **45.0 / 150.0** | **157.7 / 421.1** | 248.4 | 31.1 / 0.42% / 0.66ms | 756.2M (620) / 1195.7M (956) | 11.0 | 291.6% | **FAIL (I2, I3)** |
| **全功能 (30s 跨段)** | **750 (Q2 校验)** | **3000 / 0** | **0.50** | **2.00 / 10.00** | **3.61 / 7.24** | 149.1 | 35.3 / 0.32% / 0.33ms | **391.9M (535)** / 649.4M (848) | 11.0 | 168.7% | **PASS** |
| **精简转发 (20s)** | 250 | 1750 / 0 | 1.00 | 0.30 / 0.60 | 0.84 / 1.42 | 39.7 | 129.6 / 0.62% / 0.33ms | 25.4M (104) / 75.5M (195) | 7.0 | 83.9% | **PASS** |
| | 500 | 3500 / 0 | 0.50 | 0.10 / 0.20 | 0.39 / 0.76 | 79.2 | 128.8 / 0.72% / 0.23ms | 50.0M (102) / 124.3M (198) | 7.0 | 82.1% | **PASS** |
| | 750 *(单机偶发停顿)* | 5067 / 754 | 6661.6 | 325 / 7000 | 5408 / 9772 | 30.9 | 29.5 / 1.96% / 25.2ms | 91.8M / 322.2M | 7.1 | 129.5% | FAIL (I1 失真) |
| | **1000** | **7000 / 0** | **1.00** | **0.40 / 1.00** | **0.95 / 9.74** | **158.1** | **127.8 / 1.06% / 0.66ms** | **109.1M (112) / 226.5M (204)** | **7.0** | **199.7%** | **PASS** |

- **G1 / G2 核心定量结论**：
  1. **优化前容量上限与拐点**：全功能路径最高达标 **750 路**（相对真实 ASR 12 路为 **62.5× 裕量**）；**1000 路**出现尖锐拐点（I1 `send_lag=0.5ms` 完全有效、CPU 仅用 2.6/12 核，但内部 P99 飙升至 `25.0ms`，1250 路雪崩至 `150ms` 并出现 13 场 `audio_backlog_exceeded`）。
  2. **有状态高可用真实成本（1000 路同条件对比全功能 vs 精简）**：开启方向 4 重放保留 + `250ms Fence` + `P2C/EWMA` 每路多耗 **Live Heap `+490 KiB/路`**（`112→602 KiB`，其中 `~320 KiB` 为 20s 满段音频物理必需内存）、**RSS `+793 KiB/路`**、**Alloc Rate `+42.5 MB/s`（`+42.5 KiB/s/路`）**、**Goroutine `+4.0 个/路`（`7→11`）**；而精简路径在 1000 路内部 P99 仅 `1.00ms`（全功能 `25.0ms`），说明拐点根因100% 落在全功能路径内部！
  3. **Q2 跨段反直觉发现**：750 路下 `30s` 跨段活堆（`535 KiB/路`）反而低于 `20s` 满段（`623 KiB/路`），因为 `20s` 边界触发 `checkpoint` 裁剪第 1 段，生命周期平均保留时长由 `10s` 降至 `8.33s`。

### E2 拐点档（N=1000）深度 Profile 归因报告

归档目录：`docs/experiments/results/capacity-m1-e1-e2-r2-2026-12-02/e2-profile-first_inflection-n1000/pprof/`

1. **第一瓶颈（核心罪魁，绝非 GC！）：全局共享 Channel `selectgo` 锁风暴 + `FailoverPool` 全局大锁**
   - **反直觉证据**：1000 路拐点时 STW P99 仅 **`0.39ms`**、GC CPU 仅 **`0.34%`**、总 CPU 才用 `2.6 / 12` 核——瓶颈既非算力也非 GC！
   - **`mutex.pb.gz`（累计 `1,922.23s` 互斥锁等待）行号级归因**：
     - `failover_stream.go:606` (`select` 监听全局 `poolWake` / `budgetWake`)：**`806.22s` (41.9%)**；
     - `failover_stream.go:531` (`s.runtime.pool.Changed()`)：**`203.37s` (10.6%)**；
     - `failover_stream.go:721-723` (`ObserveDecodeTiming` + `ObserveFenceWait` 抢 `FailoverPool.base.mu`)：**`117.73s` (6.1%)**；
     - `failover_stream.go:458` (`releaseRetired` → `lease.Release()`)：**`15.22s` (0.8%)**；
   - **`cpu.pb.gz`（`74.13s` 样本）相互印证**：`runtime.selectgo` cum **`44.56%`**、`runtime.lock2` **`36.09%`**、`runtime.sellock` **`34.52%`**、`(*failoverStream).run` **`38.51%`**，`usleep`/`pthread_cond_wait`/`pthread_cond_signal` 合计 **`57.30%`** CPU 全耗在锁自旋与线程唤醒上！
   - **根因**：1,000 条根本没在迁移的稳态 `failoverStream`，每 50ms tick + 每次消息循环都在无条件调用 `pool.Changed()` / `budget.wake()`（抢全局锁），并把这 2 个全集群共享的 channel 塞进 `select`（Go `selectgo` 必须对所有非 nil case 的 `hchan.lock` 加解锁），制造每秒 `>10 万次` 全局互斥锁风暴！同时所有流的 `ObserveDecodeTiming` 也在抢同一把 `FailoverPool.base.mu`。

2. **第二瓶颈（总内存分配 `200.6 MB/s`，30s 分配 `11.60 GB` / `60.5M` 对象）**：
   - **`alloc_space` Top 3（合计 `67.48%`！）**：
     1. `io.ReadAll`（`coder/websocket.(*Conn).Read` 内部 512B→4096B 翻倍扩容读 3208B 帧）：**`36.67%` (`4.25 GB`)**；
     2. `(*replayHistory).reserveAt`（为重放缓冲拷贝 3200B PCM）：**`15.47%` (`1.79 GB`)**；
     3. `(*audioInputBuffer).offerAt`（为上传队列再拷贝一份相同的 3200B PCM）：**`15.34%` (`1.78 GB`)**；
   - **`alloc_objects` 其余热点**：`context.AfterFunc`（`16.3%`）+ `websocket.setupReadTimeout`（`13.9%`）+ `failoverStream.submit` / `submitCommand` 每消息 `make(chan)`（`13.0%`）+ `sendWithTimeout` 每次发送创建 timer（`3.9%`）。
   - **`inuse_space`（`381.17 MB`）**：`replayHistory.reserveAt` 占 **`78.42%` (`298.91 MB`)**（业务物理必需重放内存），框架本身仅占 `21.6%`。

### M2 定向优化排序清单（严格按 Profile 收益排序，逐项独立 A/B 验证）

| 优先级 | 优化项 | 瞄准的 Profile 证据 | 预期收益与止损/否决判据 |
| --- | --- | --- | --- |
| **Opt-1（最高优）** | **消除 `failoverStream` 全局 `selectgo` 锁风暴 + 细化 `FailoverPool` 观测锁** | `mutex` 59.6%（`1,146s`）+ `cpu` `selectgo/sellock` 44.6% | ① 仅当 `current == nil && pending == nil` 时才监听 `poolWake`/`budgetWake`（稳态流置 `nil` 零加锁）；② 给每个 Worker 的 EWMA/健康观测拆分独立每节点锁或减少 `base.mu` 临界区竞争。预期 1000 路内部 P99 从 `25ms` 暴降至 `<5ms`，容量上限大幅跃升！ |
| **Opt-2（次优）** | **消除 WS 读帧 `io.ReadAll` 扩容浪费 + 音频双拷贝** | `alloc_space` 67.5%（`io.ReadAll` 36.7% + `offerAt` 15.3% + `reserveAt` 15.5%） | ① `connectionReader` 改用 `conn.Reader(ctx)` + 单连接独占复用读缓冲（免 `sync.Pool`、零 `-race` 风险），干掉 `io.ReadAll` 36.7% 分配；② 评估 `audioInputBuffer` 与 `replayHistory` 共享只读 PCM 切片或单次拷贝。预期 Alloc Rate 降 **35%–50%**！ |
| **Opt-3（对照评估，允许否决）** | **`GOGC` / `GOMEMLIMIT` 调优评估** | 当前 1000 路活堆 ~600MiB、GC 31 次/分、STW 0.39ms、GC CPU 0.34% | 在 Opt-1+Opt-2 推高新容量上限后，A/B 实测固定内存上限下提高 `GOGC` + `GOMEMLIMIT` 对 GC 频率/CPU/P99 的影响；若主指标改善 `<10%` 则按 D4 否决并保留实测数据。 |

---

## M2：逐项定向优化、A/B 对照与新容量上限重扫（E3）

> 严格执行 **Profile-First + 逐项独立 A/B + `<10%` 否决** 纪律。在 Opt-1+2 后对新拐点 `N=1500` 补抓 pprof 时，进一步挖出第二处隐蔽的全局共享 Channel 锁风暴（Opt-3：`runV2Session` 透传全局 `g.ctx`）；最后对原计划的 GC 参数调优（编号顺延为 Opt-4）做严格同档 A/B 并按 D4 原则明确否决。

### 1. 逐项优化 A/B 对照与采纳/否决决策总表

| 编号 | 改动摘要 | Profile 触发证据 | A/B 对照关键数据（同档均值） | 复检 pprof 变化 | 决策 |
| --- | --- | --- | --- | --- | --- |
| **Opt-1** | `failoverStream.run` 稳态置 `poolWake`/`budgetWake=nil` 仅迁移缺额时订阅；`healthyMedianLocked` 改栈上 `[16]float64` 插入排序 | `N=1000` `mutex` 总等待 **`1,922.23s`**（`selectgo` 共享广播通道占 52.5%，`FailoverPool.base.mu` 占 6.1%）；CPU `selectgo` 44.6% | `N=1000` (3轮): 内部 P95/P99 `8.0/25.0ms → 0.43/0.87ms` (**-96%**), 客户端 P99 `55.6→1.67ms` (**-97%**), CPU `259.5→214.6%` (**-17%**); `N=1250` (3轮): 失败 `13→0`, 内部 P99 `150→2.58ms` (**-98%**) | `N=1000` `mutex` 总等待 `1,922.23s → 68.18s` (**-96.5%**)，`failover_stream`/`FailoverPool` 退出 Top 15 | **采纳** |
| **Opt-2** | `connectionReader` 对 `*websocket.Conn` 改用 `Reader(ctx)` + 单连接独占 4096B 复用读缓冲；`sessionWorker.offerAudioAt` 单次拷贝不可变 PCM 切片供 `replayHistory` 与 `audioInputBuffer` 只读共享；`replayHistory.staged` 改值类型去指针分配 | Opt-1 后 `N=1000` `alloc_space` `9.81GB`：`io.ReadAll` 占 **37.18%**（且触发 `16.5M` 次对象分配）、`reserveAt`+`offerAt` 双拷贝占 **29.97%** | `N=1000` (3轮): Alloc Rate `199.6 → 87.15 MB/s` (**-56.3%**), GC/min `31.3 → 13.3` (**-57.5%**), GC CPU `0.40→0.18%` (**-55.7%**), 内部 P95/P99 `0.43/0.87ms → 0.20/0.50ms` (**-50%**); `N=1250` Alloc Rate `249.5 → 108.9 MB/s` (**-56.4%**) | `alloc_space` `9.81GB → 4.03GB` (**-58.9%**)，`io.ReadAll` 清零；`alloc_objects` `51.4M → 32.8M` (**-36.1%**)，`setupReadTimeout` 对象降 **71.6%** | **采纳** |
| **Opt-3** | `handler_v2.go` `runV2Session` 为每条会话派生独立子 `sessionCtx, cancel := context.WithCancelCause(g.ctx)`（2 行代码） | Opt-1+2 重扫后在 `N=1500` 补抓 pprof，发现 `mutex` 总等待再次暴涨 30× 至 **`996.96s`**，全部指向 `session_control.go:544`（436.7s）与 `result_writer.go:220`（110.8s）——所有并发会话在 `selectgo` 中共抢全局唯一的 `g.ctx.Done()` `hchan.lock` | `N=1250` (120s): 内部 P99 `1.5→0.3ms` (**-80%**), 客户端 P99 `23.35→1.38ms` (**-94%**, 转为全过!), CPU `275.8→237.5%` (**-14%**); `N=1750`: 内部 P99 `35.0→1.5ms` (**-96%**), 客户端 P99 `429.7→14.12ms` (**-97%**); `N=2000`: 失败 `246→0`, 内部 P99 `75.0→5.0ms` (**-93%**) | `N=1500` `mutex` 总等待 `996.96s → 57.70s` (**-94.2%**)，Gateway CPU 降 **16.2%**，其中 `syscall+kevent` 纯 I/O 升至 **58.7%** | **采纳** |
| **Opt-4** | `GOGC=200` + `GOMEMLIMIT=2GiB` 对比默认 `GOGC=100`（`N=1250, 1500` 各重复 2 轮，60s 稳态） | 验证在 Opt-2 已将 GC CPU 压至 `0.25%–0.33%` 后，放宽 `GOGC` 是否仍有延迟/CPU 收益 | `N=1250`: GC/min `12.97→6.99`，但内部 P99 `0.25→0.30ms`（无收益）、客户端 P99 `1.09→1.59ms`（略劣化）、CPU `243.6→245.3%`（+0.7%）、**Peak RSS `1147→1688 MiB`（+47.2%）**；`N=1500`: 客户端 P99 `13.99→19.70ms`（劣化）、**Peak RSS `1450→1949 MiB`（+34.4%）** | 收益 `<10%`（延迟与 CPU 零提升反略劣化），且内存占用激增 34%–47% | **明确否决**（保持 `GOGC=100` 默认；仅生产容器可按需配 `GOMEMLIMIT` 作 OOM 兜底） |

原始 A/B 与复检归档目录：
- Opt-1：`docs/experiments/results/capacity-m2-opt1-lock-2026-12-02/summary.json`（含 `profile-n1000/pprof/`）
- Opt-2：`docs/experiments/results/capacity-m2-opt2-alloc-2026-12-02/summary.json`（含 `profile-n1000/pprof/`）
- Opt-1+2 120s 重扫与 `N=1500` 画像：`docs/experiments/results/capacity-m2-ladder-2026-12-02/summary.json`、`docs/experiments/results/capacity-m2-profile-n1500-2026-12-02/summary.json`
- Opt-3 120s 重扫与 `N=1500` 复检：`docs/experiments/results/capacity-m2-opt3-sessionctx-2026-12-02/summary.json`（含 `profile-n1500/pprof/`）
- Opt-4 GC A/B 否决证据：`docs/experiments/results/capacity-m2-opt4-gc-default-2026-12-02/summary.json` vs `docs/experiments/results/capacity-m2-opt4-gc-tuned-2026-12-02/summary.json`

### 2. 优化前后 120s 稳态容量阶梯完整对比（Full Mode，20s 音频，冻结 SLO: P95<5ms / P99<15ms）

| 并发路数 N | 阶段 | I1–I4 / I5 | 稳态完成 / 失败 | 网关内部 P95/P99 (ms) | 客户端净 P95/P99 (ms) | Alloc (MB/s) | GC/min / STW P99 | Live Heap (MiB / KiB/路) | Peak RSS (MiB) | GW CPU / Loadgen CPU |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| **750** | 优化前 (M1) | PASS / PASS | 5248 / 0 | `2.00 / 7.00` | `4.63 / 8.43` | 150.6 | 30.8 / `0.46ms` | 456 / 623 | 768 | 181.9% / 138.3% |
| **1000** | 优化前 (M1) | **FAIL(I3)** / PASS | 7000 / 0 | `8.00 / 25.00` | `18.15 / 55.59` | 200.6 | 31.3 / `0.39ms` | 588 / 602 | 1001 | 259.5% / 206.7% |
| **1000** | **优化后 (Opt-1+2)** | **PASS / PASS** | 7000 / 0 | **`0.20 / 0.30`** | **`0.57 / 0.97`** | **87.1** | **13.0** / `0.52ms` | 602 / 617 | 1009 | 207.7% / 194.1% |
| **1250** | 优化前 (M1) | **FAIL(I2+I3)** / PASS | 8737 / **13** | `45.0 / 150.0` | `157.7 / 421.1` | 248.8 | 30.8 / `0.52ms` | 735 / 602 | 1152 | 291.6% / 309.5% |
| **1250** | **优化后 (Opt-1+2+3)** | **PASS / PASS** | **8750 / 0** | **`0.10 / 0.30`** | **`0.62 / 1.38`** | **108.9** | **13.0** / `0.52ms` | 737 / 604 | 1153 | **237.5%** / 291.9% |
| **1500** | **优化后 (Opt-1+2+3)** | I3边界* / HWM* | 10500 / 0 | **`0.20 / 1.50`** | `8.24 / 16.41` | 130.7 | 13.5 / `0.92ms` | 861 / 588 | 1447 | 247.4% / 287.5% |
| **1750** | **优化后 (Opt-1+2+3)** | **PASS(I1–I4)** / HWM* | **12250 / 0** | **`0.20 / 1.50`** | **`1.87 / 14.12`** | 152.4 | 13.0 / `0.33ms` | 1051 / 615 | 1677 | 291.4% / 428.1% |
| **2000** | **优化后 (Opt-1+2+3)** | FAIL(I3-cli) / HWM* | **14000 / 0** | **`0.75 / 5.00`** | `23.37 / 59.83` | 174.1 | 13.5 / `1.31ms` | 1169 / 599 | 1944 | 290.0% / 397.3% |

> **关键口径与单机边界说明**：
> 1. **严格全项达标上限（含固定 `base + 8 MiB` I5 门槛）**：从优化前 **`750` 路**提升至 **`1,250` 路（+66.7%）**；且在 **`1,750` 路**（12,250 场零失败，相对真实 ASR 12 路达 **145× 裕量**）下仍满足 I1–I4 全部严格延迟与稳定性 SLO（网关内部 `0.20/1.50ms`、客户端 `1.87/14.12ms`、STW `0.33ms`）；甚至在 **`2,000` 路**（14,000 场零失败）下，Gateway 自身内部附加延迟仍仅 **`0.75 / 5.00 ms`**，端到端 `client P99 = 59.8ms` 已进入单机 M2 Pro（12 核同时承载 Gateway + 10 进程 Loadgen + 6 Mock Worker + 内核 TCP 回环）的宿主调度饱和区。
> 2. **Go 运行时 `6.0 KiB × 峰值并发` 排空后高水位发现（解释表中的 `HWM*`）**：在 `N=1000..2000` 全档位下，排空 + 2×GC 后 `active_sessions=0, replay_bytes=0, goroutine_delta=0, fd_delta=0`，但 `post_gc_live_heap` 精确收敛到 `base(~1.2 MB) + 6.0 KiB × peak_N`（例如 `N=1000` 跑 60s/4000 场为 `+5.99 MB`，跑 120s/7000 场为 `+6.03 MB`；`N=1250` 跑 5000 场为 `+7.46 MB`，跑 8750 场为 `+7.50 MB`；`N=1500/1750/2000` 分别为 `10.25 / 11.68 / 13.11 MB`）。它只与峰值并发相关、与累计会话数完全无关（98.9% 稳态堆已归还），源于 Go 运行时/容器按峰值并发扩张的高水位常驻结构（如 `gFree`/map 桶不收缩），并非内存泄漏；仅因越过 checker 固定的 `+8 MiB` 绝对容差在 `N>=1500` 触发 I5 告警。M3 E4 高频长跑将进一步用数万场滚动验证其与会话总数零相关。

---

## M3：高频换场防泄漏长跑（E4）与全量回归验证（E5）

### 1. E4 15 分钟高频换场防泄漏长跑

- **执行脚本与归档**：`experiments/asrload/capacity_m3_e4_soak.py` → `docs/experiments/results/capacity-m3-e4-soak-2026-12-03/summary.json`
- **负载配置**：Full Failover + P2C/EWMA + Slow Migration 全功能路径，并发 **`N = 1000`**（严格全项达标上限 `1250` 的 80%），稳态 **`900s`（15 分钟）**，单场 `10s` 音频，`cancel-rate = 0.10`（10% 会话在音频 `[20%, 80%]` 随机中断），5 个独立 `loadgen` 进程。
- **关键结果**：
  - **高频换场规模**：15 分钟稳态累计处理 **`95,688` 场**（**`106.3 场/秒`**，其中 `86,174` 场完整结束、`9,504` 场中途取消、`0` 次序列号错误）。
  - **延迟与 GC 稳定性（I1 / I3 / I4 全通过）**：
    - 压测有效性：`chunk_send_lag P99 = 1.0ms`，Mock Worker 处理 `P99 = 0.05ms`。
    - 延迟：网关内部上行延迟（903.6 万帧）P95/P99 = **`0.10 / 0.30 ms`**，客户端净 `audio_partial` 延迟 P95/P99 = **`0.62 / 4.46 ms`**（均远优于冻结的 `5ms / 15ms` SLO）。
    - 运行时：Alloc Rate **`92.6 MB/s`**，GC `21.4 次/分`，GC CPU **`0.354%`**，STW P99 **`0.33 ms`**，Gateway 平均 CPU `194.2%`。
  - **15 分钟稳态资源趋势与排空零泄漏验证（I5 全通过）**：

| 指标 | 前半窗均值 | 后半窗均值 | 后/前比值 | 15 分钟线性斜率 | 排空 + 2×GC 后回归结果 |
| --- | --- | --- | --- | --- | --- |
| **Live Heap (MiB)** | `390.42` | `386.77` | **`0.9907`** | **`-0.175 MiB/min`** | `1.20 MB → 7.93 MB`（`+6.73 MB < 8 MiB`，与 9.5 万场总数零相关） |
| **Goroutines** | `11,893` | `11,863` | **`0.9975`** | **`-3.06 /min`** | **`delta = 0`**（`active_sessions=0, replay_bytes=0`） |
| **Open FDs** | `1,018.0` | `1,018.0` | **`1.0000`** | **`0.000 /min`**（全程 min=max=1018） | **`delta = 0`** |
| **RSS (MiB)** | `667.46` | `684.43` | `1.0254` | `+2.08 MiB/min`（峰值 `687.5 MiB` 平台期收敛） | 稳定收敛，无持续爬升 |

  - **透明记录偶发异常**：在 95,688 场中有 **`10` 场（`0.010%`）** 因单次 macOS 宿主 ~1.4s 短暂调度毛刺（5 个独立 `loadgen` 进程同步观测到 `1.34–1.52s` 单点尖峰）触碰 `1.5s` 慢迁移硬熔断上限返回 `audio_backlog_exceeded`（触发严格 I2 告警），无任何协议错误或资源泄漏。
  - **顺带修复**：排查 E4 运行时指标时发现 `failover_entry.go` 遗漏 `w.receiver.latency = g.latency` 接线，已补齐并在 E5 真实 ASR 抽检中验证上下行直方图均正常采样。

### 2. E5 全量静态检查、竞态检测与真实 Sherpa 回归

| 验证项 | 命令 / 脚本 | 结果 |
| --- | --- | --- |
| **主模块静态检查与全量竞态测试** | `go vet ./... && go test -race -p=1 ./...` | **PASS**（含 `internal/gateway` 97.2s 全套测试，零 data race） |
| **Sherpa C++ Worker 模块竞态测试** | `cd workers/sherpa && go vet ./... && go test -race ./...` | **PASS**（零 data race） |
| **压测分析与校验器单测** | `python3 -m unittest discover -s experiments/asrload -p 'test_*.py'` | **PASS**（**223 / 223** 用例 0.81s 通过） |
| **真实 Sherpa 6×2=12 路基线回归抽检** | `experiments/asrload/capacity_m3_e5_real_asr.py` → `docs/experiments/results/capacity-m3-e5-real-asr-2026-12-03/summary.json` | **PASS**（12/12 完成、序列号严格递增、12 路中文/英文真实转写文本 **100% 逐字一致**、`uplink=1440 / downlink=456` 采样正常、排空后 `active_sessions=0, replay_bytes=0`） |

---

## M4：工程总结与简历表达沉淀

### 1. 本次压测沉淀的 3 个核心 Profile 发现与 1 项明确否决

1. **反直觉发现 #1 & #2（双层全局共享 Channel `selectgo` 锁风暴，而非 GC）**：
   - 压测到 `N=1000` 拐点时，STW P99 仅 `0.39ms`、GC CPU 仅 `0.34%`，真正卡死吞吐的是 `mutex.pb.gz` 暴露的 **`1,922s` 互斥锁等待**——稳态 `failoverStream` 无条件把集群级广播通道 `poolWake`/`budgetWake` 塞进高频 `select`；改为按需订阅后 `mutex` 等待暴降 **-96.5%**。
   - 重扫推进到 `N=1500` 时，`mutex` 再次暴涨 30× 至 `997s`，行号级 pprof 定位到 `handler_v2.go:246` 将网关全局唯一 `g.ctx` 直接传给所有并发会话，导致数千个 `runCoordinator`/`resultWriter` 协程在 `selectgo` 中共抢同一把 `g.ctx.Done()` `hchan.lock`；2 行代码派生会话级 `context.WithCancelCause(g.ctx)` 后 `mutex` 再降 **-94.2%**，用户态瓶颈彻底见底（Gateway CPU 中 `syscall+kevent` 纯 I/O 升至 `58.7%`）。
2. **内存分配热点精准剥离（免 `sync.Pool`、零 `-race` 风险）**：
   - `alloc_space` 67.5% 集中在 `coder/websocket.(*Conn).Read` 内部 `io.ReadAll`（37.2%，且引发 `16.5M` 次对象分配与 4–5 次重复 `setupReadTimeout`）以及 `replayHistory`/`audioInputBuffer` 对 3200B PCM 的双重拷贝（30.0%）。
   - 采用单连接独占 4KB 复用读缓冲（`Reader(ctx)`）+ 不可变 PCM 切片单次拷贝只读共享后，Alloc Rate 下降 **-56.3%**（`200 → 87 MB/s`）、GC 频率下降 **-57.5%**（`31.3 → 13.0 次/分`），全量 `-race` 零风险通过。
3. **Go 运行时高水位规律与有状态 HA 定量成本**：
   - 1000 路同条件对比全功能 HA vs 精简转发，量化出有状态容灾的精确每路代价：**Live Heap `+490 KiB/路`**（其中 `~320 KiB` 为 20s 满段音频物理下限）、**Goroutine `+4.0 个/路`（`7→11`）**。
   - 观测到排空 + 2×GC 后 `post_gc_live_heap` 精确按 `base + 6.0 KiB × 峰值并发 N` 收敛且经 9.5 万场 E4 长跑验证与总场次零相关，明确区分 Go 运行时高水位常驻结构与真实内存泄漏。
4. **明确否决项（Opt-4：`GOGC=200 + GOMEMLIMIT=2GiB`）**：
   - 在 Opt-2 已将默认 GC CPU 压至 `0.25%–0.33%` 后，同档 A/B 实测显示提高 `GOGC=200` 带来 **+34%–47% Peak RSS（+500 MiB）** 代价，但延迟与 CPU 零提升反略劣化，按 D4 准入原则明确否决，保持 `GOGC=100` 默认值。

### 2. 单机测试边界声明（必须随任何外部引用附带）

- 全部数据产出于单台 Apple M2 Pro（12 核 8P+4E / 32 GiB RAM，Go 1.26.5 `darwin/arm64`），Gateway、6 个 Mock Replay Worker 与多进程 `v2-loadgen` 共享同一台宿主机与内核 TCP 回环栈。
- 经 Opt-1/2/3 优化后，全功能 HA 路径在严格冻结 SLO（内部与客户端净延迟 `P95<5ms, P99<15ms`，STW `<10ms`）下的稳定达标容量由 **`750` 路提升至 `1,250` 路（+66.7%，I1–I5 全过）**，并在 **`1,750` 路**（12,250 场零失败，相对真实 Sherpa 12 路达 **145× 裕量**）仍满足 I1–I4 全部延迟与稳定性指标；`N=2000`（14,000 场零失败，Gateway 内部延迟仍仅 `0.75/5.00ms`）的端到端尾延迟上升反映的是单机 12 核宿主调度边界，而非网关逻辑极限。

### 3. 简历第 3 条（性能诊断与容量评估）参考表达

> **高并发网关容量评估与 Go 运行时调优**：构建防失真 Mock Replay 压测底座（解除 HTTP/2 默认 64KB 流控窗口瓶颈，量化有状态高可用相对无状态转发的每路开销：Live Heap +490 KiB、+4 Goroutines）；基于 `pprof`（CPU/Alloc/Mutex）与 `runtime/metrics` 定位并消除两处高并发 `selectgo` 全局共享通道锁风暴（稳态广播通道与全局 `g.ctx.Done()`，使 `mutex` 等待分别下降 **96.5%** 与 **94.2%**）及 WS 读帧 `io.ReadAll`/双拷贝分配热点（Alloc Rate 降 **56.3%**、GC 频率降 **57.5%**），同时通过 A/B 实测否决了负收益的 `GOGC=200` 调优；单机 M2 Pro 全功能路径在严格 SLO（P95<5ms / P99<15ms）下容量由 **750 路提升至 1,250 路**（1,750 路仍满足延迟与零失败要求，相对真实 ASR 具备 >100× 裕量），并通过 15 分钟 **9.5 万场** 高频建连/取消长跑验证零 Goroutine/FD/堆泄漏。
