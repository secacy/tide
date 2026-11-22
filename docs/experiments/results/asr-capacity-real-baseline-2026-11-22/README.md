# 真实 ASR 逐场加载基线

日期为 2026-11-22（Asia/Taipei）。**两批各 12/12 场完整完成，全部检查通过。** 24 场均取得 200 个首次写入样本和 640,000B 最终偏移，客户端与 Gateway 完成计数一致。24 次模型创建各有对应的实际关闭，且每场闭合后都观察到 Gateway 空闲，再进入下一场。

## 条件

沿用[预登记](../../asr-capacity-baseline.md)及 [R0 校准](../asr-capacity-calibration-2026-11-22/README.md)的 20 秒固定 PCM 和双语 Zipformer int8 权重，核对模型文件及输入摘要。真实 Worker 为单进程、单会话名额、单段、逐场加载，Sherpa Go 绑定为 1.13.8，CPU 两线程。Gateway 走 v2 WebSocket，按场通过独立 gRPC 流转发。

从 `c346f9d` 的 Git 快照重建非 race 二进制，在 Apple M2 Pro、32GiB、macOS 26.6.2 上顺序跑两批。每批启动新的 Gateway、Worker、压测客户端及 Prometheus，每 25 秒发起一场。两批首场计划时刻为 23:14:38.987 和 23:20:04.447，每批首场纳入统计。

## 逐批结果

| 指标 | 第 1 批 | 第 2 批 |
| --- | ---: | ---: |
| 完整完成 | 12/12 | 12/12 |
| Worker 模型加载中位数（范围） | 557.4ms（533.7–646.4ms） | 573.7ms（520.7–600.2ms） |
| Worker 模型关闭中位数（范围） | 6.4ms（5.1–6.8ms） | 6.4ms（4.4–7.7ms） |
| 客户端首条非空结果中位数（范围） | 1,032.6ms（1,029.8–1,041.7ms） | 1,030.9ms（1,020.7–1,034.9ms） |
| 客户端收尾中位数（范围） | 48.2ms（37.0–55.0ms） | 44.6ms（27.5–52.8ms） |
| 最大音频写入晚点 | 10.9ms | 21.4ms |
| Worker RSS 首场前／采样峰值／末场关闭后 | 19.3／638.9／619.4MiB | 18.5／633.0／573.9MiB |

每批各 12 个延迟样本。加载、关闭使用 Worker 原生资源操作计时。首条非空结果从客户端进入 `Run` 开始计时，收尾从开始写 `end` 到确认 `completed`。每场首条结果、收尾、音频写入晚点分别满足 2s、500ms、100ms 门槛。全批最大发起晚点分别为 1.671ms、1.429ms。

两批全程三个目标 `up=1`，两秒采样的最大实际间隔为 2.022s。Worker RSS 分别有 153、154 个去重抓取样本。每场在客户端返回和模型实际关闭之后、下一场发起之前，都有新的 Gateway 空闲抓取，活跃会话、保留音频字节及块数和结果条目均为零。

模型关闭后的进程 RSS 在两批都明显高于首场前，各场结束后有回落和波动。逐场空闲 RSS 保留在汇总中，后续与共享模型做同条件对照时应计入进程驻留内存。当前样本覆盖每批 12 场和短间隔空闲窗口，RSS 来源及更长运行下的变化仍待定位。

## 归档和复核

[逐场汇总](summary.json)记录完整性、发起时刻、配对的模型日志和空闲采样。[原始归档](collection.tar.xz)保存 29 个文件，包括两批客户端 JSONL、Prometheus 序列、命令、驱动和退出状态。两批的临时进程均正常退出。直接用归档复算得到相同汇总，并独立核对逐场匹配、时延分布与 Worker RSS 峰值。压缩包 SHA-256 为 `338ef3602acb815fef5d00151f0c98f3b91924b6c3b18c262eeec4ef21812d64`。

复跑入口为 `python3 experiments/asrcapacity/real_baseline.py --model-dir "$MODEL_DIR" --prometheus "$PROMETHEUS_BIN"`。驱动输出临时目录，使用 `python3 experiments/asrcapacity/verify_real_baseline.py "$COLLECTION_DIR" --output "$SUMMARY_FILE"` 复算。
