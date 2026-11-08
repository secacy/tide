# 固定 SDK 多流可行性证据

2026-11-09。[运行前条件与工具](../../../../experiments/asrmultistream/README.md)、[评审结论](../../../worklog/2026-11-09-real-asr-multistream-feasibility.md)。

- `collection.tar.xz`：获准运行后的完整 21 槽位、逐调用/逐流结果、阶段 RSS/CPU、源码/SDK 契约副本、运行前后资源摘要、独立复核输出。模型、WAV、程序和动态库不入库。
- `sandbox-denied.tar.xz`：首次 21 槽位在加载模型前因 `/bin/ps` 被沙箱拒绝的原始目录；无模型创建，全部环境失败，不参与原生行为分母。
- `archive-index.json`：两份压缩包及其中 151 份文件的 SHA256 与大小。解包后可以逐份核对。
- `SDK-LICENSE`：固定 SDK 源码副本的原许可证。动态库只记录身份，不复制。
- `hardware.json`：采集后通过只读 sysctl 核对的硬件；不冒充运行前冻结项。

解包到新目录，使用归档中的复核器独立复算：

```sh
tar -xf collection.tar.xz
PYTHONDONTWRITEBYTECODE=1 python3 \
  collection/sources/experiments/asrmultistream/verify.py collection
```

预期结构和清理检查通过，`processes=21`、`completed_streams=63`、`canceled_streams=6`；**`all_final_equal=false`、`all_snapshots_equal=false` 是保留的实际发现，不能改写为全通过。** 非批模式中的独立参考 9 场、其余完成 36 场均一致；两类批模式共 18 场，9 场最终快照不同，三轮重复。

本步决定进入串行多流架构设计，暂缓批解码。非实时单执行者探针不等于网络组合验收、任意并发安全或稳定服务容量。不同模型数量也改变了线程/内存拓扑，不据此声明同资源吞吐收益。
