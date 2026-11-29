# Worker故障迁移：可控后端闭环验收

2026-11-29。该目录保存[实施记录](../../../worklog/2026-11-29-worker-failover-implementation.md)对应的测试日志和最终源码摘要，**不是恢复成功率或性能实验报告**。第一单元的[真实模型段重建](../segment-replay-contract-2026-11-29/README.md)继续独立保留；本单元没有加载新真实模型。

已完成默认关闭的Start/Ready、稳定revision、全局坐标、有序owner Fence、历史/修订预算、attempt隔离、健康剩余容量选择和迁移期限。保持原逻辑会话、结果seq、ACK、客户端generation和end/resume/cancel语义。单个actor offer须在原结果缓冲保存成功后确认，才提交检查点或换attempt。

可控验收覆盖：RPC故障换后端；Send成功但执行确认停止；迟到旧结果；重放不一致；目标忙/无容量/尝试耗尽；全局PCM与并行名额；段起点和末段保留；end后的EOF失败/缺失；目标健康会话隔离；原生owner阻塞；真实WebSocket/TCP完整序列，以及迁移准备期间真实WebSocket重连和显式取消。物理Send计数与本地交接区分、释放后gauge归零也经过真实传输测试。

- [root-race.log](root-race.log)：根模块完整串行race通过。
- [sherpa-race.log](sherpa-race.log)：Sherpa完整默认race通过，真实模型用例按原显式开关默认跳过。
- [final-guards-race.log](final-guards-race.log)：整模块通过后新增final-origin严格校验的相关定向race通过。
- [network-metrics-race.log](network-metrics-race.log)：真实WS/TCP及重连/取消、物理Send/gauge核对通过。
- [root-vet.log](root-vet.log)、[sherpa-vet.log](sherpa-vet.log)：两模块vet通过，空日志表示无诊断。
- [intermediate-cli-regression.log.xz](intermediate-cli-regression.log.xz)：保留新增默认容量污染旧配置比较的中间失败；[cli-fixed-full-race.log](cli-fixed-full-race.log)为修复后CLI完整回归。首次并行帮助进程超时的控制台未完整落盘，事实与后续隔离检查见工作记录和[cli-isolated-recheck.log](cli-isolated-recheck.log)。

[checks.json](checks.json)给出日志SHA、最终修改源码SHA和执行范围。日志中的Go测试耗时不是ASR延迟或迁移恢复耗时。下一单元仍需验证真实新协议/执行确认分布、误判和SIGKILL/STOP/CONT，之后才运行更大故障负载；已有12路容量数据不自动适用于迁移开启模式。

中间失败原日志使用xz无损保存，避免Go帮助输出的原始空格/Tab被格式检查改写；解压后SHA记录在checks.json，可用`xz -dc intermediate-cli-regression.log.xz`查看。
