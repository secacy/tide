# 完整故障夹具的逐RPC诊断接线

2026-11-29，基点4563cdc。仅实现诊断能力并用可控后端验收，本轮不启动真实模型或重跑故障矩阵。

离线证据已将健康慢结果定位到gRPC请求→响应区间，但Worker仅有聚合直方图；早期发送快照也不覆盖后来的慢结果。直接调准入/限速没有充分依据；全程无界trace开销大。本次复用CommandObserver，以测试专用metadata关联每条物理RPC，Worker记录独立stream/命令和控制帧，另为健康普通partial设置独立的首次>100ms客户端flight快照。旧发送>50ms快照保留，二者共享flight环但串行写快照、各一次/各16MiB硬限。

新增ObserveCommands默认关闭，须与ObservePacing一起显式开启，不选择原单波Diagnostic模式，不改变原阶段/阈值/调度。每Worker最多16条RPC、每RPC16384事件（长波120秒及Fence控制计入），所有历史只在固定预算内保留，停服等待handler退出后统一落盘，owner不写文件/网络。该内存和trace开销必须视为诊断配置，不能当作无诊断容量数据；KILL源的内存记录可能丢失，不补造。

标识使用每Worker单调RPC编号，warm和业务RPC使用不同前缀，恢复原逻辑会话沿用原RPC，迁移取得新ID。记录Start base、音频绝对范围与摘要、Ready/FenceAck和文本segment/revision/anchor；不得把控制帧计成音频，也不把frame序号当文本结果序号。Gateway另外保存epoch，只为未来可核验的时钟关联提供锚点，不据单个wall锚点直接宣称单向延迟。

健康结果触发使用OnResult传入的真实receivedAt，与首次实际Write时间对应；不使用回调时钟或最后一次重放Write。正常实时阶段全部会话、故障阶段非受影响八场可触发，fast probe与受影响/故意断网目标不触发。记录触发身份/offset/时长以便离线核对。双快照写盘本身会扰动后续测量，时序和诊断开关必须保存。

验收：metadata opt-in/物理身份、控制与重放坐标、观察器上下文、硬预算/重复ID、两个触发互不抢占且不并发写flight、接收与回调区分、排除非健康结果；默认Sherpa race/vet和工具检查。真实模型数据/命令链因果归因待后续预登记定点验证。

## 实现与验收

已实现并完成可控验收。ObserveCommands选择测试驱动子进程，生产shared assembly、两槽/两线程、Replay profile及模型参数仍沿用完整夹具。Gateway binding保存diagnostic_id；warm请求单独命名；命令记录包括控制帧、绝对base/offset、段/revision及文本响应序号。共用进程启动/清理助手，不改产品入口。

Worker最多保留16条、每条16384事件，所有handler退出后统一flush，避免某场完成时写盘干扰仍在运行的场；KILL源丢失内存记录是显式限制。持有这些历史会增加内存，与无诊断运行不是同一资源配置。Gateway ready保存rpc_epoch；仍需离线核验时钟关系，不直接计算单向传输。

健康结果flight存于result-anomaly，独立于原发送异常文件夹；同一环的WriteTo由共享锁串行执行，两触发各只一次/各16MiB。使用OnResult的receivedAt和首发Write，忽略final/分段刷新、故障目标与fast probe；找不到可信首发或首发失败时显式计入quality.json，范围为首次健康快照之前，不能视为“未越界”。快照写盘可能影响后来的测量，两个触发时间必须保留。

新增五项Go顶层测试：实际Worker/Executor的重放协议、metadata与固定预算、32方身份争抢、首发/真实接收与角色规则、双快照独立/串行。可控模型验证20秒base、Fence/Ready不计音频、final的段/revision和命令上下文；并发claim只接纳16个不同ID或一个重复ID。默认Sherpa全模块race/vet通过，135项现有Python检查通过；未运行ASR模型、没有新的恢复或性能结果。首次检查遇到默认Go缓存目录权限，使用现有临时缓存完成验收。

[冻结源码与检查日志](../experiments/results/loaded-command-link-controlled-2026-11-29/README.md)随本步提交。当前完成的是采集接线与可控边界，不包括新格式的完整离线命令链分析器或真实诊断。下一单元应成组完成：给固定end/STOP场景预登记诊断预算/判据、按新schema接离线关联，再做一次定点验证；不自动跑原14点、补跑到通过或覆盖旧失败。若未复现，仍只报告当次观察，不能宣称修复。
