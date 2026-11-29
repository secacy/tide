# 完整故障夹具的逐RPC诊断：可控验收

2026-11-29，基点4563cdc。[方案与实现记录](../../../worklog/2026-11-29-loaded-command-link-design.md)。本轮只实现采集和可控验收，未运行模型或注入真实Worker故障，原end/STOP失败及两档resume缺口保持。

## 已接通

- ObserveCommands默认关闭，须同时ObservePacing且非单波Diagnostic。开启后使用测试驱动子进程中的生产shared assembly，保留两槽/两线程、Replay profile、分段和模型参数；业务调度/超时/产品入口不改。
- Gateway实际物理RPC附带tide-chain-id，bindings保存diagnostic_id；warm使用独立前缀。Worker记录Start base、绝对音频前缀与摘要、Ready/FenceAck、文本段/revision和执行器Session/CommandID。控制帧不计音频或文本序号；迁移的新RPC独立关联。
- 每Worker16条RPC、每RPC16384事件，固定预算包括控制与命令；handler全部退出后统一落盘，owner不做文件/网络I/O。历史内存和trace均有诊断开销，不与无诊断运行混作容量对照；SIGKILL源可以没有内存历史。
- 原首次>50ms发送快照保留；result-anomaly独立保存首次健康普通partial>100ms快照。两个触发共用flight环但串行WriteTo，各一次/各16MiB；使用真实receivedAt和首发Write，不用回调时间/后来重放。故障目标、fast probe、final与刷新不触发。首次结果快照前缺失/失败首发计入quality.json，不能当作未越界。

Gateway新增rpc_epoch锚点；只有后续离线核验成立才能关联wall/monotonic，不直接计算单向延迟。新Worker事件区分控制和文本，旧命令分析器不能未经适配直接套用。

## 实际验证

新增五项Go顶层测试：

1. 真正Worker/Executor配可控Engine，从20秒base接收PCM及Fence，检查绝对坐标/摘要、控制帧、段2 final/revision和同场命令归属、实际退出后flush。
2. metadata opt-in、重复身份拒绝、16条历史和16384事件硬限。
3. 32方同时争抢只接纳16个不同身份，同一身份只接纳一个。
4. 首发与真实接收、100ms边界、失败首发不替换、角色与刷新排除。
5. 两种触发互不抢占、共享WriteTo锁、快照文件成功和缺失首发质量计数。

Sherpa默认全模块race/vet通过，135项现有Python检查通过；真实模型入口默认跳过。没有新的模型文本一致性、恢复时间或性能数字。新子进程的真实模型装配和诊断开销仍须定点验证；可控协议测试不能替代该验证。

[checks.tar.xz](checks.tar.xz)保存冻结Go及模块文件、定向与完整检查日志；[identity.json](identity.json)记录源码摘要，[verification.json](verification.json)记录压缩包SHA和搬移解包后的逐文件核验。环境需已有固定SDK依赖；可在解包的collection/source/workers/sherpa执行默认go test -race ./...和go vet ./...，不设置真实模型实验环境变量。

下一完整单元：预登记一次end/STOP诊断、适配新schema离线命令链，再做一次真实观察。是否复现都保留原值，不自动运行原14点、不补跑到通过，也不据工具验收声称性能问题已修复。
