# 客户端恢复与Worker迁移：自然/受控交错验证

2026-11-29。[设计与边界](../../../worklog/2026-11-29-resume-migration-overlap-design.md)。本轮是新独立四档，不续跑或替换旧失败批次。**四档均通过，恢复/迁移重叠的能力覆盖已补齐；旧首轮的两档仍按历史记为未执行。** 旧end/STOP的时延失败保持原判定。

## 本轮做了什么

保持产品实现、期限和Worker策略。测试代理在主目标音频offset256000B丢一块并断开，同时请求真实Worker故障；case6共享该Worker而只迁移，其余八场不换客户端连接。自然档拒绝恢复5秒；受控档的提前HTTP握手在Accept前等许可，两个替代RPC实际Ready都被持有后允许连接恢复，再等客户端有效上行帧才解除Ready屏障。

WebSocket Ready代表客户端连接已接管，Worker Ready代表后端协议握手。受控档中Worker已发出Ready并取得原生名额，只是测试包装器暂不交给actor；不能描述为模型尚未加载。客户端见证与放行命令在driver时钟内有序，持有与解除在Gateway时钟内有序，再由请求/响应因果关联，不直接相减两个epoch。

固定M2 Pro/32GiB、原模型/SDK1.13.8/输入SHA，6Worker各2槽/2线程，Gateway独立进程，20秒分段、融合关闭；两场50秒/八场70秒、100ms块、50ms启动间隔。每档新拓扑，10份20秒fast直连预热并归零，正式后同池/存活模型再跑10场20秒fast probe。每Worker只创建一次模型，源保持quarantine。ObservePacing开启、ObserveCommands关闭，没有叠加命令诊断。

恢复Window8秒/16次尝试、Gateway恢复10秒、迁移10秒、Ready/Fence3秒、tail15秒均不改。STOP保持15秒再CONT；KILL核验OS实际退出信号。代理和屏障各128事件，逐块及RPC/资源预算沿用预登记。控制轮询、flight和屏障都是夹具开销，不能据自然/受控差值声称产品延迟优化。

## 四档实际结果

| 档位 | 客户端接纳恢复见证（故障后） | 两场均确认追赶区间 | Ready持有时长 | 最坏健康局部partial P95 | 其他九场最大Write排期落后 |
| --- | --- | --- | --- | --- | --- |
| 自然 KILL | 5.504s | 0.317～0.337s | 无 | 30.24ms | 5.33ms |
| 自然 STOP | 5.504s | 3.857～3.877s | 无 | 46.59ms | 3.59ms |
| 受控 KILL | 0.017s | 0.336～0.357s | 10.44/10.47ms | 61.30ms | 15.65ms |
| 受控 STOP | 3.303s | 3.797～3.817s | 257.07/8.40ms | 29.28ms | 38.04ms |

两个自然档实际都是“全部确认追赶后客户端才恢复”；两个受控档都有“客户端已接纳恢复→发放行请求→两个替代Ready离开屏障”的因果证据。表中是一次节点故障的区间/见证，不复制成两条独立迁移样本，不输出恢复P95。确认追赶对应actor的执行确认前缀，不代表已输出每个字或严格墙钟音频实时率。

四次节点故障共8场受影响，其中4场同时断网恢复、4场仅迁移；另32场健康全部完成并满足原100/200ms及500ms门槛，其他九场保持原发送/Read节奏。40场正式和40场probe全部完成（另40场直连预热），每档只有10个初始+2个替代正式RPC；主目标逻辑身份保持、generation由1到2且成功恢复一次，其他九场客户端恢复次数为0。没有因恢复多申请Worker。

分别核对客户端补发、Gateway到Worker重放的连续绝对范围/原切块及摘要，完整快照/revision/seq/final与参考一致，完成ACK闭环。合法网络重放可重复，但应用seq没有重复或缺口。主目标保留原首次Write，故意断网的整场节奏单列，不混入健康九场门槛；本轮各主目标断网前均没有>50ms迟到块，不把故障前异常藏在豁免中。

所有阶段Gateway会话/迁移/音频保留、本地占用及存活Worker原生状态最终归零；同池10个名额实际用于probe，模型/线程/profile不重置。KILL来源不要求model_closed，存活模型全部正常关闭；STOP来源CONT后另验实际空闲。没有把本地归还当成远端释放或节点重新入池。

## 实现与可控验证

新增Ready屏障只作用于武装后新开的两个正式替代RPC，原初始/预热/probe不拦。原RPC recv仍表示从gRPC读到；另存held/release/delivered记录，不把它误作actor已处理的时刻。屏障可取消，1秒绝对期限放行前再复核，取消与release同时就绪时仍拒绝交付；不伪造Ready、不阻塞原生owner。

代理分别记录恢复Ready写出开始/结束、合法resume身份比较、generation和恢复后有效上行见证。允许客户端在Write返回前发送数据，不强加错误的I/O先后。拒绝/连接关闭状态只记有限枚举和计数，不保存token或握手全文。

新增可控测试覆盖：新generation后end/cancel、旧generation取消拒绝、恢复/迁移/尾部期限组合及资源清理；屏障身份过滤/双持有/取消/超时/事件预算；真实WebSocket代理只丢一次块，Ready转发不能独自成为接纳见证。相关三包race（池/客户端缓存结果在日志明示）、Sherpa全模块race及两边vet通过，147项Python检查通过。

完成固定真实运行后，又收紧了可控测试：end须先收到InputEnded ACK才解除Ready；恢复窗口退出须早于更长的迁移/Ready观察界限；归零后实际重新取得存活Worker名额。最终定向race通过，代码与日志见[postcheck.json](postcheck.json)。这只是测试断言增强，未改产品/夹具、未重跑模型；压缩包source仍保留真实测量时编译的原测试版本。

## 原始证据与复算

[collection.tar.xz](collection.tar.xz)包含实际冻结Go/模块、程序/模型摘要、初版工具、参考出处、四档全部客户端/RPC/信号/状态/资源/代理/屏障记录、检查日志与summary。[compact.json](compact.json)便于阅读，[identity.json](identity.json)标识测量构建。程序、模型和缓存不打包。

```sh
mkdir /tmp/tide-overlap-check-new
cd /tmp/tide-overlap-check-new
tar -xJf /path/to/collection.tar.xz
PYTHONDONTWRITEBYTECODE=1 python3 collection/tools/resume_migration_overlap.py \
  --output collection --verify --trace-tool /path/to/matching/go-trace
```

入口核验manifest与冻结源码后重算四档判定，包括自然顺序和受控双Ready的因果证据。提供trace工具时核对记录SHA，存在发送异常快照才重解析；本轮其他九场均无>50ms异常，不伪造不存在的runtime证据。

[搬移复算已通过](verification.json)：压缩包及全部manifest核验后重新得到四档通过、两个自然顺序和两个受控因果证明。

本覆盖单元收口，不追加重复注入。本轮有限同机负载不等于生产可用率或稳定容量；屏障档不当自然故障性能。结合先前段中/段边界/第二段/end证据，Worker故障迁移可进入阶段总结，默认开关仍关闭。Gateway自身故障、节点重入、过载迁移、更广输入/长期负载，以及旧偶发时延问题继续作为边界。
