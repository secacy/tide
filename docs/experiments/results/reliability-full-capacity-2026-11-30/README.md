# 真实12/12名额满额：Worker故障后限时明确失败

2026-11-30。属于[可靠性goal](../../../worklog/2026-11-30-failover-reliability-design.md)的失败路径代表场，只有一次独立节点故障，**不属于正式400次样本**。结果为预登记行为通过，不是迁移成功率100%。

## 条件与实际行为

固定M2 Pro/32GiB、原int8模型与SDK1.13.8，六个独立shared Worker进程各2名额/2线程、20秒分段；独立Gateway/驱动进程，开启原迁移默认预算。源码以[identity.json](identity.json)的工作树逐文件摘要为准，不以HEAD标签替代实际构建。使用命令关联测试Worker装配，观测成本单列，不能拿本档资源与生产CLI容量基线直接对比。

12路按100ms原块实时输入，起始间隔50ms；受影响v0/v6各50秒，其他十场70秒。独立直接RPC取得12种输入的20秒及正式时长参考，再逐场预热。注入前实际确认六台均各2条已Ready、未结束的正式RPC，原分配为variant modulo 6；名额12/12占满，非CPU饱和结论。随机位置比例0.4映射到7.9秒音频，首个符合位置的非空partial后对自建源Worker发SIGKILL。

- 两场故障在父时钟0～20.36ms观测区间内被检测；没有可用名额，**替代attempt=0、替代RPC=0、caught_up=0**。
- 两个真实客户端均收到`failed/generation=1/code=migration_exhausted`，不重连，不发送completed。故障到Run返回分别约10.0617s，符合默认10秒迁移等待加检测/清理开销；没有用测试缩短期限。
- 正式完成10/12：恰好受影响两场预期失败，其余十场健康完成；故障前客户端已应用13/9条更新，都是独立参考的连续前缀，没有错误或重复结果。
- 故障后没有新有效更新，用户更新间隔明确记录为`no_postfault_update`，没有填0或混进成功恢复分位数。
- 健康流最坏整场普通partial P95=31.91ms，最坏局部窗口P95=40.55ms，原时延/输入节奏判据通过。这里只验证本档健康流；没有对照优化收益。
- 正式后原池全部存活10名额重新取得，随后同池10场20秒新场probe完整完成；22条Gateway实际RPC均有唯一绑定。Gateway会话、PCM、迁移并行预算及存活Worker原生会话/命令/保留样本归零，五份存活模型正常关闭，源进程SIGKILL退出得到核验。

## 新阶段采集验证

68条阶段事件、零丢失；StreamID/attempt与22条物理RPC逐一关联。两条源流均有detected且无第二次selected/Ready，因此不会将“没有容量”算成目标已准备。事件只在显式streamtrace观察器下启用，记录固定阶段和数值身份，不保存会话凭据。

同Gateway阶段可直接计算持续时间；故障→检测仍由父HTTP观察区间括住，未直接相减两进程epoch。本档无替代目标，不能给出成功迁移的Ready/重放耗时。后续固定KILL、恢复窗口STOP及匹配对照pilot验证剩余采集路径，再进入正式批次。

## 归档与独立复算

[summary.json](summary.json)为完整业务/资源判据，[stage-summary.json](stage-summary.json)为逐场阶段与应用间隔，[postcheck.json](postcheck.json)记录测量后模型/程序/源码核对。冻结前相关根模块完整串行race和Sherpa完整默认race/vet通过，工具检查日志随包保存；新阶段解析反例在测量后验证，没有修改已测二进制或补跑此档。

[collection.tar.xz](collection.tar.xz)包含原始数据、独立参考、源/工具/计划、进程日志、度量、阶段事件、检查日志及verify；不重复保存程序和模型，程序摘要保留。[archive.json](archive.json)给出包SHA。旧工具原样保存，测量后新增阶段解析在offline-tools单列。搬到不同目录解包后已独立核验逐文件摘要并重算，见[verification.json](verification.json)。

```sh
# 解包后在collection目录，无须模型或原进程：
PYTHONDONTWRITEBYTECODE=1 python3 verify.py
```

此档补上真实满额失败路径；30分钟无注入、400次分层故障及健康流匹配对照仍待执行，不能据此完成整个goal。
