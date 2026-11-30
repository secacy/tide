# 历史故障数据：检测、追赶与应用更新间隔补算

2026-11-30。纯离线复算，不新增故障样本，不替换原end/STOP的SLO失败。来源为[原始归档](../loaded-failover-validation-2026-11-29/README.md)，SHA256固定为`8ea4a1f67d7c372c989c02038f3b62e4c513a84ad175df5d433306c60225ff6f`。工具只读取归档中的signals/states/phases，不执行归档代码或解压路径。

[summary.json](summary.json)保存八个开启迁移故障点的全部结果。STOP四档首次检测区间：mid 3.312～3.332s、boundary 3.295～3.315s、second 3.271～3.292s、end 3.035～3.055s。首次检测→两场均确认追赶分别0.599～0.640s、1.260～1.300s、0.399～0.440s、0.540～0.580s。它支持三秒确认期限占恢复等待的大部分，但后一个区间合并了容量/Ready/重放/确认，不能称为纯重放计算耗时。

计时用注入器/驱动同一epoch上的信号调用和状态采样，差值保留保守上下界；采样下界早于注入时，按因果非负约束截到0。节点首次检测不等于两场各自检测。禁止取区间中点冒充精确样本或相减不同阶段P95。

应用更新间隔按每场真实交付的连续seq和回调时间计算，区分第一条新快照与第一条文本不同的更新。同文本final可以推进完成事实但不是新增文字。静音/无后继更新显式列出，信号调用不确定区间内的更新单列。时钟是应用回调，不能当作精确socket接收时间或医生说话时刻。STOP两受影响场的更新间隔范围为3.60～5.27s；包含自然输出节奏，不能全部归为故障附加等待。

尚缺：各场准确检测事件、驱动时钟上的容量/Ready里程碑、匹配实时无故障参考。因此本补算没有给出四阶段精确分解或自然更新间隔差值；待新夹具补齐。KILL/STOP仍各只有四个节点故障，不报告统计恢复P95。

复算：

```sh
PYTHONDONTWRITEBYTECODE=1 python3 experiments/asrload/failover_recovery_timing.py \
  --archive docs/experiments/results/loaded-failover-validation-2026-11-29/collection.tar.xz \
  > /tmp/tide-historical-recovery-timing.json
cmp /tmp/tide-historical-recovery-timing.json \
  docs/experiments/results/failover-historical-timing-2026-11-30/summary.json
```

工具对原归档摘要和八档数量做强校验；6项新增反例检查覆盖更新与文字区别、无新增、信号不确定区间、缺失计数、错误序号/时序，asrload完整162项检查通过。
