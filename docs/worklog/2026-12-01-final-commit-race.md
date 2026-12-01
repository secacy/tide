# 最终回执竞态修复

161个计划点测量结束后，审查kill-end-016的原始final/EOF轨迹，定位到submit中已处理回执与done竞争的缺陷，并用可控调度复现。修复保留已发布回执，未处理命令仍报终态；原会话最终成功仍由Recv、尾部final和确认共同判定。

旧反例日志、修复摘要及验证见[独立证据](../experiments/results/failover-final-reply-race-2026-12-01/README.md)。定向race20轮、真实WS/TCP及尾部测试50轮、根完整race、原生race及两模块vet通过。修复在原真实测量结束后实施，未混入冻结批次或替换其失败样本；原历史EOF失败的唯一原因仍不可仅凭外部日志断言。
