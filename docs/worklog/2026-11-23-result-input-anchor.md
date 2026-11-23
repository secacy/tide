# Worker 结果输入锚点

2026-11-23。承接首条结果诊断，第一步让 Worker 自己冻结每条实际输出的输入位置。目标是为后续逐条延迟测量提供关联依据。

采用 RPC 内累计原始 PCM 字节终点。新建 chunk seq 容易与既有 WebSocket offset 形成两套坐标；分段还可能在一个请求内部切块。累计字节位置可以直接映射到包含该终点的客户端音频块。只计成功 Accept 的原始字节，排除 padding，跨片段继续累计。

响应新增可选 input_anchor，包含 end_offset 和 origin。普通 drain 使用 AUDIO_CHUNK；满段 Finish 及其排空结果使用 SEGMENT_END；输入 EOF 后 Finish 及其排空结果使用 INPUT_END。同一轮多次解码输出可共享锚点。片段恰好在 EOF 之前定稿时保留原 SEGMENT_END，不补造新的整场 final。

字段表示生成响应时已提交的输入前缀，与处理确认、字级定位和接收时间分别定义。仅对 mapper 实际生成的响应附加独立锚点；文本去重和错误退出规则沿用。首次落地显式启用 EmitInputAnchors / Sherpa -result-input-anchors，默认关闭，旧响应保持字段缺失。

本步实现 protobuf、真实 Worker 与 CLI，验证普通输入、空块、重复快照、跨请求分段、同请求内部分段、收尾 partial/final、失败和取消，以及 protobuf 可选字段兼容。Gateway 保存转发及客户端计时在后续接线步骤完成，本步不产生 P95 或性能收益结论。

## 实现和验收

新增 ResultInputAnchor 消息，响应使用字段号 5。protoc 7.36.2、protoc-gen-go 1.36.12 生成 Go 类型；服务方法未变。真实 Worker 在发送实际快照前分配独立锚点，关闭开关时保持字段缺失。两种模型生命周期都支持显式开启。

realasr 和 protobuf 完整 race、Sherpa 模块完整 race、对应 vet 均通过。新增组件测试核对同轮多结果、去重、不可变快照、静音 final、空块、跨请求与同请求内分段、失败和取消。兼容性测试重建旧 protobuf 描述符，确认旧读者可读取原字段并保留新字段的未知数据。

固定真实模型的进程验证通过，resident 模式开启锚点后，连续两个静音 RPC 的 final 均报告原始终点 32000B、INPUT_END，排除模型前后 padding，并完成实际流关闭与停服模型释放。

随后已完成 [Gateway 保留/重放、客户端逐条关联与负载工具导出](2026-11-23-result-latency-path.md)。真实模型逐条延迟分布仍待下一轮实验，以上 Worker 部件验收不替代该结果。
