# 迁移运行中失败：公开通知与客户端分类

2026-11-30。属于持续进行的[可靠性评估](2026-11-30-failover-reliability-design.md)，不代表400次或30分钟运行完成。

## 已实现方案

新增`failed`消息，固定code为`migration_exhausted`、`replay_budget_exceeded`、`replay_mismatch`，携带服务端generation，不携带内部错误文本。与入口`error`区分：入口拒绝不代表原会话终止，failed表示当前逻辑会话已经终止。客户端返回`*wsclient.V2SessionError`，按Code分类，不自动重连；未知未来code保留为终态类别，错误/缺失generation拒绝为协议错误。

协调者退出前撤销恢复资格，通过关闭通知channel发布本代不可变消息；原writer退出普通输出循环后发送，清理路径不直接Write。总等待最多一个既有writeTimeout，覆盖原在途写和通知交接；发送失败/连接取消/到期仍继续清理，不要求ACK。期间业务命令得到已关闭错误，不能复活会话。正常completed、主动cancelled和普通断网保持原语义，迁移默认仍关闭。

相较关闭reason，显式消息便于客户端稳定分类；代价是增加一次有界终态交接。并不保证断网客户端收到原因，也不确认远端原生调用已结束；丢失通知后的处理仍受原恢复预算限制。

## 验证

- 四条已有真实WS/TCP失败路径现要求收到正确code与generation，禁止重复failed、错误结果或completed；第二目标成功恢复仍正常完成。
- 新增真实Go客户端→WS Gateway→TCP Worker组合，三类终态均返回类型错误，未正常完成、未自动恢复，源/会话/历史清理。它与原四场景一起覆盖客户端公开原因及健康会话/名额复用。
- 单writer可控检查覆盖空闲、普通结果写阻塞、通知写阻塞/失败、旧连接已detach，核验有界清理、一次关闭和恢复资格不能复活。
- 客户端可控检查覆盖三类及未来code、错误/缺失generation、缺失code，校验源退出和零恢复尝试；主动取消相关测试继续通过。

首版新增真实客户端测试向ChunkBytes=16的io.ReadFull源只写2B就等待回调，导致三场超时且无结果。修正夹具为2B块；预算场按已交付前缀核验，不要求超过预算前只能有一条更新。没有改产品收音逻辑或延长超时。旧四路径测试起初按原行为将failed判成非法帧，随后升级为严格检查新协议；这些是新测试适配，不是正式实验失败替换。

最终根模块完整`go test -race -p 1 ./...`通过（Gateway包95.332s，其余缓存命中明示），Sherpa默认完整race、根模块完整vet及客户端定向race通过。完整根回归日志为`/private/tmp/tide-reliability-terminal-root-final-race-20261130.log`。这些是测试耗时，不是恢复性能。

## 后续目标保持

历史STOP补算见[离线结果](../experiments/results/failover-historical-timing-2026-11-30/README.md)。仍需新夹具补驱动时钟下的阶段事件、随机实际窗口、长语音/静音、匹配对照及正式续跑/预算控制。真实12/12、30分钟和400次均尚未执行；本步不能完成整个goal。
