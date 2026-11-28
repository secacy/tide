# v2 显式取消：协议与实现设计

2026-11-28。依据开发者对[后续路线](2026-11-28-multistream-closeout-next-review.md)的确认，先实施显式取消能力闭环。批解码、相位分析与整机容量本步不启动。

## 目标与选择

end继续表示正常输入结束并收取尾部；新增cancel表示用户放弃本场；普通断网仍按恢复窗口保留。取消接纳后立即撤销恢复资格、取消原Worker RPC，所有名额仍遵守本地I/O/原生实际清理的既有顺序。

仅缩短恢复窗口会影响弱网；仅关闭WebSocket不传达业务意图；独立HTTP管理接口增加跨连接身份和幂等复杂度。本步采用附着连接上的cancel，加服务端cancelled确认，以区分本地写成功与服务端已接纳。确认不等待native实际释放，也不承诺硬取消。

## 协议与所有权

- 客户端发送`{"type":"cancel"}`，不附带凭据或自报代次。reader使用固定的服务端generation提交专门命令，协调者拒绝旧代/未附着请求。取消与完成确认按唯一协调者处理顺序裁决，已完成会话不被复活或倒退。
- 服务端发送`{"type":"cancelled","generation":"N"}`：仅表示该代所属逻辑会话已进入不可恢复终止，不代表远端名额可用。不生成正常final/completed；已在途的结果可能先于确认到达。
- 取消期间关闭恢复资格并先取消RPC，再由原唯一writer限时发送确认，避免在reader或协调者内写网络。正常completed已经发出但未确认的场仍可取消，writer保留终态通知机会。
- 确认等待总预算采用现有ResultWriteTimeout，涵盖当前在途写及确认；失败/超时继续退出清理，不恢复会话。协调者只等待有界事件并回复迟到命令，不等待网络调用本身。停服/连接取消能结束确认等待。
- ACK失败不撤销取消。Gateway本地Lease与Worker实际名额仍分别释放；native调用阻塞时可先返回cancelled，Worker名额继续持有。

## 客户端

保留Run行为，新增每次运行独立的RunWithCancel(ctx, source, cancelRequested)入口；通道收到一次信号或关闭即请求取消，nil等价Run。V2Client仍只保存不可变配置，多次Run不共享取消意图。运行ctx是强制退出，不自动变成业务cancel。

取消通过既有单writer优先于尚未派发音频，等待已进行的写返回；从请求被协调者观察到开始，以现有WriteTimeout限制整次取消。停止接纳源事件/调用业务结果回调，仍读取在途消息以等待同代cancelled。实际cancel写成功与收到匹配确认分别记录CancelWritten/CancelConfirmed，最终返回ErrV2Canceled；确认失败还保留传输/期限原因。绝不进入自动恢复，也不为脱机取消重新拨号。握手/恢复未附着阶段取消只本地结束，CancelConfirmed=false，可能仍需服务端保留窗口释放。

已经核实completed则继续完成确认，忽略稍后的取消信号；尚未核实completed而开始取消后，忽略在途普通结果/完成通知，不把取消报告成正常完成。source仍只Close一次，返回前等待自建任务退出。

## 验证计划

协议解析；当前/旧代/断开代取消及恢复竞争；重复取消不重复释放；正常end行为保持；确认与native释放分离；确认慢写/失败/停服有界；客户端单写者/在途写顺序、写成功不等确认、ACK代次校验、取消不重连、多Run隔离、握手前取消与ctx语义；真实WebSocket/TCP gRPC组合取消后资源归零，普通断网仍可恢复。优先事件屏障/虚拟时间，不把固定sleep当释放证据。

## 实现与验收完成

同日已接通上述协议、Gateway与Go客户端。`Run`委托nil信号的`RunWithCancel`，不改变旧context退出语义；CancelWritten与CancelConfirmed分开记录，主动取消返回ErrV2Canceled，未确认还保留ErrV2CancelUnconfirmed。入口映射将已取消原场的恢复请求归为resume_unavailable。

Gateway新增带代次校验的controlCancel；关闭恢复资格、取消RPC后进入有限确认收尾。原writer停止普通结果，再发送cancelled；已发送completed的writer仍保留终态确认机会。同代重复取消不再次关闭信号或归还资源。确认失败/超时/停服均继续既有实际I/O及缓冲清理，Gateway本地Lease不作远端释放确认。

验证结果：

- wsprotocol/wsclient/gateway/workerpool/realasr五包完整`go test -race`通过；随后新增的在途结果写与共享客户端并发Run隔离用例定向race通过。旧正常end、完成确认、普通断线/恢复与所有权回归保持通过。
- 真实WebSocket→Gateway→TCP gRPC组合将恢复窗口设为一小时，显式取消获得确认并自然归零，本地名额可供后续正常新场复用；测试不等待恢复到期，不通过强制停服制造归零。
- 同一V2Client同时运行两场，一场显式取消获得确认，另一场正常完成，RPC数仍为2；没有透明重试或替换RPC。
- 在已发completed但未收到completed_ack阶段取消，仍由原writer返回cancelled；随后携原身份恢复被拒绝。
- 可控Engine的Close由屏障阻塞：cancelled及Gateway本地归零可先出现，Worker仍拒绝新场且不创建模型；解除Close屏障、观察实际退出后，新场才能正常完成。此处不是Sherpa原生最坏释放时间测量。
- 虚拟时间/事件屏障覆盖旧代与断开代拒绝、重复取消、在途写串行、确认慢写/失败/停服、客户端确认代次、未确认/超时不重连、握手前取消及强制ctx退出。source恰好关闭一次，写成功不冒充确认。
- 根模块`go vet ./...`通过；独立Sherpa模块完整默认race回归通过，真实模型实验保持默认跳过。本步没有执行新模型实测，不报告取消毫秒数或容量收益。

首次检查使用默认Go缓存时受到缓存目录写权限限制；改用既有临时GOCACHE后，网络测试又因沙箱禁止回环监听而中止。相同测试获准使用本地监听后通过；这些是环境限制，没有将失败测试跳过或改为弱断言。

运行说明见[command](../command.md#v2-主动取消)，定向命令见[testing](../testing.md#v2-显式取消)。下一项按已确认路线进行一次有界离线相位分析；批解码先做隔离正确性探针，整机容量不依赖批路径成功。本步能力已闭环，不扩大为脱机HTTP取消或原生硬取消。
