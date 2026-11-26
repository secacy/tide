# M1：共享 ASR 模型与会话资源生命周期

日期：2026-11-09。基于 `7180dee` 的[详细设计](2026-11-09-real-asr-serial-executor-design.md)，经开发者明确委托由助手实现。状态：**代码和验证已完成，待开发者审查；未暂存、未提交。**

## 本步完成的能力

在不引入 cgo、不改变 Worker/CLI 默认行为的前提下，实现一个模型的唯一执行者，以及内部多会话建立、取消、关闭和停服。该组件尚未接到真实 ASR，也没有音频命令代理。

| 文件 | 职责 |
| --- | --- |
| [shared_model.go](../../internal/realasr/shared_model.go) | SharedModel/工厂、显式限额校验、错误身份、动态 nil 与取消原因处理 |
| [executor.go](../../internal/realasr/executor.go) | 唯一 owner 初始化模型，StopAccepting / Abort / Wait / Failed，最终关闭模型 |
| [executor_session.go](../../internal/realasr/executor_session.go) | 包内预留/建流、循环扫描、取消回调、幂等退休、冻结终态 |
| [executor_test.go](../../internal/realasr/executor_test.go) | 可控模型、事件屏障与 synctest 验证生命周期及竞争路径 |

原 Engine 只调整所有权注释，方法签名和旧路径行为保持不变。没有公开半实现的 Executor.Open / Engine 代理。

## 审查重点

1. **后端唯一调用位置。** 模型工厂、OpenStream、流 Close 和模型 Close 都由 run goroutine 执行；其他 goroutine 只登记、标记和唤醒，不并发销毁原生对象。
2. **占位覆盖实际资源寿命。** opening 和 closing 都占槽。建流返回后才决定能否交出句柄；已取消的晚到流先关闭，实际回滚完成后 Open 才返回失败。关闭未返回时不能复用名额。
3. **原槽身份不会复用。** 数组位置可以复用，但每次登记创建新槽对象；迟到回调只能访问已冻结的旧槽。退出清除 stream、ctx、观察停止函数和打开结果的引用。
4. **停止与取消分别处理。** StopAccepting 不取消原场；Abort 只标记并立即返回；Wait 超时不等于资源已释放。模型只有在全部流退出后才关闭。
5. **故障和清理通知分开。** 未分类建流错误先关闭 Failed，再执行可能阻塞的 Close。普通 RPC 取消不污染模型；显式 ErrExecutorFault 即使同时出现取消仍按共享故障处理。
6. **原因可追溯。** 每场保留首个非 nil 退出原因，released 后冻结。若显式中止后又发现共享故障，Wait 保留两种错误身份；正常 Close 本身不是失败。

模型初始化的 ctx 只作用于初始化，成功返回后由显式停服方法管理寿命。Startup 失败/取消等待实际清理，不返回一个后台还会创建模型的残留任务。

配置没有默认容量；检查正数、单块预算和 int 算术溢出。样本/文本配置先校验以固定后续契约，但 **M1 尚未实现命令副本、音频预算运行时记账或结果队列**，不能据此声明完整内存边界。

## 验证

执行命令（项目根目录）：

```sh
env GOCACHE=/private/tmp/tide-executor-gocache GOPROXY=off GOSUMDB=off \
  go test -race ./internal/realasr -run '^TestExecutor' -count=1 -timeout=60s
env GOCACHE=/private/tmp/tide-executor-gocache GOPROXY=off GOSUMDB=off \
  go test -race ./internal/realasr -count=1 -timeout=90s
env GOCACHE=/private/tmp/tide-executor-gocache GOPROXY=off GOSUMDB=off \
  go vet ./internal/realasr
```

定向 race、完整 realasr 包 race 和 vet 均通过。完整包首次因沙箱禁止回环 TCP 监听而失败；获准后同命令通过。复核后补上“显式共享故障不被同时取消掩盖”的分支，再次完整回归与 vet 通过。

新增检查使用可控后端及事件屏障，不用真实时间 sleep 制造竞争；Wait 的超时由 synctest 推进虚拟时间。覆盖：

- 配置/动态 nil/初始化失败与取消，迟到模型实际关闭；启动 ctx 在 Ready 后不隐式停服。
- 满额和建流占位，已排队取消不建流，正在建流取消等待晚到流实际关闭。
- 重复并发 Close、阻塞关闭不早还、物理位置复用后的旧回调隔离。
- 单场取消后其他场及模型仍存活，替代场可接入。
- 自然停服保留已登记请求，Wait 取消/超时不取消模型，done 优先返回冻结结果。
- 故障通知先于阻塞清理，违规后端返回 stream+error 的防御释放，终态原因保留。
- 并发接入和取消时全部资源最终关闭；后端调用无重叠，模型最后关闭一次。

这些是 Go 组件正确性与竞争检查；没有推理性能、真实持续容量或 C 库内部竞态结论，也没有本轮真实模型测量。

## 尚未完成与下一步

M2 才实现同步 Engine 代理、单场单命令与副本预算、Ready/Decode 状态和轮转调用；M3 再接原生模型、Worker 并发入口、分段及网络退出。Failed 当前只是通知，尚无服务层监听它去取消 gRPC；不能声称已解决阻塞网络 handler 的故障退出。

按开发者要求，本次修改保持未暂存、未提交，待审查后再决定提交。没有触碰现有无关改动或上轮冻结实验归档。
