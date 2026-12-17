# 文档导航与维护约定

首次了解项目，请从仓库根目录的 [README.md](../README.md) 开始。

为避免文档随迭代膨胀，仓库文档严格划分为**极简活文档**（随代码同步维护）与**只读历史档案**（保留过程与实验证据，不再改写）。完整 CLI 参数以各二进制 `-h` 为准，日常测试与代码生成入口以 `Makefile`（`make help`）为准，不另行手抄重复文档。

## 1. 活文档（随代码维护）

| 位置 | 定位 | 维护频率 |
| --- | --- | --- |
| [../README.md](../README.md) | 项目首页、快速开始、常用命令与测试入口 | 结构或能力大变时 |
| [ARCHITECTURE.md](ARCHITECTURE.md) | 当前系统架构、主链路、HTTP 端点、并发与不变量（单一真相） | 架构或契约变动时 |
| [../workers/sherpa/README.md](../workers/sherpa/README.md) | 独立 CGO Sherpa Worker 构建、运行与边界 | Sherpa 模块变动时 |
| [../observability/README.md](../observability/README.md) | Prometheus 指标口径与 Grafana 仪表盘说明 | 指标或面板变动时 |
| [adr/README.md](adr/README.md) | 长期架构决策索引（`ADR-001`–`ADR-013`，含替代关系） | 重大决策变更时 |
| [MILESTONES.md](MILESTONES.md) | 阶段级里程碑总览与能力边界 | 跨阶段收口时 |

> 开放待办与后续路线使用 GitHub Issues 跟踪，不再在仓库内维护静态 `TODO.md`。

## 2. 只读历史档案与本地笔记（无需维护）

| 位置 | 内容 | Git 管理 |
| --- | --- | --- |
| `worklog/` | 历史工程记录（`YYYY-MM-DD-<topic>.md`）；新建可参考 [worklog/TEMPLATE.md](worklog/TEMPLATE.md) | 是（只读封存） |
| `experiments/` | 历史实验方案与归档原始证据（不含可执行脚本；新增结果由 `.gitignore` 忽略） | 是（只读封存） |
| `personal/`、`development.md`、`PROJECT.md` | 个人笔记、面试复盘与本地草稿 | 否（`.gitignore` 忽略） |

## 3. 引用与归档原则

- 受 Git 管理的文档只引用同样受 Git 管理的文件，不依赖 `personal/` 等本地文件。
- `worklog/` 与 `experiments/` 中已归档的源码快照、日志、清单及哈希保持原样；不要移动其路径以免破坏实验脚本相对引用。
