# 文档导航与维护约定

首次了解项目，请从仓库根目录的 [README.md](../README.md) 开始。

为避免文档随迭代膨胀，仓库文档明确划分为**活文档**（随代码同步维护，保持精炼）与**只读历史档案**（保留过程与实验证据，不再改写）。

## 1. 活文档（随代码维护）

| 位置 | 定位 | Git 管理 |
| --- | --- | --- |
| [../README.md](../README.md) | 项目首页、快速开始与核心成果入口 | 是 |
| [ARCHITECTURE.md](ARCHITECTURE.md) | 当前系统架构、主链路、并发与锁边界、核心不变量（单一真相） | 是 |
| [command.md](command.md) | 当前可用命令、CLI 参数、调试与观测端点 | 是 |
| [testing.md](testing.md) | 日常测试入口、定向回归命令与显式实验开关 | 是 |
| [MILESTONES.md](MILESTONES.md) | 阶段级里程碑总览、核心量化结果与能力边界 | 是 |
| [TODO.md](TODO.md) | 尚未定案或尚未落地的开放需求与探索方向 | 是 |
| [adr/README.md](adr/README.md) | 长期架构决策索引（当前维护 `ADR-001`–`ADR-013`，含替代关系） | 是 |

## 2. 只读历史档案与本地笔记

| 位置 | 内容 | Git 管理 |
| --- | --- | --- |
| `worklog/` | 历史工程推进记录（`YYYY-MM-DD-<topic>.md`）：设计、实现、排障与验收过程；新建可参考 [worklog/TEMPLATE.md](worklog/TEMPLATE.md) | 是 |
| `experiments/` | 历史实验方案、编排脚本与归档原始证据（`results/` 历史保留，新增结果由 `.gitignore` 忽略） | 是 |
| `personal/`、`development.md`、`PROJECT.md` | 个人笔记、面试复盘与本地草稿 | 否（`.gitignore` 忽略） |

## 3. 编写与引用约定

- **分层落位**：
  - 长期架构/协议变动 → 更新 [ARCHITECTURE.md](ARCHITECTURE.md) 并新增或标注 [adr/](adr/README.md)（模板见 [adr/TEMPLATE.md](adr/TEMPLATE.md)）；
  - 阶段级收口结论 → 更新 [MILESTONES.md](MILESTONES.md) 的阶段总览，不把逐日微任务堆进 Milestones 或 TODO；
  - 过程性设计、排障与单轮验收 → 写入 `worklog/YYYY-MM-DD-<topic>.md`，按改动规模裁剪，不将计划写成已完成事实。
- **自包含引用**：受 Git 管理的文档只引用同样受 Git 管理的文件，不依赖 `personal/` 等本地文件。
- **保护历史证据**：`worklog/` 与 `experiments/` 中已归档的源码快照、日志、清单及哈希保持原样；不要随意移动其路径以免破坏实验脚本相对引用。
