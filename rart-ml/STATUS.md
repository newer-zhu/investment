# 任务看板（唯一状态源）

> 状态：`todo` / `in_progress` / `review` / `blocked` / `done`。只有 orchestra 能把 `review` 改成 `done`。
> 每次更新只改自己任务行；详细交接写 `handoffs/T0X.md`。

| 任务 | 名称 | 负责目录 | 依赖 | Owner | 状态 | 开始 | 更新 | 交接 |
|---|---|---|---|---|---|---|---|---|
| T01 | 数据与 PIT | `src/rart_ml/data/`, `common/`（数据/日历） | — | workbuddy | review | 2026-12-17 | 2026-12-17 | `handoffs/T01.md` |
| T02 | 特征与标签 | `src/rart_ml/features/`, `labels/` | T01 | unassigned | todo | — | 2026-12-17 | — |
| T03 | 市场状态 + 趋势候选 | `src/rart_ml/regime/`, `candidates/` | T02 | unassigned | todo | — | 2026-12-17 | — |
| T04 | 元标签模型 | `src/rart_ml/model/` | T02, T03 | unassigned | todo | — | 2026-12-17 | — |
| T05 | 组合构建 | `src/rart_ml/portfolio/` | T03, T04 | unassigned | todo | — | 2026-12-17 | — |
| T06 | 回测与验证 | `src/rart_ml/backtest/` | T01–T05 | unassigned | todo | — | 2026-12-17 | — |
| T07 | 风控、运维与影子上线 | `src/rart_ml/risk/`, `ops/` | T05, T06 | unassigned | todo | — | 2026-12-17 | — |
| T08 | 独立评估 / 泄漏红队 | `src/rart_ml/evaluation/` + 报告 | T01–T06（只读） | unassigned | todo | — | 2026-12-17 | — |

## 当前闸门

- 阶段 0（研究协议/数据审计/任务卡）：**done**（orchestra，2026-12-17）
- 阶段 1（T01 数据与 PIT）：**todo** —— 下一步优先领取
- Holdout（2025-01-01~2026-12-16）：**锁定**，T08 解锁前禁止使用
