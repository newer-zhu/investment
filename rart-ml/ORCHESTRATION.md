# 多 Agent 协作协议（Orchestra Session 专用）

本 session 是 **orchestra session**：负责拆任务、定接口、审交接、跑验收、集成；具体功能由不同 agent 在 `rart-ml/` 内实现。

## 1. 角色与任务 DAG

```text
T01 数据与 PIT ──► T02 特征与标签 ──► T03 市场状态 + 趋势候选 ──► T04 元标签模型
                                      │                              │
                                      └──────────────► T05 组合构建 ◄┘
                                                             │
                                                             ▼
                                                   T06 回测与验证
                                                             │
                                                             ▼
                                                   T07 风控、运维与影子上线

T08 独立评估 / 泄漏红队：贯穿全程，独立读产物；T04/T06 完成后做正式验收，解锁 holdout。
```

| 任务 | 角色 | 负责目录 | 依赖 |
|---|---|---|---|
| T01 | 数据与 PIT 工程师 | `src/rart_ml/data/`, `src/rart_ml/common/`（仅数据/日历部分） | 无 |
| T02 | 特征与标签工程师 | `src/rart_ml/features/`, `src/rart_ml/labels/` | T01 |
| T03 | 信号规则工程师 | `src/rart_ml/regime/`, `src/rart_ml/candidates/` | T02 |
| T04 | 模型工程师 | `src/rart_ml/model/` | T02, T03 |
| T05 | 组合工程师 | `src/rart_ml/portfolio/` | T03, T04 |
| T06 | 回测工程师 | `src/rart_ml/backtest/` | T01–T05 |
| T07 | 风控/运维工程师 | `src/rart_ml/risk/`, `src/rart_ml/ops/` | T05, T06 |
| T08 | 独立评估/红队 | `src/rart_ml/evaluation/`（独立脚本）+ 报告 | T01–T06（只读） |

## 2. 状态机与看板

`STATUS.md` 是唯一状态源。每个任务一行，状态只能是：

- `todo`：未开始
- `in_progress`：已领取，正在实现
- `review`：已提交交接，等 orchestra 验收
- `blocked`：被依赖/数据/接口阻塞（必须写原因）
- `done`：验收通过

agent 领取任务时：把对应行改为 `in_progress`，填 owner 与开始日期；完成时改为 `review`，写 `handoffs/T0X.md`。只有 orchestra 能把 `review` 改为 `done`。

## 3. 文件所有权（硬约束）

- **只改自己负责的模块目录** + `handoffs/T0X.md` + `STATUS.md` 对应行。
- **只读**：`docs/`、`CONTRACTS.md`、`AGENTS.md`、`readme.MD`、其他模块目录、`investment-qlib/data/`（市场数据）。
- 需要改契约/字段/接口：在 `handoffs/T0X.md` 写 `PROPOSAL:`，由 orchestra 改 `CONTRACTS.md`；不要直接改。
- 需要新增共享工具：先放自己模块；被两个以上模块复用再提议提升到 `common/`。
- 产物只写 `artifacts/<area>/`，不写仓库根或其他目录；临时文件用 `artifacts/tmp/`，用完删。

## 4. 交接模板（`handoffs/T0X.md`）

```markdown
# T0X 交接 — <任务名>
- Owner:
- 日期:
- 状态: review / blocked
- 完成内容:
- 新增/修改文件:
- 运行命令:
- 结果与关键数字:
- 验收自检（逐条对应任务卡）:
- 已知问题/风险:
- 需要 orchestra 决策的事项:
```

## 5. 验收流程

1. agent 提交 `review` + 交接。
2. orchestra 读交接、抽查代码/产物、跑任务卡验收命令。
3. 通过 → `done`；不通过 → 退回 `in_progress` 并写具体缺口。
4. 跨模块集成由 orchestra 做，不允许 agent 直接改别人模块“顺手修”。
5. 每个阶段过 **Go/No-Go 闸门**（`docs/acceptance.md`）；未过线不得进入下一阶段，更不能进入 holdout。

## 6. Holdout 锁

- `2025-01-01 ~ 2026-12-16` 为 holdout；T02–T07 在开发/验证阶段不得读取其标签/收益/回测结果。
- 代码中必须有显式 split 配置（`dev` / `valid` / `holdout`）；默认只加载 `dev`/`valid`。
- holdout 只在 T08 完成预注册检查、T04/T06 冻结代码后运行一次；任何“看一眼”都要在 `STATUS.md` 记录并视为污染。

## 7. 硬件与工程约束

- 16GB 内存 / 256GB 磁盘（可用余量按 6–7GB 最坏情况）：禁止全市场宽面板落盘；按年/块流式，`float32`。
- qlib：`kernels=1`、`joblib_backend="threading"`；LightGBM `n_jobs=1`；禁止多进程/多并发。
- 不堆 checkpoint；模型/报告单文件 <100MB；日志轮转；临时文件清理。
- 不 commit / push，除非用户或 orchestra 明确要求。
- 不删除/覆盖 `investment-qlib/data/` 下任何市场数据；不读旧信号库/旧模型/旧熔断表/旧 `my_*_pool.txt`。

## 8. 每次交接的 Review Checklist

- [ ] 是否只改了自己模块？
- [ ] 是否有负向 `Ref` 进入特征？（标签除外）
- [ ] 最后一日（2026-12-16）特征是否非 NaN？
- [ ] train/serve 信息集是否一致（截断重训 vs 全量重训）？
- [ ] 是否误用了 holdout？
- [ ] 是否用了真实价判涨跌停/整手，而复权价算收益？
- [ ] 产物是否落在 `artifacts/<area>/`，是否有 manifest（数据末日/配置哈希/代码版本）？
- [ ] 是否在 16GB/磁盘约束内（峰值内存、产物大小）？
- [ ] 是否更新了 `STATUS.md` 与 `handoffs/T0X.md`？
