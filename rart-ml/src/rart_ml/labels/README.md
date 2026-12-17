# rart_ml.labels

- Owner: T02
- 职责：15 日三重障碍标签、前瞻收益、average uniqueness 权重、split/purge 标签边界。
- 输入：候选事件（T03 调用）、行情（只读）。
- 输出：标签列 + 权重；供 T03 事件表/T04 训练。
- 契约：`CONTRACTS.md` §3.3。
- 禁止：标签进入特征；holdout 标签提前暴露。
