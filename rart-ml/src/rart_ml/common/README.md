# rart_ml.common

- Owner: T01（路径/日历/IO）；其他共享工具需 orchestra 批准
- 职责：路径常量、交易日历、split/purge/embargo、manifest/哈希、日志。
- 输入：无（只读配置/环境）。
- 输出：被所有模块引用的纯工具；不放策略逻辑。
- 禁止：写交易规则、读旧信号/旧模型。
