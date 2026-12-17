# rart_ml.risk

- Owner: T07
- 职责：硬止损/移动止损/MA60 破位/时间止损、组合回撤阶梯、模型健康三层熔断。
- 输入：T05 组合、T06 净值/交易、T04 预测。
- 输出：风控动作/信号；`runbook` 相关配置。
- 契约：`docs/strategy_design.md` §3-L5。
- 禁止：熔断只读陈旧库导致死锁；stale/error 当放行；用风控替代 alpha。
