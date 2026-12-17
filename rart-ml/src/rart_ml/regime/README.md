# rart_ml.regime

- Owner: T03
- 职责：L1 市场状态分、波动率目标、回撤降仓、总仓位 `exposure_target`。
- 输入：HS300 指数、主板广度（T01 universe + 行情）。
- 输出：`artifacts/regime/regime_daily.parquet`。
- 契约：`CONTRACTS.md` §3.2。
- 禁止：用指数 `$close` 直接算 MA（必须 `adjclose` 或 `close/factor`）。
