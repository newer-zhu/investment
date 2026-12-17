# rart-ml/tests

- 单元/集成/泄漏回归测试；pytest 运行。
- 命名：`test_data_*.py`（T01）、`test_features_*.py`/`test_labels_*.py`（T02）、`test_regime_*.py`/`test_candidates_*.py`（T03）、`test_model_*.py`（T04）、`test_portfolio_*.py`（T05）、`test_backtest_*.py`（T06）、`test_risk_*.py`/`test_ops_*.py`（T07）、`test_eval_*.py`（T08）。
- 必须覆盖：无前视/负向 Ref lint、最后一日非 NaN、涨跌停/停牌/整手、T+1、成本、holdout 锁、熔断不死锁。
- 测试不得联网、不得真发邮件、不得写市场数据。
