# investment-qlib / qlib_project（数据运维层）

本包现在只保留 **市场数据维护** 所需的代码：

- `scripts/run_daily_data_update.sh`：容器 `quirky_joliot` 内 dump qlib bin。
- `scripts/update_st_calendar.py`：ST 日历增量更新（新浪快照 + Tushare namechange 可选）。
- `scripts/is_trading_day.py`：交易日判断。
- `select/st_calendar.py`：ST 点阵日历读写。
- `utils/secrets.py`：凭据读取。
- `constants.py`：数据路径。

**新策略（RART-ML）的代码不在本包内**，统一放在仓库根目录的 `rart-ml/` 多 agent 共享工作区。
旧趋势策略的代码与文档已删除，历史见 git 记录与 `rart-ml/docs/failure_postmortem.md`。
