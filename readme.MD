# Investment — A 股量化投研（Qlib 趋势策略）

基于 Microsoft Qlib 的日频趋势跟踪策略：每周重筛股票池、每周滚动重训 LightGBM、每日生成买入候选，
并通过 CSV / 邮件 / 后端接口交付，同时给出实盘持仓的"明日操作指导"。

> 回测、实盘预测、持仓管理共用 `constants.TREND_RULES` 一套规则，禁止各处分叉。

## 目录

```
investment/
├── investment-qlib/                  # 主项目
│   ├── data/                         # 数据与产物 (git 忽略)
│   │   ├── source/qlib_bin/          # Qlib provider: calendars / features / instruments
│   │   ├── models/trend/             # 模型与信号 pkl
│   │   ├── trend_predictions/        # 每日推荐 csv
│   │   └── positions/                # 实盘持仓 json
│   ├── src/qlib_project/
│   │   ├── constants.py              # 全部路径 + TREND_RULES（规则单一事实源）
│   │   ├── strategy/                 # trend_strategy(训练/预测) position_manager(持仓) rebound(停用)
│   │   ├── select/                   # select_trend(在用) select_tech/select_trash(旧)
│   │   ├── backtest/backtest_trend.py
│   │   ├── utils/                    # secrets util api logger email backend
│   │   └── scripts/                  # 每日流水线 shell + python 入口
│   └── docs/trend_trading_discipline.md
├── archive/legacy_akshare/           # 已停用的 v1 akshare 链路（见其 README）
├── config.ini.example                # 配置模板（复制为 config.ini）
└── readme.MD
```

## 环境

```bash
# 运行环境 (macOS, Python 3.9)
PY=/Users/zhuhongduo/miniconda3/envs/qlib_env/bin/python
pip install -r investment-qlib/requirements.txt
```

## 配置凭据

真实密钥**不入库**。三种方式任选，优先级从高到低：

1. 环境变量：`export TUSHARE_TOKEN=... SMTP_PASSWORD=...`
2. `investment-qlib/.env`（参考 `.env.example`）
3. 仓库根 `config.ini` 的 `[secrets]` 段（参考 `config.ini.example`）

`config.ini`、`.env` 均已加入 `.gitignore`；缺少 `TUSHARE_TOKEN` 时相关脚本会立即报错并提示配置位置。

## 常用命令

```bash
cd investment-qlib
export PYTHONPATH=src

# 当日预测（自动取最近有数据的交易日；已有推荐则跳过）
$PY src/qlib_project/scripts/run_daily_predict.py

# 回测
$PY src/qlib_project/backtest/backtest_trend.py

# 持仓与操作指导
$PY src/qlib_project/strategy/position_manager.py --mode=status
$PY src/qlib_project/strategy/position_manager.py --mode=buy --code SZ002156 --shares 500 --price 12.34
```

每日流水线由 launchd 触发：`run_daily_pipeline.sh`（数据更新 → 预测），日志在 `investment-qlib/logs/`。

## 已知限制

- `TUSHARE_TOKEN` 相关的 `utils/api.py`、`scripts/dump/*` 需要本机安装 `tushare`；当前 conda 环境未安装，
  这些脚本属于财务数据补充链路，主流程不依赖。
- `my_base_pool.txt` 缺失时预测会回退到全主板（约 6000 只），速度慢且口径与回测不一致。
- `utils/` 内存在 `from utils.x` 与 `from qlib_project.utils.x` 两种导入风格，依赖 `sys.path` 注入。
