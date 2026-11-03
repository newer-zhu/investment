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
│   │   ├── select/                   # select_trend(在用) build_base_pool(池生成) select_tech/trash(旧)
│   │   ├── backtest/backtest_trend.py
│   │   ├── utils/                    # secrets util api logger email backend
│   │   └── scripts/                  # 每日流水线 shell + python 入口
│   ├── pyproject.toml                # 可编辑安装 / 依赖声明
│   └── docs/trend_trading_discipline.md
├── archive/legacy_akshare/           # 已停用的 v1 akshare 链路（见其 README）
├── config.ini.example                # 配置模板（复制为 config.ini）
└── readme.MD
```

## 环境

```bash
PY=/Users/zhuhongduo/miniconda3/envs/qlib_env/bin/python

# 安装为可编辑包 (推荐): 之后任何目录都能 import qlib_project / python -m qlib_project.xxx
cd investment-qlib && $PY -m pip install -e . --no-deps

# 若 pip install -e 报 wheel 临时目录 EEXIST (本机遇到过), 改用:
cd investment-qlib && $PY setup.py -q develop --no-deps
```

`pyproject.toml` 声明了运行依赖；财务数据补链路的 `tushare`/`akshare` 是可选组 `.[data]`。

## 配置凭据

真实密钥**不入库**。三种方式任选，优先级从高到低：

1. 环境变量：`export TUSHARE_TOKEN=... SMTP_PASSWORD=...`
2. `investment-qlib/.env`（参考 `.env.example`）
3. 仓库根 `config.ini` 的 `[secrets]` 段（参考 `config.ini.example`）

`config.ini`、`.env` 均已加入 `.gitignore`；缺少 `TUSHARE_TOKEN` 时相关脚本会立即报错并提示配置位置。

## 常用命令

```bash
cd investment-qlib
PY=/Users/zhuhongduo/miniconda3/envs/qlib_env/bin/python

# 当日预测（自动取最近有数据的交易日；已有推荐则跳过；--dry-run 只打印不执行）
$PY -m qlib_project.scripts.run_daily_predict --dry-run

# 生成/刷新基础股票池（主板 ∩ 非ST ∩ 近期有行情），周一流水线会自动跑
$PY -m qlib_project.select.build_base_pool            # 纯主板 ~2600 只
$PY -m qlib_project.select.build_base_pool --industry tech   # 再叠科技行业过滤

# 回测
$PY -m qlib_project.backtest.backtest_trend

# 判断某天是否 A 股交易日（周末/法定节假日 → 不跑流水线）
$PY -m qlib_project.scripts.is_trading_day               # 今天
$PY -m qlib_project.scripts.is_trading_day --date 2026-10-05

# 持仓与操作指导
$PY -m qlib_project.strategy.position_manager --mode=status
$PY -m qlib_project.strategy.position_manager --mode=buy --code SZ002156 --shares 500 --price 12.34
```

每日流水线由 launchd 触发（每天 **22:00**）：`run_daily_pipeline.sh` → 非交易日短路 → 数据更新 →
[周一刷新基础池] → 预测，日志在 `investment-qlib/logs/`。需要强制跑（周末/节假日补数据）用
`FORCE=1 /bin/zsh src/qlib_project/scripts/run_daily_pipeline.sh`。

## 已知限制

- `TUSHARE_TOKEN` 相关的 `utils/api.py`、`scripts/dump/*` 需要 `pip install -e ".[data]"` 装 `tushare`；
  当前 conda 环境未安装，这些脚本属于财务数据补充链路，主流程（数据更新/预测/回测/持仓）不依赖。
- 财务数据脚本产出的 `data/fundamental/` 目录当前为空，说明该链路未在本机跑通。
- launchd 定时为每天 22:00（`~/Library/LaunchAgents/com.investment.trendpipeline.plist`），收盘后跑，
  当天数据当天出信号。非交易日（周末 / 法定节假日）由 `is_trading_day` 短路跳过；判断不出时按交易日处理。
- 数据更新依赖容器 `quirky_joliot` 内 `dolt fetch origin master` 从 dolthub S3 拉增量，
  境内网络偶发失败（日志里表现为 `Get "https://dolthub-chunks-prod.s3..."` 超时，重试 3 次后放弃）。
  失败时 pipeline 只跳过 predict、不动旧数据，需要时可手动重跑或给容器配代理。
