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

## 策略规则（回测与实盘同源）

全部参数集中在 `src/qlib_project/constants.py::TREND_RULES`，回测 `backtest_trend`、实盘
`predict_day`、持仓指导 `position_manager` 三处共用，改一处即三处生效。

| 规则 | 默认值 | 说明 |
|---|---|---|
| `topk` / `max_positions` | 3 / 3 | 每日最多买 3 只、同时最多持有 3 只（已持仓不重复推荐，卖出释放仓位） |
| `hold_days` | 5 | 到期卖出（买入日记 0，第 5 个交易日收盘卖出） |
| `stop_loss` / `take_profit` | -8% / +10% | 先判到期，再判止损、止盈，均用决策日收盘价 |
| `trend_exit` | MA10 + 1% 缓冲 + 最短持有 2 日 | 收盘跌破 `MA10×(1-1%)` 视为趋势破坏 |
| `stop_cooldown_days` | 3 | 止损 / 趋势破坏卖出后 3 个自然日内禁止重买同一只票 |
| `use_market_filter` | True | 沪深300 收盘 < MA20 → **暂停买入**（仅停新仓，不清仓） |
| `market_exit` | False | 置 True 时大盘 < MA20 全仓离场（更激进，可与上者叠加） |

实盘里"暂停买入"的落地方式：当天不训练/不预测、不写 `trend_picks_*.csv`，只发一封含持仓操作指导的邮件。

卖出原因决定是否冷却：只有 `止损`/`趋势破坏` 进冷却期，`止盈`/`到期`/`手动` 不冷却。手工卖出可用
`--reason 止损` 指定，省略时按盈亏与持有天数自动推断：

```bash
$PY -m qlib_project.strategy.position_manager --mode=sell --code SZ002156 --shares 500 --price 11.20 --date 2026-11-05
```

## 回测区间怎么选

**先说成本**：回测本身不慢 —— 信号已存在时约 **0.4~0.6 秒/交易日**（109 个交易日 ≈ 1 分钟）。
真正耗时的是生成信号的 `roll`（每周一个模型，一个 cycle 3~5 分钟）和每晚 `predict`（约 13 分钟）。
所以"区间长一点"几乎不花时间，别为了省时间把窗口压到十几二十天。

**三条规则**

1. **终点上限 = 信号文件最后一天 + `signal_max_age`(10 天)**。信号过期后不会再开新仓，
   `--end` 设得再晚也只是空跑。省略 `--end` 时自动取这个上限。
   （目前信号到 2026-10-30，行情到 11-04，所以 `--end 2026-11-04` 以内都有意义。）
2. **起点要固定，不要漂移**。起点一改就等于换了一套初始持仓，同一份代码能得出相反结论：
   `2026-08-19 起` = **+6.55%**（夏普 2.84），`2026-08-10 起` = **-9.33%** —— 差异全来自
   "第一天恰好建了哪 3 只票"，不是策略变了。做版本对比时务必用同一起点。
3. **起点至少覆盖一次完整的"闸门开 → 关"**，且不短于 ~40 个交易日（否则 1~2 笔交易就决定结论）；
   也不要贴着信号起点（2026-01-05），前 ~20 个交易日只是 MA20 / `bias_20d` 的 warmup。

**推荐三档**（默认值已写进 `TREND_RULES["backtest_start"]`）

| 用途 | 命令 | 长度 | 实测 |
|---|---|---|---|
| 主口径 | `python -m qlib_project.backtest.backtest_trend` | 109 天 | ~35 秒 |
| 改完代码的回归自检 | `... --start 2026-08-01 --end 2026-11-04` | 62 天 | ~20 秒 |
| 想更稳的统计 | `... --start 2026-03-02` | ~170 天 | ~2 分钟 |

**结果怎么读**：9~11 月闸门一直关着，全程收益会被"停手"摊平，所以要成对看 ——
`06-01~08-18`（闸门基本开着，看策略 α）与 `08-19~11-04`（闸门关闭，看风控是否兜住）。
α 只看"闸门打开时的超额"，风控只看"闸门关闭时是否不再亏"。

### 信号跟不上行情怎么办（增量补信号）

回测能跑多远取决于 `data/models/trend/lgb_trend_pred.pkl` 里的信号，而不是行情数据。
信号落后时无需重跑全量 `roll`（2~3 小时，且是**整文件覆盖**，只 roll 一小段会把历史冲掉）：

```bash
# 只补最近两周 (约 5~9 分钟), 结果 merge 进已有信号文件, 历史原样保留
$PY -m qlib_project.strategy.trend_strategy --mode roll --append \
    --test_start 2026-10-26 --test_end 2026-11-04

# 不给日期时: --append 默认补最近 4 周
$PY -m qlib_project.strategy.trend_strategy --mode roll --append
```

重叠日期用本次新算的覆盖（同一周重训结果应当一致，用新的更保险），窗口外历史不动。
周一 22:00 的流水线会在 `predict` 之后自动补最近 14 天，所以正常情况下回测最多落后一周。

## 已知限制

- `TUSHARE_TOKEN` 相关的 `utils/api.py`、`scripts/dump/*` 需要 `pip install -e ".[data]"` 装 `tushare`；
  当前 conda 环境未安装，这些脚本属于财务数据补充链路，主流程（数据更新/预测/回测/持仓）不依赖。
- 财务数据脚本产出的 `data/fundamental/` 目录当前为空，说明该链路未在本机跑通。
- launchd 定时为每天 22:00（`~/Library/LaunchAgents/com.investment.trendpipeline.plist`），收盘后跑，
  当天数据当天出信号。非交易日（周末 / 法定节假日）由 `is_trading_day` 短路跳过；判断不出时按交易日处理。
- 数据更新依赖容器 `quirky_joliot` 内 `dolt fetch origin master` 从 dolthub S3 拉增量，
  境内网络偶发失败（日志里表现为 `Get "https://dolthub-chunks-prod.s3..."` 超时，重试 3 次后放弃）。
  失败时 pipeline 只跳过 predict、不动旧数据，需要时可手动重跑或给容器配代理。
- 价格口径：回测全程用复权价 `$close`（qlib 账户即复权口径，内部自洽）；实盘持仓指导用真实价
  `$close/$factor`（因为你的成本价是真实现金价）。两者只在持有期内恰好除权时才有差异，
  最多影响一次止损/止盈触发时点，长期可忽略。
