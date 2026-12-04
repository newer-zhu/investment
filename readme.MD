# Investment — A 股量化投研（Qlib 趋势策略）

基于 Microsoft Qlib 的日频趋势跟踪策略：每周重筛股票池、每周滚动重训 LightGBM、每日生成买入候选，
通过 CSV / 邮件交付，同时给出实盘持仓的"明日操作指导"。

> 回测、实盘预测、持仓管理共用 `constants.TREND_RULES` 一套规则，禁止各处分叉。

## 目录

```
investment/
├── investment-qlib/                  # 主项目
│   ├── data/                         # 数据与产物 (git 忽略)
│   │   ├── source/qlib_bin/          # Qlib provider: calendars / features / instruments
│   │   ├── models/trend/             # 信号 pkl (lgb_trend_pred, 增量维护, 回测与实盘共用)
│   │   ├── trend_predictions/        # 每日推荐 csv
│   │   └── positions/                # 实盘持仓 json
│   ├── src/qlib_project/
│   │   ├── constants.py              # 全部路径 + TREND_RULES（规则单一事实源）
│   │   ├── strategy/                 # trend_strategy(训练/预测) position_manager(持仓)
│   │   ├── select/                   # select_trend(在用) build_base_pool(池生成)
│   │   ├── backtest/backtest_trend.py
│   │   ├── utils/                    # secrets util logger email market_gate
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

`pyproject.toml` 声明了运行依赖（qlib / pandas / numpy / lightgbm / scipy / holidays / python-dateutil）。
财务数据补链路已在 2026-12-02 随瘦身一并移除（原 `.[data]` 可选组的 tushare/akshare）。
**注意 akshare 不是依赖**：`utils/util.py` 曾顶层 `import akshare` 却只为一个无调用方的
`get_prev_trade_date()` 服务，2026-12-03 已连同该函数一并删除 —— 干净环境缺 akshare 不会再
在 import 阶段崩掉（已用屏蔽 akshare 的解释器验证过整条导入链）。

## 配置凭据

真实密钥**不入库**。三种方式任选，优先级从高到低：

1. 环境变量：`export SMTP_PASSWORD=...`（邮件发送用；`TUSHARE_TOKEN` 随财务链路移除，已不需要）
2. `investment-qlib/.env`（参考 `.env.example`）
3. 仓库根 `config.ini` 的 `[secrets]` 段（参考 `config.ini.example`）

`config.ini`、`.env` 均已加入 `.gitignore`；缺少 `SMTP_PASSWORD` 时邮件环节会报错并提示配置位置（预测本身照常出结果）。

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

# 闸门预检：只 dolt pull + 查沪深300，判断开闸/关闸（约 1 分钟，不转 bin）
$PY -m qlib_project.scripts.gate_precheck
# → 退出码 0=开闸 10=关闸 20=无法判定；stdout 末行 GATE_OPEN / GATE_CLOSED / GATE_UNKNOWN

# 闸门优先的每日流水线（定时任务调这个）：闸门关就跳过 9 分钟的 bin 转换
bash src/qlib_project/scripts/run_gate_pipeline.sh           # 同一天只跑一次
bash src/qlib_project/scripts/run_gate_pipeline.sh --force   # 强制重跑
# 注意：这个脚本只认位置参数 --force，`FORCE=1 bash ...` 无效（脚本内部会把 FORCE 重置成 0），
#       会直接走"今日已执行过"分支退出。`FORCE=1` 那套只对 run_daily_pipeline.sh 有效。

# 持仓与操作指导
$PY -m qlib_project.strategy.position_manager --mode=status
$PY -m qlib_project.strategy.position_manager --mode=buy --code SZ002156 --shares 500 --price 12.34
```

每日流水线由定时任务在每天 **22:00** 触发（WorkBuddy 定时任务 / launchd 两者都指向同一个入口）：
`run_gate_pipeline.sh` → 非交易日短路 → 闸门预检 → 闸门开才做数据更新 → [周一刷新基础池] → 预测，
日志在 `investment-qlib/logs/`。需要跳过闸门判断直接补数据/补预测，用
`FORCE=1 /bin/zsh src/qlib_project/scripts/run_daily_pipeline.sh`（这是不带闸门的底层脚本）。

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
| `market_gate_buffer` | 1% | 闸门滞回带：跌破 `MA20×(1-1%)` 才关，站上 `MA20×(1+1%)` 才开，带内维持原状态 |
| `market_gate_confirm` | 1 | 翻态需连续确认的交易日数（1 = 当日翻转） |
| `buy_max_bias_20d` | 30% | 买入端偏离上界：已高于 MA20 超 30% 的票不进候选（`None` 关闭）。只是尾部护栏，见下文实测 |

实盘里"暂停买入"的落地方式：当天不训练/不预测、不写 `trend_picks_*.csv`，只发一封含持仓操作指导的邮件。

卖出原因决定是否冷却：只有 `止损`/`趋势破坏` 进冷却期，`止盈`/`到期`/`手动` 不冷却。手工卖出可用
`--reason 止损` 指定，省略时按盈亏与持有天数自动推断：

```bash
$PY -m qlib_project.strategy.position_manager --mode=sell --code SZ002156 --shares 500 --price 11.20 --date 2026-11-05
```

平仓记录写全 `shares / amount / pnl / pnl_pct / reason / partial`，所以 `--mode=status` 末尾会直接
列出已实现盈亏（累计金额 + 胜率 + 最近 5 笔），不需要回看建仓时买了多少股。

- **卖超会被裁到实际持仓**并打印 `[WARN]`，避免凭空造出已实现金额。
- **部分卖出**（`shares` 小于持仓）也会留一条 `partial: true` 记录，保住已实现金额；
  但它**不触发冷却期** —— 底仓还在，不属于止损离场，且该票已被持仓列表挡在候选之外。
- 早期记录若没有 `shares` 字段，汇总会跳过并在末尾提示条数，不会算错总额。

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

## 闸门滞回带（为什么不用裸 MA20）

**问题**：`close >= MA20` 在均线附近一天翻一次。2026-06 的日志里出现过三次"跌破 → 次日重回"
（06-02→06-03、06-08→06-16、06-29→06-30）。每次"恢复"都立刻买满 3 只，于是风控并没有挡住亏损，
只是把亏损换了个日期 —— 这叫 whipsaw。

**规则**：收盘跌破 `MA20×(1-buffer)` 才关闸，站上 `MA20×(1+buffer)` 才开闸，带内维持原状态。
`buffer=0` 且 `confirm=1` 时与原来的 `close>=MA20` **逐日完全等价**（已逐日校验），所以能直接做对照。

**实测**（2026-01-05 ~ 2026-11-04，201 个交易日，同一份信号、同一起点）

| 参数 | 翻态 | 累计收益 | 夏普 | 最大回撤 | 笔数 | 胜率 | 盈亏比 | 进场滞后 | 离场滞后 |
|---|---|---|---|---|---|---|---|---|---|
| 裸 MA20（原） | 27 | +24.80% | 1.29 | -17.93% | 71 | 53.5% | 1.28 | — | — |
| **1% 滞回（现用）** | **13** | **+54.21%** | **2.68** | **-15.32%** | 59 | 62.7% | 1.67 | 1.2 天 | 0.2 天 |
| 2% 滞回 | 7 | +85.66% | 3.93 | -9.13% | 53 | 66.0% | 1.57 | 3.0 天 | 2.0 天 |
| 1% + 连续 2 日确认 | 9 | +75.45% | 3.44 | -7.52% | 58 | 62.1% | 1.87 | — | — |

短窗（06-01~11-04，106 天）同样方向：裸 MA20 **-10.60%** → 1% 滞回 -10.31% → 2% 滞回 **+7.81%**；
而"连续 2 日确认、无滞回"反而最差（**-16.08%**，最大回撤 -22.53%）—— 无缓冲的"迟一天"只是让卖更晚。

**为什么最终选 1%，不是 2%**

1. **2% 的增量几乎全来自 6-8 月一段**（2%/1% 在 1-5 月逐月收益完全相同，差异从 6 月开始），
   属于单段样本，换个行情就未必成立；1% 的增益分散在 1、3、4、5、8 月。
2. **代价不对称**：滞回带让"开闸"也变慢。1% 进场只滞后 1.2 天、离场 0.2 天；2% 是 3.0 天 / 2.0 天。
   追涨策略最怕踏空第一波，V 型反弹里晚 3 天进场会直接吃掉 α。
3. `confirm=2` 在 buffer=0 时反而更差（-16.08% vs -10.60%），说明"延迟确认"本身不稳定，
   因此保持 `confirm=1`，只用滞回带这一种机制。

**收益数字怎么读**：59 笔交易、单一路径，+54% 与 +24% 的差异其实只由十来次建仓决定，
不能理解成"稳定多赚 30 个点"。真正结构性可信的是：**翻态 27→13 次，同样的行情少折腾一半**。

复现对照（默认已取 `TREND_RULES`，命令行可覆盖）：

```bash
$PY -m qlib_project.backtest.backtest_trend --start 2026-01-05 --end 2026-11-04 --gate-buffer 0     # 原逻辑
$PY -m qlib_project.backtest.backtest_trend --start 2026-01-05 --end 2026-11-04 --gate-buffer 0.02  # 2% 对照
$PY -m qlib_project.backtest.backtest_trend --start 2026-01-05 --end 2026-11-04 --gate-confirm 2    # 连续确认
```

实盘不落盘闸门状态，而是用 `utils/market_gate.gate_on_date` 回放最近 250 天重算 ——
避免状态文件与回测漂移（已抽样校验：实盘与回测逐日判定一致）。

## 分层限仓（实验结论：不投产）

闸门只有一个二元状态：开 → 3 只满仓，关 → 空仓。分层限仓想把"开"拆成几档
（偏离 MA20 越少，允许的持仓越少），只限制**开仓上限**、不强制减仓。

参数格式 `--gate-slots "偏离度阈值:目标仓位数,..."`，`TREND_RULES["market_gate_slots"]`
默认 `None`（= 保持二元开关）。

2026-01-05 ~ 11-06 敏感性网格（满仓阈值 × 中间档只数，共 8 组 + 基线）：

| 配置 | 累计 | 夏普 | 最大回撤 | 年化波动 | 日均换手 | 笔数 |
|---|---|---|---|---|---|---|
| 基线（二元） | +54.21% | 2.67 | -15.32% | 21.01% | 0.107 | 59 |
| 1.5% / 中间 1 只 | +50.54% | 2.46 | -18.53% | — | 0.092 | 45 |
| 1.5% / 中间 2 只 | +46.36% | 2.34 | -17.73% | — | 0.096 | 50 |
| 2.0% / 中间 1 只 | +56.57% | 3.02 | -8.71% | 19.05% | 0.076 | 37 |
| 2.0% / 中间 2 只 | +55.54% | 2.92 | -11.00% | 19.47% | 0.095 | 48 |
| 2.5% / 中间 1 只 | +27.03% | 1.55 | -10.10% | — | 0.071 | 35 |
| 2.5% / 中间 2 只 | +55.84% | 2.98 | -10.99% | 19.08% | 0.093 | 47 |
| 3.0% / 中间 1 只 | +43.13% | 2.29 | -7.50% | — | 0.073 | 35 |
| 3.0% / 中间 2 只 | +50.50% | 2.66 | -11.36% | 19.79% | 0.095 | 39 |

结论（也是不投产的理由）：

- **降回撤是连续的**：阈值 ≥2% 的每一组回撤都从 -15.3% 收到 -7.5%~-11.4%，波动
  21.0%→19.1%~19.8%。机制清楚：平均持仓从 ~2.6 只降到 ~2.2 只，等于把总暴露乘 0.85。
- **增收益是单点的**：只有 2.0% 两档收益为正，1.5% 两档反而更差（-3.7/-7.9pp），
  2.5% / 中间 1 只直接掉到 +27%。阈值挪 0.5 个点结果就从 +56% 跳到 +27%，
  说明这点差异是路径噪声，不是可依赖的 alpha。
- **中间档只留 1 只是坏的**：m1 四档收益 50.5 / 56.6 / 27.0 / 43.1，方差远大于 m2
  （46.4 / 55.5 / 55.8 / 50.5）。
- 更关键的一点：既然效果等价于"整体仓位 ×0.85"，那用仓位系数就能做到同样的事，
  而且不用引入新状态；分层限仓没有提供新信息。

复现：

```bash
$PY -m qlib_project.backtest.backtest_trend --start 2026-01-05 --end 2026-11-06 \
    --gate-slots "0.02:3,0.00:2"
```

## 买入端 bias_20d 上界（默认 30%，是"尾部护栏"不是 alpha）

`TREND_RULES["buy_max_bias_20d"] = 0.30`：候选股若已偏离 20 日均线 30% 以上，
不进买入候选（`None` = 关闭）。实现放在 `apply_trend_buy_filter`（回测与实盘共用入口，
见 `trend_strategy.py`），因此只影响**新建仓**，不碰训练池、不影响持仓卖出。
回测可覆盖：`--max-bias-20d 0.30`（传 `-1` 关闭）。

**它不能提高收益，只能少买最贵的那一小撮。** 2026-01-05 ~ 12-03 实测：

组合回测（同一信号文件，只换阈值）：

| 上界 | 累计 | 夏普 | 最大回撤 | 笔数 |
|---|---|---|---|---|
| 关闭 | +47.14% | 2.25 | -18.58% | 59 |
| 20% | +55.85% | 2.50 | -15.24% | 59 |
| 25% | +55.81% | 2.55 | -14.67% | 59 |
| **30%（默认）** | +43.76% | 2.10 | -16.26% | 60 |
| 40% | +45.56% | 2.20 | -18.54% | 59 |

数字非单调（25% 最好、30% 反而低于关闭），差异全在噪声内 —— 59 笔交易的单一路径
不足以判定优劣。换成大样本才看得清（4,876 条候选 / 1,549 只股票 / 219 个信号日，
次日收盘买入、持 5 日）：

| bias_20d 分桶 | 笔数 | 平均 5 日 | 胜率 |
|---|---|---|---|
| 15-20% | 574 | +0.42% | 44.9% |
| 20-25% | 287 | -1.35% | 44.6% |
| 25-30% | 158 | -0.57% | 44.9% |
| 30-40% | 99 | -1.66% | 37.4% |
| 40-60% | 30 | -2.83% | 33.3% |

但**只在候选池里成立，到实际买入点（每日 score 前 3）就不成立了**：30% 上界全年
只拦掉 27/648 笔（4.2%，影响 24/216 个信号日），这 27 笔平均 +0.97%，留下的 621 笔
平均 +1.41% —— 均值差 -0.45%，Welch t=-0.15、**p=0.88，统计上完全不可区分**。
且分半年看方向相反：上半年被拦 +3.47% vs 保留 +3.68%（几乎无差），
下半年被拦 -4.05% vs 保留 -1.15%（上界确实挡了亏钱的）。

所以结论分两层：

- **30% 上界是低成本的尾部护栏**：它挡掉的票期望收益略低、且正是"涨了一大截才追"
  的形态，代价是 11% 的交易日少一个候选。留着，但别指望它提高收益。
- **不能收得更紧**：0.15 上界会砍掉 16% 的候选，组合回测直接掉到 -23.58%
  （同窗口关闭为 -14.42%）—— 砍太深就开始买更弱的票，比追高更糟。
  0.20 以下没有证据支持，`0.25~0.30` 是能接受的区间。

## 回测为什么能跑得动（特征面板预取）

逐日循环每天要读一次单日行情（持仓票 + 当日候选全池）。qlib 的 `D.features` 每次都会
新建表达式引擎，默认 `kernels=6 + multiprocessing` 还要现拉 6 个进程，单次几秒 ——
全年 200 天就是几小时，参数网格根本跑不完。

现在改成：回测开始时把区间内需要的 6 个表达式**一次性**查出来，按日期切好放内存，
逐日只做切片；`qlib.init(kernels=1)` 避免无谓的进程池开销。取数结果与原逐日查询
逐元素一致（抽样 4 个交易日 × 每日 400 只：最大绝对差 0.000e+00，NaN 位置一致），
全年基线指标也与改造前完全相同（+54.21% / 夏普 2.67 / -15.32%）。

- 想核对两种取数是否一致：`--no-panel-cache`（退回逐日查库，慢很多）。
- 面板按 `(股票集合, 起止日)` 记忆化，同进程内跑多组参数只付一次预取成本。

## 闸门优先的每日流水线（省掉闸门关闭日的 9 分钟转换）

完整数据更新分两段：`dolt pull`（约 1 分钟）+ 转 qlib bin（约 9 分钟）。
闸门关着的日子反正不买，第二段纯属浪费 —— 2026 年 10~11 月就连续关了一个多月。

`run_gate_pipeline.sh` 把顺序改成"先判闸门、再决定拉不拉"：

1. `is_trading_day` 不是交易日直接退出；
2. `gate_precheck`：只 pull + 从 dolt 查沪深300 收盘，走同一套状态机判闸门（约 1 分钟）；
3. 闸门关 → 记一行日志收工；闸门开（或判定失败时保守处理）→ 调 `run_daily_pipeline.sh` 跑全量。

**判定口径**（`gate_precheck.py`）：历史状态用本地 qlib 数据回放（完整历史，状态最准），
dolt 里比本地新的几天用同一状态机续算。MA20 一律用 dolt 自己的收盘算 —— qlib 的 `$close`
对 SH000300 做了整体缩放，两边不能混；但 `close/MA20` 是尺度无关的比值，所以状态机可以无缝接续。
已验证：从 11-13 / 11-20 / 11-24 / 11-25 / 11-26 / 11-30 六个截断日续算，最终状态全部收敛到真值。

**幂等**：`logs/.gate_pipeline_done` 记当天日期，`logs/.gate_pipeline.lock` 做互斥。
launchd 与 WorkBuddy 定时任务同时触发也不会重复拉数据 / 重复发邮件；后来者直接输出当天摘要。

**坑：launchd 里没有 `/usr/local/bin`**。launchd 给子进程的是精简 PATH（`/usr/bin:/bin:/usr/sbin:/sbin`），
而 docker 装在 `/usr/local/bin/docker`。`gate_precheck._docker()` 用 `subprocess.run(["docker", ...])`，
找不到就抛 `FileNotFoundError` → 被映射成 `rc=127 "docker 命令不存在"` → `GATE_UNKNOWN`，闸门整晚判不出来；
偏偏后半段 `run_daily_pipeline.sh` 自己 `export PATH` 了，数据更新和 predict 照样成功 ——
表现出来就是"同一晚前半段失败、后半段成功"，很容易误判成 docker/容器坏了。
**手动 `docker ps` 能跑 ≠ launchd 里能跑**。`run_gate_pipeline.sh` 已补 `export PATH="…:/usr/local/bin:…"`
（与另外三个脚本一致）；写新的 launchd 脚本时记得同样补。

### 调度安排

- **WorkBuddy 定时任务**「趋势策略每日预测（闸门优先）」：工作日 22:00 执行 `run_gate_pipeline.sh`，并把结果汇报到会话里。
- **launchd**（`com.investment.trendpipeline.plist`）原本直线调用 `run_daily_pipeline.sh`（不判闸门）。
  2026-12-02 已把它改指向 `run_gate_pipeline.sh`，备份在 `.plist.bak-20261202`。
  改完后曾因 `launchctl bootstrap` 返回 `5: Input/output error` 停留在未加载状态，当晚已恢复加载，
  22:00 正常触发（`launchctl print` 显示 `state = not running` / `last exit code = 0`）。重装或检查用：

  ```bash
  launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/com.investment.trendpipeline.plist
  launchctl print gui/$(id -u)/com.investment.trendpipeline | grep -E "state|Hour|Minute"
  ```

  想退回旧行为：`cp com.investment.trendpipeline.plist.bak-20261202 com.investment.trendpipeline.plist` 再 bootstrap。

## 已知限制

- 财务数据链路（`utils/api.py`、`scripts/dump/*`、`scripts/convert/*`）已于 2026-12-02 整体移除：
  无任何模块 import、也无脚本调用，`data/fundamental/` 从未产出过内容。主流程（数据更新 / 预测 / 回测 / 持仓）
  本来就不依赖它。同时移除了 `select_tech` / `select_trash` / `rebound_strategy` / `backend_score_sender` /
  `filter_stocks` / `test.py` 等无人引用的旧代码（约 4 千行），需要时用 `git log` 找回。
- launchd 定时为每天 22:00（`~/Library/LaunchAgents/com.investment.trendpipeline.plist`），收盘后跑，
  当天数据当天出信号。非交易日（周末 / 法定节假日）由 `is_trading_day` 短路跳过；判断不出时按交易日处理。
- 数据更新依赖容器 `quirky_joliot` 内 `dolt fetch origin master` 从 dolthub S3 拉增量，
  境内网络偶发失败（日志里表现为 `Get "https://dolthub-chunks-prod.s3..."` 超时，重试 3 次后放弃）。
  失败时 pipeline 只跳过 predict、不动旧数据，需要时可手动重跑或给容器配代理。
- **容器脚本补丁需手工保留**（改的是容器内 `/investment_data/dump_qlib_bin.sh`，**容器重建会丢**）。
  一共四处，都对应"数据其实好了但脚本报错 / 脚本卡住"这类假故障：

  1. 结尾 `tar` 生成命令早已注释，却留着 `ls -lh ./qlib_bin.tar.gz` → 必返回非 0 → 整脚本判失败
     （备份 `.bak`）。宿主机侧另有兜底判据（日历推进到当天即算成功）。
     `docker exec quirky_joliot sed -i 's#^ls -lh ./qlib_bin.tar.gz#[ -f ./qlib_bin.tar.gz ] \&\& ls -lh ./qlib_bin.tar.gz || echo "[INFO] no tarball"#' /investment_data/dump_qlib_bin.sh`
  2. `dolt fetch` 在网络差时会挂 30 分钟以上 → 加 `timeout 600` 让它快速失败好让宿主机重试。
  3. `dolt reset origin/master` + `dolt checkout .` 之后，工作区里"被删的表"并不会恢复
     （`dolt checkout .` 没有 git 那样整仓恢复的语义），残留未提交改动会让 `dolt pull` 直接
     报 `cannot merge with uncommitted changes`，`set -e` 把整个脚本带走 —— 表现就是"卡在 pull"。
     补丁按 `dolt status` 列出的表逐个 `dolt checkout <表>` 后再 pull（备份 `.bak2`）。
  4. `dolt sql-server &` 后面固定 `sleep 5s` 不够：pull 出新提交后 server 冷启动更久，
     前 1 分钟内查询全返回 `table not found`，早期若干只票会漏写。补丁改成主动探活（最多等 2 分钟，
     备份 `.bak3`）。

  补丁的可用性判断：跑完看 `calendars/day.txt` 末行是否推进到最新交易日，以及是否生成了新的
  `trend_picks_*.csv`。
- 数据更新日志里的 `error running query ... table not found: final_a_stock_eod_price` **是 WARN，不是故障**：
  dump 脚本给 VWAP 字段按 symbol 查表，表里查不到该 symbol 就打一条，一次更新能刷出上万条
  （2026-12-02 那次 12,361 条）。不影响 bin 产出、predict 与选股结果，**看到不用管**；
  判断成败只看日历末行是否推进 + 是否出了推荐 csv，别拿这类告警当失败信号。
- ST 名单：**已停止更新，但不是"完全不参与"**——这点容易误读，说清楚它的实际作用范围。
  - **唯一影响面是"基础池构建"**。`build_base_pool` 剔除 ST 靠两处判据：名称含 `ST` / `退`
    （读 `data/cache/stock_basic.csv`，快照停在 **2026-08-13**），以及 `load_st_codes()`
    读 `data/source/st_info/` 的冻结名单（快照停在 **2026-08-26**）。两份都是静态快照，
    所以**此后新被 ST 的票不会被剔除**，仍会进基础池、参与训练与选股。
  - **预测、闸门判定、下单过滤都不读 ST 名单**；`is_st` 字段在代码里没有任何下游消费者。
  - 所以数据更新日志末尾的 `[WARN] TUSHARE env not set, skip ST info fetch (is_st)` 是
    **预期行为**，不是故障，不用处理。
  - 想恢复动态剔除：要么把 `stock_basic.csv` 和 `st_info/*.csv` 刷新到最新，要么在
    `build()` 里跳过 `load_st_codes`（承认这层过滤已名存实亡）。
- 价格口径：回测全程用复权价 `$close`（qlib 账户即复权口径，内部自洽）；实盘持仓指导用真实价
  `$close/$factor`（因为你的成本价是真实现金价）。两者只在持有期内恰好除权时才有差异，
  最多影响一次止损/止盈触发时点，长期可忽略。
