# 量化流水线 Workflow

> 这份文档回答一个问题：**从行情进来到推荐出去，每一步谁读谁写、谁在什么时候拦单。**
> 改流水线（尤其是 `run_gate_pipeline.sh` / `predict_day` / 信号库写入顺序）之前先看这里。
> 权威规则参数仍在 `constants.py::TREND_RULES`，本文件只画链路、标约束，不复述参数表。

## 1. 全景

整条链路的骨架是**一个信号库串起四件事**：数据、选股、训练预测、回测。

```mermaid
flowchart TD
  subgraph D["① 数据获取 · 每日 22:00"]
    S3["dolthub S3<br/>增量行情源"] --> CT["容器 quirky_joliot<br/>dolt pull + dump bin"]
    CT --> BIN["qlib_bin<br/>日历 / 特征 / instruments"]
  end

  subgraph S["② 选股 · 两层过滤"]
    ALL["all.txt<br/>全市场标的"] --> BP["build_base_pool<br/>周一 · 主板∩非ST"]
    BP --> POOL["my_base_pool.txt<br/>静态资格池"]
    POOL --> FT["filter_by_trend<br/>每周 · 趋势条件"]
  end

  subgraph T["③ 滚动训练与预测 · 每周一个模型"]
    CYC["_run_week_cycle<br/>周滚动 · 80 日 valid"] --> LGB["LightGBM<br/>30+ 纯动量因子"]
    LGB --> SC["当日 score<br/>全池排序分"]
  end

  SIG[("lgb_trend_pred.pkl<br/>信号库 · 唯一事实源")]

  subgraph R["④ 风控与买入门 · 决定今天买不买"]
    GATE["大盘闸门<br/>HS300 vs MA20 · 滞回 1%"]
    BRK["模型熔断<br/>20 日滚动 · 6 日前瞻"]
    DOOR["六道买入门<br/>价格/量比/涨停/偏离/趋势"]
    POS["持仓规则<br/>到期/止损/止盈/趋势破坏"]
  end

  subgraph O["⑤ 交付"]
    CSV["trend_picks_*.csv<br/>带 actionable 标记"]
    MAIL["邮件报告<br/>推荐 + 明日操作指导"]
    PJ["positions json<br/>实盘持仓与已实现盈亏"]
  end

  subgraph B["⑥ 回测 · 离线消费信号库"]
    BT["backtest_trend<br/>面板预取 · 0.5 秒/日"]
    DEC["逐日决策<br/>T-1 信号 → T 收盘成交"]
    SUM["绩效摘要<br/>json + equity.png"]
    BM["gen_breaker_map<br/>逐日熔断触发表"]
  end

  BIN --> ALL
  BIN --> CYC
  FT --> CYC
  SC --> SIG
  SIG --> BRK
  SIG --> BM
  SIG --> BT
  BRK --> DOOR
  GATE --> DOOR
  DOOR --> CSV
  DOOR --> MAIL
  POS --> PJ
  BM --> BT
  BT --> DEC --> SUM
```

### 三个写入者

信号库 `lgb_trend_pred.pkl` 是全项目唯一被多方同时写的产物，动它之前先确认没有 predict 在跑：

| 写入者 | 方式 | 触发 |
|---|---|---|
| `roll_train`（全量） | **整文件覆盖** | 手动 `--mode roll`，2~3 小时 |
| `roll_train --append` | 增量 merge，`keep='last'` | 手动补信号；周一 22:00 流水线自动补最近 14 天 |
| `predict_day` → `append_signal_history` | 增量 merge + **原子写**（`.tmp` + `os.replace`） | 每个交易日每次训练后 |

读它的有四个：回测、熔断、IC 研究、`gen_breaker_map`。

## 2. 闸门关闭日的信号维护（最容易出事的地方）

熔断**只读**信号库。所以"库不更新"和"熔断永久不解除"是同一件事。

### 设计意图

```mermaid
flowchart LR
  A["闸门关闭<br/>不出推荐"] --> B["照常训练<br/>_run_week_cycle"]
  B --> C["写信号库<br/>append 原子写"]
  C --> D["熔断指标新鲜<br/>重开日判定可信"]
```

### 曾经的错误实现（2026-12-02 ~ 12-08）

```mermaid
flowchart LR
  A2["闸门关闭<br/>gate_precheck rc=10"] --> B2["写 done 标记<br/>exit 0 收工"]
  B2 --> C2["信号库冻结<br/>停在关闸日"]
  C2 --> D2["重开日误放行<br/>stale 仍 triggered=False"]
```

死锁从 Python 层搬到了 shell 层：`predict_day` 里"闸门关闭日照样写信号"的代码写得完全正确，但外层脚本在闸门预检阶段就 `exit 0`，**那段代码永远执行不到**。

为什么一直没暴露：8~11 月 plist 指向的还是 `run_daily_pipeline.sh`（不判闸门），信号库一直在长；12-02 换 plist 才引入这条路径，而 12-04 之后闸门一直开着。

### 当前实现（闸门关也每天照跑全量，2026-12-09）

`run_gate_pipeline.sh` 的 rc=10 分支**不再 `exit 0`**，只打一行日志，然后和开闸一样
往下调 `run_daily_pipeline.sh` 跑全量。真正的"关闸行为"全部收在 `predict_day` 内部：

```mermaid
flowchart LR
  A3["闸门关闭<br/>gate_precheck rc=10"] --> B3["照跑全量<br/>run_daily_pipeline.sh"]
  B3 --> C3["predict_day 闸门分支<br/>_cycle_and_signal_refresh"]
  C3 --> D3["训练+写信号库+算熔断"]
  D3 --> E3["build_daily_guidance<br/>buy_paused=True"]
  E3 --> F3["发状态邮件<br/>带 breaker_note"]
  F3 --> G3["不出推荐 / 不写 csv"]
```

三个写入者中的 `predict_day` 这条路，**每天**都会走到（`_cycle_and_signal_refresh` 内
训练 → `append_signal_history` → 算熔断，顺序固定），所以信号库不会再冻结。

**为什么否掉"每周补跑"**：曾用 `logs/.signal_refresh_week` 记 ISO 周，关闸期每周补跑一次
（`_run_week_cycle` 一次输出整周预测，缺口 ≤5 交易日 < stale 阈值 9，逻辑上够用）。
但它顺手把**邮件也一起省了** —— 关闸 + 本周已补过 → `exit 0` → `predict_day` 不跑 → 不发信。
而关闸期那封邮件是唯一信息出口（持仓怎么处理 / 熔断到哪步 / 大盘位置 / 止损止盈到期提醒），
11 月关闸期有 19 封。一周一封等于一周盲一半，所以改成每天照跑。
该机制已完全移除，仓库里搜不到 `signal_refresh_week` / `WEEK_FLAG` 残留。

**代价**：关闸期每天多约 9 分钟 bin 转换 + 一次训练。12-02 之前本来就是天天跑，耗时与磁盘都验证过。

### 已知缺口

> **⚠️ 关闸分支吞掉信号维护异常后，邮件里会静默丢掉模型状态行（2026-12-09 记录，未修）**
>
> `predict_day` 闸门分支里 `_cycle_and_signal_refresh(...)` 外面套了
> `except Exception` —— 这是对的（信号维护失败不能影响"暂停买入"这条主结论），
> 但失败时 `breaker_note=None`，`_send_trend_report_email` 就不会带上模型状态行，
> 而异常本身只 `print` 到日志，**邮件里看不到任何提示**。
>
> 后果：关闸期某天训练挂了，你收到的邮件看起来和平时一样，只是少了熔断那一行，
> 容易当成"模型状态没变化"。建议失败时把异常摘要塞进 `breaker_note`（如
> `"⚠️ 信号维护失败: XXX，熔断状态未知"`），让邮件自己说清楚。

### 另一处边界

`exit 3`（`cal_last != TODAY`，数据没推进 → 不写 done 标记、留给重试）现在只有一个成因。
非交易日在第 1 步 `is_trading_day` 就 `exit 0` 了，走不到 `exit 3` —— 原先"补跑日恰好是
非交易日导致那周信号库不长"的路径已随每周补跑机制一起消失。

## 3. 熔断触发表：回测与实盘同口径

`backtest_trend.py --model-breaker-map` 需要一张 `{日期: 是否触发}` 的表，
由 `scripts/gen_breaker_map.py` 预生成。

**为什么不在回测里直接算**：回测逐日重算熔断，每天要取 110 天特征窗口（222 天 = 222 次重查），
慢两个数量级；更关键的是**口径单一** —— 表按生产 `compute_model_breaker` 同一套规则生成，
回测只查表。若回测自己再实现一遍过滤门，一定会漂移，熔断测的就不再是生产逻辑。

**无前视的关键**：`close[t+lag]` 在 t 当天不存在。判定 asof 日状态时只允许用
`t <= asof - lag 个交易日` 的决策日，脚本按交易日历回退 lag 个位置后截断
（`cal_pos[i - lag]`），而不是取"最后一个非空值" —— 后者会偷偷用上未来价格。

```bash
PY=/Users/zhuhongduo/miniconda3/envs/qlib_env/bin/python

# 生成表
$PY -m qlib_project.scripts.gen_breaker_map --start 2026-01-05 --end 2026-12-03

# 回测带上熔断（--out-prefix 旁路输出，不覆盖生产基线）
$PY -m qlib_project.backtest.backtest_trend --start 2026-01-05 --end 2026-12-03 \
    --model-breaker-map data/models/trend/breaker_maps/brk_map_2026-01-05_2026-12-03.json \
    --out-prefix /tmp/bt_brk
```

`summary.json` 里 `model_breaker`（是否启用）和 `model_breaker_days`（实际因熔断放弃买入的
交易日数）两个字段用来判断熔断到底救了多少次。

**`breaker_days` 只在"闸门本来开着、熔断把它关掉"时才计数** —— 否则闸门关着时也会打上熔断标签，
日志会显得熔断天天在救场，掩盖"熔断与闸门高度共线"这个事实。

## 4. 改流水线时的检查清单

- [ ] 有没有在 `append_signal_history` **之前**插入提前 `return`？（熔断死锁）
- [ ] 有没有让闸门关闭日绕过信号维护？（Python 层和 shell 层都要看）
- [ ] 有没有让回测自己实现一套过滤门 / 熔断逻辑？（口径漂移）
- [ ] 闸门关闭日的行为是否仍然"不出推荐、不写 csv、但发指导邮件"？
- [ ] 关闸分支里被 `except` 吞掉的异常，会不会让邮件**静默**丢掉模型状态行？
- [ ] 新写的 launchd 脚本有没有 `export PATH="…:/usr/local/bin:…"`？（launchd 是精简 PATH，没有 docker）
- [ ] 改了规则参数有没有同时给出回测对比（收益/夏普/回撤/笔数）？

## 5. 死代码与待清理

| 项 | 状态 |
|---|---|
| `data/models/trend/lgb_trend_model.pkl`（727 KB） | 无任何代码引用，`constants.py` 只定义了目录；趋势模型不落固定文件 |
| `src/qlib_project/ic_eval.py`（61 行） | 无人调用，仅出现在 `egg-info/SOURCES.txt`。熔断表能生成之后，"IC 与实盘盈亏背离"可定期复核，值得接回而不是删 |
| `logs/` 无轮转 | 200 个文件 / 63 MB；`daily_data_update_*.log` 单个可达 12 MB（VWAP `table not found` 告警刷屏，文档已说明可忽略，却仍灌进日志）。**关闸期改成每天照跑后，日志增速回到 11 月水平，这条从"省钱项"变成"会持续失血"** —— 磁盘只剩约 6.7 GB 可用时尤其要盯 |
