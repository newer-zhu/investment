# T01 — 数据与 PIT

- 负责人：数据与 PIT 工程师
- 依赖：无
- 负责目录：`rart-ml/src/rart_ml/data/`、`rart-ml/src/rart_ml/common/`（路径/日历/IO 部分）、`rart-ml/tests/test_data_*.py`
- 产物目录：`rart-ml/artifacts/universe/`
- 必读：`docs/data_audit.md`、`CONTRACTS.md` §2/§3.1、`docs/failure_postmortem.md`

## 目标

把原始 qlib bin + ST 日历 + `stock_basic.csv` 加工成 **干净、PIT、无生存偏差** 的日度 universe 与可交易性表，并交付数据质量报告。

## 交付物

1. `src/rart_ml/common/paths.py`：统一路径常量（`RAW_DATA`、`ST_DATA`、`STOCK_BASIC`、`ARTIFACTS_ROOT`），不写死用户目录。
2. `src/rart_ml/common/calendar.py`：交易日历读取、`prev/next` 交易日、区间切分（dev/valid/holdout + purge/embargo）。
3. `src/rart_ml/data/tradability.py`：真实价、复权收益、停牌、涨跌停、一字板、上市天数、流动性分位。
4. `src/rart_ml/data/universe.py`：`build_daily_universe(start, end)`，输出 §3.1 表。
5. `src/rart_ml/data/quality.py`：数据质量检查与报告生成。
6. `artifacts/universe/daily_universe.parquet` + `manifest.json`。
7. `artifacts/universe/data_quality_report.md`（含按年 universe 规模、NaN/停牌率、涨跌停抽查、单位核对）。
8. 单元测试：`tests/test_tradability.py`、`tests/test_universe_pit.py`、`tests/test_no_lookahead_data.py`。

## 实现要求

- **只读市场数据**；禁止修改/覆盖 `investment-qlib/data/`。
- 代码格式：`SH600000` / `SZ000001`；从 `all.txt` 取 `start/end` 日期；主板前缀过滤（排除 300/301/688/689/BJ）。
- ST：读 `st_calendar.parquet`（`start_date <= date <= end_date`，名称含 ST/退 视为风险）；不得用当前 `stock_basic` 名称反推历史 ST。
- 停牌：`close` 为 NaN 或 `volume` 为 NaN/0；停牌日 `is_suspended=True`、`in_universe=False`。
- 涨跌停：用真实价 `real_close = close/factor` 和 `ret_real = (close_t/close_{t-1})*(factor_{t-1}/factor_t)-1`；主板 10%、ST 5%、上市前 5 日无涨跌幅；阈值留 0.2% 舍入余量；一字板用 `open≈high≈low≈close` 且涨幅>5% 辅助判定。
- 上市天数：用 `all.txt` 首日与交易日历计算；优先于 `stock_basic.list_date`（后者可能缺失/滞后）。
- 流动性：20 日均成交额（`amount` 原始单位先统一/或只用截面分位）；`adv_rank` 为截面分位；`in_universe` 要求 `adv_rank >= 0.40`（前 60%）。
- 价格：真实价 3–50 元（v1；4 万本金/8 只/整手约束）。
- 行业/簇：`cluster_id` 先用 `stock_basic.industry` 的稳定哈希/编号；19 只 2026 新股缺行业但会被上市≥250日过滤；在报告中标注“静态行业，非 PIT”。
- 日度 universe 必须随上市/退市/ST/停牌变化，不能是固定 2623 只；按年输出规模统计。
- 数据更新：`investment-qlib/src/qlib_project/scripts/run_daily_data_update.sh` 与 `update_st_calendar.py` 保留为数据运维入口；不要改其逻辑；若发现路径/依赖问题，写进交接 `PROPOSAL:`。

## 验收标准（Go/No-Go）

- 覆盖 `2016-08-09 ~ 2026-12-16`；日历连续；最后一日（2026-12-16）有数据。
- 按年 universe 规模合理（随上市/退市变化；2016 约 2000+，2026 约 2600 左右，具体以数据为准）。
- ST PIT 抽查 100% 一致（随机 200 个 stock-date，对照 `st_daily_snapshots` / `st_calendar`）。
- 涨跌停/一字板抽查：随机 200 个 stock-date 与真实价规则一致；无“复权价直接判涨跌停”的错误。
- 停牌日 `in_universe=False`；`real_close` 与 `close/factor` 一致。
- 内存峰值 <2GB；`daily_universe.parquet` <100MB；运行时间 <10 分钟（2016–2026）。
- 测试通过；`data_quality_report.md` 覆盖 `data_audit.md` §5 全部项。

## 非目标

- 不写特征/标签/模型/组合/回测代码。
- 不补外部数据（PIT 行业、daily_basic 为可选，先记录缺口）。
