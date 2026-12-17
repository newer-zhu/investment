# T01 遗留问题清单（后续修复）

> 来源：2026-12-17 T01 代码 review。必修 2 项已修复并回归测试覆盖（见 `handoffs/T01.md`）；
> 本文件只列**未修**项，按影响排序，均已实测确认仍然存在。
> 修复后请在本文件勾选并注明提交。

## 修复状态总览

| # | 问题 | 影响 | 状态 |
|---|---|---|---|
| 1 | 新股「前 5 日不设涨跌停」被套用到 2023-04 之前 | 漏标涨停 3,053 行 | ☐ 待修 |
| 2 | `allowed_train_dates("holdout")` 训练段 1.92 年 < `min_train_years: 3` | T04 建模陷阱 | ☐ 待修 |
| 3 | `list_days` 对 925 只老股语义为「自日历首日」 | 语义歧义 | ☐ 待修 |
| 4 | `quality_summary.json` 的 `amount_unit` 未随必修 1 更新 | 摘要字段陈旧 | ☐ 待修 |

---

## 1. [中] 新股「前 5 日不设涨跌停」被套用到 2023-04 全面注册制之前

**位置**：`src/rart_ml/data/tradability.py` — `no_limit = list_days <= int(c["new_listing_no_limit_days"])`

**问题**：`new_listing_no_limit_days=5` 对全期生效。但主板新股「上市前 5 个交易日不设涨跌幅限制」
是 2023-04-10 全面注册制才实施的；此前主板新股**首日**有 44% 有效申报价格范围，**次日起即恢复 10% 正常限制**。

**实测影响**（2016-08-09 ~ 2023-04-10 区间，上市第 2~6 日）：

| 指标 | 数值 |
|---|---|
| 样本行数（`list_days` 2~6） | 4,555 |
| 其中 `ret_adj` 落在 9.8%~11%（真实涨停） | 3,652 |
| 被正确标记 `is_limit_up` | 599 |
| **漏标涨停** | **3,053** |

**为什么当时判断为可延后**：`list_days ≤ 5` 的行永远进不了 `in_universe`（门槛 `min_list_days=250`），
漏标全部落在本来就被排除的行上，对 T01 交付的合格池无影响。

**何时必须修**：T05/T06 开始用 `is_limit_up` / `is_limit_down` 做**执行可行性**判定之前
（买入日涨停不可成交、卖出日跌停不可成交）。虽然新股不在池内，但同一套标志位会被复用到持仓标的，
届时口径不一致会直接污染成交假设。

**建议修法**：把 `new_listing_no_limit_days` 改为按日期分段，与现有 ST 制度切换同一模式：

```python
# configs/base.yaml universe 段新增
new_listing_no_limit_days_before: 1   # 2023-04-10 前：仅首日不设限（44% 有效申报范围）
new_listing_no_limit_days_after: 5    # 2023-04-10 起：前 5 个交易日不设限
new_listing_rule_change_date: "2023-04-10"
```

注意：首日 44% 规则下，`limit_excess_cap=0.01` 的上界（`limit_pct + 1%`）会把它当「无涨跌幅限制日」剔除，
与现有处理一致，无需额外改动；但**次日起的 10% 必须恢复判定**，这是当前漏标的根因。

**验收**：重跑上述区间，`list_days` 2~5 且 `ret_adj ∈ [9.8%, 11%]` 的行应全部标记 `is_limit_up`；
新增回归测试断言 2023-04-10 前后的行为差异。

---

## 2. [低] `allowed_train_dates("holdout")` 训练段不足 `min_train_years`

**位置**：`src/rart_ml/common/calendar.py::allowed_train_dates`

**问题**：返回 `2023-01-03 ~ 2024-12-03`，仅 **1.92 年**，与 CONTRACTS §5 `model.min_train_years: 3` 冲突。
docstring 写「是否拼接 dev 由建模方决定」，但函数签名只返回**单个闭区间**，
调用方（T04）很容易直接拿去用而踩坑。

**实测**：

```
allowed_train_dates('valid')   = 2016-08-09 ~ 2022-12-02   (6.31 年)  ✓
allowed_train_dates('holdout') = 2023-01-03 ~ 2024-12-03   (1.92 年)  ✗ < 3
```

**何时必须修**：T04 开工前。

**建议修法**（二选一）：
- 让函数返回**区间列表**（dev 段 + valid 段，跳过 purge/embargo 空隙），由建模方决定是否拼接；
- 或保留单区间语义，但在 `min_train_years` 不满足时**显式抛错/告警**，而不是静默返回短区间。

同时 `embargo_start` 字段目前计算了但没有任何调用方使用（`allowed_train_dates` 未读它），
需确认是预留接口还是死代码。

---

## 3. [低] `list_days` 对 925 只老股语义为「自日历首日」

**位置**：`src/rart_ml/data/bin_reader.py::load_main_board_instruments` → `universe.py::load_market_data`

**问题**：`all.txt` 的 `start` 对 2000 年前上市的标的被截断到日历首日 `2000-01-04`。
实测 **925 / 3,489** 只主板标的 `start == 2000-01-04`。
因此这些标的的 `list_days` 实际是「自 2000-01-04 起的交易日数」，**不是真实上市天数**。

**为什么当时判断为可延后**：正式样本自 2016-08-09 起，这些老股此时 `list_days` 已远超 250，
`min_list_days` 门槛判定不受影响。

**建议修法**：不改数据（`all.txt` 只读），在 CONTRACTS §3.1 给 `list_days` 补一句语义说明：
「对 2000-01-04 前上市的标的，为自日历首日起的交易日数，非真实上市天数」。
若 T02/T03 需要真实上市天数（例如「次新股」类特征），需另找数据源，不能用此列。

---

## 4. [低] `quality_summary.json` 的 `amount_unit` 未随必修 1 更新

**位置**：`src/rart_ml/data/quality.py` — `summary["units"]["amount_unit"] = "thousand_CNY_adjusted"`

**问题**：必修 1 已把 `amount_20d` 改为**真实成交额**（`amount/factor`，千元），
但 JSON 摘要里仍只有 `amount_unit: "thousand_CNY_adjusted"`（描述的是 bin 原始 `amount`），
没有字段描述 `amount_20d` 的口径。报告正文 §7 已写对，摘要与正文不一致。

**建议修法**：保留 `amount_unit` 描述原始 bin 字段，另加：

```python
"amount_20d_unit": "thousand_CNY_real",   # = amount / factor，跨标的可比
```
