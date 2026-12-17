"""
趋势跟踪策略：动量延续
与超跌反弹相反——追涨杀跌，买已经涨的赌继续涨
"""
from pathlib import Path
import pandas as pd
import numpy as np
import qlib
from qlib.config import REG_CN
from qlib.data.dataset import DatasetH
from qlib.contrib.model.gbdt import LGBModel
from qlib.data import D

from qlib_project.constants import (
    DATA_PATH, CONFIG_PATH, BASE_POOL, TREND_RULES, PROBE_CODES,
    TREND_MODEL_DIR, TREND_SIGNAL_FILE, TREND_PREDICTIONS_DIR,
)
from qlib_project.utils.util import load_stock_pool, send_email, load_config_from_ini
from qlib_project.utils.secrets import get_secret
from qlib_project.utils.email_report_utils import generate_trend_report_html
from qlib_project.select.select_trend import filter_by_trend, get_mainboard_universe

TREND_MODEL_DIR.mkdir(parents=True, exist_ok=True)

_qlib_initialized = False


def _ensure_qlib_init(data_path=None):
    global _qlib_initialized
    if not _qlib_initialized:
        qlib.init(provider_uri=data_path or DATA_PATH, region=REG_CN)
        _qlib_initialized = True


def _limit_up_threshold(code: str) -> float:
    """按板块返回涨停涨幅阈值(留少量舍入余量)"""
    c = code.upper()
    # 创业板 / 科创板: 20%
    if c.startswith(("SZ300", "SZ301", "SH688", "SH689")):
        return 0.198
    # 北交所: 30%
    if c.startswith(("BJ4", "BJ8", "BJ9")):
        return 0.298
    # 主板(60/00/001/002/003): 10%
    return 0.098


def _features_single_day(codes, fields, trade_date, names):
    """安全取单日行情: 处理 D.features 的 MultiIndex (instrument, datetime),
    返回以 instrument 为索引、列名为 names 的 DataFrame。与 backtest_trend 同款。

    注意: 必须按 fields 传入顺序重命名列 —— D.features 返回的列即 fields 顺序,
    而 columns.difference() 会返回排序后的列, 若按其 zip 重命名会错位(历史 bug)。
    """
    if not codes:
        return pd.DataFrame(columns=names)
    df = D.features(codes, fields, start_time=trade_date, end_time=trade_date)
    if df is None or df.empty:
        return pd.DataFrame(columns=names)
    df = df.reset_index()
    df["instrument"] = df["instrument"].astype(str).str.upper()
    # D.features 列顺序 == fields 顺序: 去掉前两个索引列后按原序重命名
    field_cols = list(df.columns)[2:len(names) + 2]
    df = df.rename(columns=dict(zip(field_cols, names)))
    return df.set_index("instrument")[names]


def apply_trend_buy_filter(scores, asof_date, topk=2, min_price=1.0, vol_ratio_max=1.5,
                           max_bias_20d=None, max_cum5=None):
    """回测/实盘共用的趋势买入过滤 (单一事实来源, 与 backtest_trend 的买入门完全一致)。

    各道门的启停由 TREND_RULES["buy_gates"] 控制 (2026-12-16 起只留涨停门 + bias_20d 上界)。
    scores: 当日信号 (Series 或含 'score' 列的 DataFrame), index 为 instrument。
    asof_date: 决策基准日 (用该日收盘价做过滤, 无前视)。
    max_bias_20d: 买入端 bias_20d 上界, 超过则剔除(None = 不限)。用于砍掉"涨太多才追"的票。
    max_cum5: 买入端"近5日累计涨幅"上界, 超过则剔除(None = 不限, 默认关闭)。
              默认关闭是实测结论而非遗漏: 该子集 5 日收益仍为正期望(+2.1~2.3%),
              硬拦等于砍掉正期望交易, 且组合回测会变差(见 constants 注释)。
    返回: (topk_result, n_candidates)。
      - topk_result: 已按 score 降序截取 topk 的 DataFrame, 含
        score/bias_5d/bias_20d/close_price/vol_ratio/ret_real
      - n_candidates: 通过质量门(价格/量比/涨停剔除)的候选数
    """
    # 兼容 MultiIndex (datetime, instrument): 取 instrument 层作为股票代码索引
    if isinstance(scores.index, pd.MultiIndex):
        scores = scores.copy()
        scores.index = scores.index.get_level_values(-1)
    instruments = list(scores.index)
    # cum5 只在开关打开时才查: 默认关闭时取数字段与旧版完全一致, 生产路径零额外开销
    fields = [
        "$close / Mean($close, 5) - 1",
        "$close / Mean($close, 20) - 1",
        "$close",
        "$amount / Mean($amount, 5)",
        "($close / Ref($close, 1)) * (Ref($factor, 1) / $factor) - 1",
    ]
    names = ["bias_5d", "bias_20d", "close_price", "vol_ratio", "ret_real"]
    if max_cum5 is not None:
        fields.append("$close / Ref($close, 5) - 1")
        names.append("cum5")
    feats = _features_single_day(instruments, fields, asof_date, names)
    if feats.empty:
        return pd.DataFrame(columns=["score"] + names), 0
    sc = scores["score"] if isinstance(scores, pd.DataFrame) else scores.rename("score")
    combined = pd.DataFrame({"score": sc}).join(feats, how="inner")
    if combined.empty:
        return combined, 0
    return _apply_filter_rules(combined, topk=topk, min_price=min_price,
                               vol_ratio_max=vol_ratio_max,
                               max_bias_20d=max_bias_20d, max_cum5=max_cum5)


def _get_buy_gates(gates=None):
    """买入门开关: 默认取 TREND_RULES["buy_gates"], 传 gates 可覆盖 (实验用)。"""
    g = {k: True for k in ("price", "vol_ratio", "limit_up", "bias_20d", "bias_5d", "ret_up")}
    g.update(TREND_RULES.get("buy_gates") or {})
    if gates:
        g.update(gates)
    return g


def _apply_filter_rules(combined, topk=2, min_price=1.0, vol_ratio_max=1.5,
                        max_bias_20d=None, max_cum5=None, gates=None):
    """买入门纯函数（已 join 好score与特征），实盘过滤 / 回测 / 熔断共用。

    抽出来的原因是 model_breaker 需要复用同一套门来复现"实际会买什么票"，
    若各写一份必然会漂移 —— 熔断测的就不是生产逻辑了。
    combined 必须含列: score/bias_5d/bias_20d/close_price/vol_ratio/ret_real
    (max_cum5 开启时还需 cum5)。
    gates: 各道门的开关, 默认 TREND_RULES["buy_gates"]。2026-12-16 起默认只留
           limit_up + bias_20d 两道 (依据见 constants 注释与 readme "过滤门重设")。
    返回: (safe_topk, n_candidates)
    """
    gates = _get_buy_gates(gates)

    # --- 质量门: 价格下限 / 量比 / 剔除当日涨停(买不进), 均受 buy_gates 开关控制 ---
    keep = pd.Series(True, index=combined.index)
    if gates["price"]:
        keep &= combined["close_price"] > min_price
    if gates["vol_ratio"]:
        keep &= combined["vol_ratio"] < vol_ratio_max
    if gates["limit_up"]:
        lim = combined.index.map(_limit_up_threshold)
        lim = pd.Series(lim.values, index=combined.index)
        keep &= combined["ret_real"] < (lim - 0.002)
    candidates = combined[keep].copy()
    if candidates.empty:
        return candidates, 0

    # --- 偏离度上界: bias_20d 过高 = 已涨过头才追, 直接剔除(不参与后续排序) ---
    # 注意放在 n_candidates 统计之后: 候选数仍反映"质量门通过数", 便于观察上界吃掉多少票。
    if gates["bias_20d"] and max_bias_20d is not None:
        candidates = candidates[candidates["bias_20d"] <= max_bias_20d].copy()

    # --- 近5日累计涨幅上界 (实验开关, 默认关闭): 拦"急涨后接力"的票 ---
    # 放在趋势门之前: 若先过趋势门, 被砍的恰好是高 bias_5d 的那批, 会低估门槛影响。
    if max_cum5 is not None:
        candidates = candidates[candidates["cum5"] <= max_cum5].copy()
        if candidates.empty:
            return candidates, 0

    # --- 趋势门: 5日乖离顶部分位 + 决策日仍收涨(动量未断) ---
    n_candidates = len(candidates)   # 口径同旧版: 趋势门之前的候选数
    if gates["bias_5d"]:
        top_q = candidates["bias_5d"].quantile(0.70)
        candidates = candidates[candidates["bias_5d"] > max(top_q, 0.02)]
    if gates["ret_up"]:
        candidates = candidates[candidates["ret_real"] > 0]

    safe = candidates
    ranked = safe["score"].dropna().sort_values(ascending=False)
    return safe.loc[ranked.head(topk).index], n_candidates


# ================== 纯动量 Feature Handler ==================
# 不再继承 Alpha158（含大量均值回归因子如 RSV/RANK/RSI/SUMP）,
# 改为直接继承 DataHandlerLP，只使用动量/趋势类因子。
from qlib.data.dataset.handler import DataHandlerLP
from qlib.data.dataset.processor import Processor
from qlib.utils import get_callable_kwargs
from qlib.data.dataset import processor as processor_module
from inspect import getfullargspec

_DEFAULT_TREND_LEARN_PROCESSORS = [
    {"class": "DropnaLabel"},
    {"class": "CSZScoreNorm", "kwargs": {"fields_group": "label"}},
]

# 经典动量突破因子（纯动量，无均值回归）
_TREND_MOMENTUM_FIELDS = [
    # --- 1. 价格动量 (ROC) ---
    "$close / Ref($close, 5) - 1",
    "$close / Ref($close, 10) - 1",
    "$close / Ref($close, 20) - 1",
    "$close / Ref($close, 30) - 1",
    "$close / Ref($close, 60) - 1",
    # --- 2. 均线多头排列度 ---
    "Mean($close, 5) / Mean($close, 10) - 1",
    "Mean($close, 5) / Mean($close, 20) - 1",
    "Mean($close, 10) / Mean($close, 20) - 1",
    "Mean($close, 10) / Mean($close, 30) - 1",
    "Mean($close, 20) / Mean($close, 60) - 1",
    # --- 3. 趋势强度 (斜率 & R²) ---
    "Slope($close, 10) / $close",
    "Slope($close, 20) / $close",
    "Rsquare($close, 10)",
    "Rsquare($close, 20)",
    # --- 4. 波动率 ---
    "Std($close, 5) / $close",
    "Std($close, 10) / $close",
    "Std($close, 20) / $close",
    # --- 5. 量能趋势 ---
    "$volume / Mean($volume, 5)",
    "$volume / Mean($volume, 10)",
    "$volume / Mean($volume, 20)",
    # --- 6. 量价配合 ---
    "Corr($close, Log($volume+1), 10)",
    "Corr($close, Log($volume+1), 20)",
    # --- 7. 趋势一致性 (涨跌天数差) ---
    "Mean($close > Ref($close, 1), 5)",
    "Mean($close > Ref($close, 1), 10)",
    "Mean($close > Ref($close, 1), 20)",
    "Mean($close > Ref($close, 1), 5) - Mean($close < Ref($close, 1), 5)",
    "Mean($close > Ref($close, 1), 10) - Mean($close < Ref($close, 1), 10)",
    # --- 8. 动量突破 (距N日高点的距离) ---
    "$close / Max($high, 10) - 1",
    "$close / Max($high, 20) - 1",
    "$close / Max($high, 60) - 1",
    # --- 9. 动量加速度 ---
    # ⚠ 2026-12-17 修正前视泄漏: 原式是 "(Ref($close,-5)-Ref($close,-10))/Ref($close,-10)"
    #   与 "-10/-20" 版 —— qlib 的 Ref 负偏移 = 未来价, 这两列实际是"未来 5→10 / 10→20
    #   日收益"(直接泄露标签窗口之后的价格), 且预测日(特征最后一天)对全体股票 100% NaN。
    #   它俩常年占模型 gain 的 80%+ (Column_30/31), 是 2025-2026H1 "高 IC" 的唯一来源;
    #   去掉后模型在 2025/2026 各锚点的 valid R² 都≈0 (详见 readme "前视泄漏")。
    #   改为只用历史数据的真加速度: 近 5 日涨幅 − 前 5 日涨幅(ROC5_t − ROC5_{t-5})。
    "($close / Ref($close, 5) - 1) - (Ref($close, 5) / Ref($close, 10) - 1)",
    "($close / Ref($close, 10) - 1) - (Ref($close, 10) / Ref($close, 20) - 1)",
    # --- 10. 上影线 & 实体比例 (趋势质量) ---
    "($high - $close) / $close",
    "($close - $open) / ($high - $low + 1e-12)",
    # --- 11. K线形态 ---
    "($close - $open) / $open",
    "($high - $low) / $open",
    "($high - Greater($open, $close)) / $open",
    "(Less($open, $close) - $low) / $open",
    # --- 12. 原始价格 (5日窗口, 归一化) ---
    "$open / $close",
    "$high / $close",
    "$low / $close",
    "Ref($open, 1) / $close",
    "Ref($high, 1) / $close",
    "Ref($low, 1) / $close",
    "Ref($open, 2) / $close",
    "Ref($high, 2) / $close",
    "Ref($low, 2) / $close",
    # --- 13. 原始成交量 ---
    "Ref($volume, 1) / ($volume + 1e-12)",
    "Ref($volume, 2) / ($volume + 1e-12)",
    "Ref($volume, 3) / ($volume + 1e-12)",
]

_TREND_MOMENTUM_NAMES = [
    # 1. ROC
    "ROC5", "ROC10", "ROC20", "ROC30", "ROC60",
    # 2. MA crossover
    "MA5_10", "MA5_20", "MA10_20", "MA10_30", "MA20_60",
    # 3. Slope & R²
    "SLOPE10", "SLOPE20", "RSQR10", "RSQR20",
    # 4. Volatility
    "STD5", "STD10", "STD20",
    # 5. Volume trend
    "VOL_RATIO5", "VOL_RATIO10", "VOL_RATIO20",
    # 6. Price-Volume correlation
    "CORR10", "CORR20",
    # 7. Trend consistency
    "UP_PCT5", "UP_PCT10", "UP_PCT20", "UP_DN_DIFF5", "UP_DN_DIFF10",
    # 8. Breakout
    "NEAR_HIGH10", "NEAR_HIGH20", "NEAR_HIGH60",
    # 9. Acceleration
    "ROC_ACCEL5", "ROC_ACCEL10",
    # 10. Candle quality
    "UPPER_SHADOW", "BODY_RATIO",
    # 11. Kbar
    "RET_1D", "RANGE_1D", "KUP", "KLOW",
    # 12. Raw price
    "OPEN0", "HIGH0", "LOW0", "OPEN1", "HIGH1", "LOW1", "OPEN2", "HIGH2", "LOW2",
    # 13. Raw volume
    "VOL1", "VOL2", "VOL3",
]


def _check_transform_proc(proc_l, fit_start_time, fit_end_time):
    """与 Alpha158 相同的 processor 预处理逻辑"""
    new_l = []
    for p in proc_l:
        if not isinstance(p, Processor):
            klass, pkwargs = get_callable_kwargs(p, processor_module)
            args = getfullargspec(klass).args
            if "fit_start_time" in args and "fit_end_time" in args:
                if fit_start_time is not None and fit_end_time is not None:
                    pkwargs.update({"fit_start_time": fit_start_time, "fit_end_time": fit_end_time})
            proc_config = {"class": klass.__name__, "kwargs": pkwargs}
            if isinstance(p, dict) and "module_path" in p:
                proc_config["module_path"] = p["module_path"]
            new_l.append(proc_config)
        else:
            new_l.append(p)
    return new_l


class MomentumTrendHandler(DataHandlerLP):
    """纯动量 Feature Handler，不含任何均值回归因子。

    与 Alpha158 的区别：
    - 去掉 RSV/RANK/SUMP/SUMN/SUMD (RSI 类均值回归)
    - 去掉 QTLU/QTLD/MAX/MIN (支撑阻力)
    - 去掉 RESI (残差回归)
    - 去掉 IMAX/IMIN/IMXD (Aroon 反转)
    - 增加动量突破、加速度、均线多头排列等纯趋势因子
    """

    def __init__(
        self,
        instruments="csi500",
        start_time=None,
        end_time=None,
        freq="day",
        infer_processors=None,
        learn_processors=None,
        fit_start_time=None,
        fit_end_time=None,
        process_type=DataHandlerLP.PTYPE_A,
        filter_pipe=None,
        inst_processors=None,
        label_expr=None,
        label_name=None,
        **kwargs,
    ):
        if infer_processors is None:
            infer_processors = []
        if learn_processors is None:
            learn_processors = _DEFAULT_TREND_LEARN_PROCESSORS

        infer_processors = _check_transform_proc(infer_processors, fit_start_time, fit_end_time)
        learn_processors = _check_transform_proc(learn_processors, fit_start_time, fit_end_time)

        data_loader = {
            "class": "QlibDataLoader",
            "kwargs": {
                "config": {
                    "feature": (_TREND_MOMENTUM_FIELDS, _TREND_MOMENTUM_NAMES),
                    "label": (
                        kwargs.pop("label", [label_expr]),
                        kwargs.pop("label_name", [label_name or "LABEL_TREND"]),
                    ),
                },
                "filter_pipe": filter_pipe,
                "freq": freq,
                "inst_processors": inst_processors,
            },
        }
        super().__init__(
            instruments=instruments,
            start_time=start_time,
            end_time=end_time,
            data_loader=data_loader,
            infer_processors=infer_processors,
            learn_processors=learn_processors,
            process_type=process_type,
            **kwargs,
        )


def get_trend_handler(hold_days=5, refined_fields=None, refined_names=None):
    """创建趋势策略 Handler。feat_conf 用于精炼特征回传。"""
    label_expr = f"Ref($open, -{hold_days+1}) / Ref($open, -1) - 1"

    class TrendHandler(MomentumTrendHandler):
        def __init__(self, *args, **kwargs):
            super().__init__(*args, label_expr=label_expr, label_name="LABEL_TREND", **kwargs)

        def get_feature_config(self):
            if refined_fields and refined_names:
                return refined_fields, refined_names
            return _TREND_MOMENTUM_FIELDS, _TREND_MOMENTUM_NAMES

    return TrendHandler


# ================== 模型参数 ==================
def get_trend_model_params(feature_names=None):
    params = {
        "objective": "regression",
        "metric": "rmse",
        "n_jobs": -1,
        "verbosity": -1,
        "early_stopping_rounds": 50,
        "n_estimators": 500,
        "learning_rate": 0.03,
        "max_depth": 4,
        "num_leaves": 15,
        "lambda_l1": 0.5,
        "lambda_l2": 0.5,
        "bagging_fraction": 0.8,
        "feature_fraction": 0.8,
        "min_data_in_leaf": 20,
    }
    return params


# ================== 信号 IC ==================
def signal_ic(score, label) -> pd.DataFrame:
    df = pd.concat([score.rename("score"), label.rename("label")], axis=1).dropna()
    if df.empty:
        return pd.DataFrame({"ic": [], "rank_ic": []})
    if isinstance(df.index, pd.MultiIndex):
        group = df.groupby(level=0)
    elif "datetime" in df.columns:
        group = df.groupby("datetime")
    else:
        return pd.DataFrame({"ic": [df["score"].corr(df["label"])],
                             "rank_ic": [df["score"].rank().corr(df["label"].rank())]})
    ic_list, rk_list = [], []
    for _, sub in group:
        if len(sub) < 2:
            ic_list.append(np.nan); rk_list.append(np.nan)
        else:
            ic_list.append(sub["score"].corr(sub["label"]))
            rk_list.append(sub["score"].rank().corr(sub["label"].rank()))
    return pd.DataFrame({"ic": ic_list, "rank_ic": rk_list})


# ================== 单周滚动周期 (roll 与 predict 共用) ==================
def _run_week_cycle(base_pool, ws, we, test_end, hold_days, cal):
    """单周完整流程: 每周重新趋势选股 + 滚动训练当周模型 + 预测当周, 无前视。

    roll 回测与 predict 实盘都调用它, 保证信号来源与池子刷新逻辑完全一致。
    ws/we: 与 roll 相同的周窗口边界 (周一 与 下周一前一天/回测结束日)。
    test_end: 测试段截断日 (与 roll 的 min(cal[we_idx], test_end) 一致)。
    返回 dict (ws/we/cycle_pool/as_of_date/segments/pred); 无有效窗口时返回 None。
    """
    ws_idx = np.searchsorted(cal, ws)
    we_idx = min(np.searchsorted(cal, we), len(cal) - 1)   # 日期可能超出数据末尾, 钳制防越界
    if ws_idx >= len(cal):
        return None
    aws = cal[ws_idx]
    awe = min(cal[we_idx], pd.Timestamp(test_end))
    if aws > awe:
        return None

    ws_str = aws.strftime('%Y-%m-%d')
    we_str = awe.strftime('%Y-%m-%d')

    valid_end_idx = ws_idx - (hold_days + 2)
    valid_start_idx = valid_end_idx - 80
    train_end_idx = valid_start_idx - (hold_days + 2)
    if train_end_idx < 0:
        return None

    # ---- 每周重新选股 (实盘无前视) ----
    # 用"本周开始前最近交易日"作筛选基准, 再结合滚动训练段(也都在本周之前)训练模型。
    as_of_idx = max(ws_idx - 1, 0)
    as_of_date = cal[as_of_idx]
    cycle_pool = filter_by_trend(base_pool, as_of_date=as_of_date)
    if not cycle_pool:
        cycle_pool = base_pool   # 筛选异常/为空时兜底

    segments = {
        "train": ("2021-01-01", cal[train_end_idx].strftime('%Y-%m-%d')),
        "valid": (cal[valid_start_idx].strftime('%Y-%m-%d'),
                  cal[valid_end_idx].strftime('%Y-%m-%d')),
        "test": (ws_str, we_str),
    }

    handler_cls = get_trend_handler(hold_days)
    handler = handler_cls(instruments=cycle_pool,
                          start_time="2021-01-01",
                          end_time=segments["test"][1])  # 必须覆盖到 test 段
    ds = DatasetH(handler=handler, segments=segments)
    model = LGBModel(**get_trend_model_params())
    model.fit(ds)

    pred = model.predict(ds, segment="test")
    if isinstance(pred, pd.Series):
        pred = pred.to_frame("score")
    return {
        "ws": ws_str, "we": we_str,
        "cycle_pool": cycle_pool,
        "as_of_date": as_of_date,
        "segments": segments,
        "pred": pred,
    }


# ================== 滚动训练 ==================
def roll_train(test_start, test_end, stock_pool_path, data_path, hold_days=5, append=False):
    """滚动训练并写信号文件。

    append=True (增量补信号): 只训练 [test_start, test_end] 内的周次, 结果 merge 进已有
    TREND_SIGNAL_FILE —— 重叠日期用**本次新算的**覆盖(同一周重训结果应一致, 换成新算的更保险),
    窗口之外的历史信号原样保留。全量模式仍是整文件覆盖。
    """
    print(f"\n{'='*60}")
    print(f"📈 趋势滚动训练{' (增量)' if append else ''}: {test_start} → {test_end}")
    print(f"{'='*60}")
    _ensure_qlib_init(data_path)

    cal = D.calendar(start_time="2021-01-01", end_time="2027-12-31")
    test_start_dt = pd.Timestamp(test_start)
    test_end_dt = pd.Timestamp(test_end)

    # 增量模式把起点回退到所在周的周一: date_range(freq='W-MON') 从起点之后第一个周一起,
    # 若起点是周中(如 10-29), 那一周的信号会被整段漏掉。
    if append:
        test_start_dt = test_start_dt - pd.Timedelta(days=test_start_dt.weekday())

    week_starts = pd.date_range(start=test_start_dt, end=test_end_dt, freq="W-MON")
    if len(week_starts) == 0:
        week_starts = [test_start_dt]

    all_predictions = []
    # 候选池: 优先用传入的基础池(仅主板/行业过滤, 无动态量价过滤), 否则退回全主板。
    # 每个周期在此候选内按"该周期开始时点"的行情重新做趋势筛选 → 模拟实盘每周刷新股票池。
    if stock_pool_path and Path(stock_pool_path).exists():
        base_pool = load_stock_pool(stock_pool_path)
        print(f"  📦 候选基础池: {len(base_pool)} 只 (来自 {Path(stock_pool_path).name})")
    else:
        base_pool = get_mainboard_universe(
            cal[0].strftime('%Y-%m-%d'), cal[-1].strftime('%Y-%m-%d'))
        print(f"  📦 候选基础池: {len(base_pool)} 只 (全主板; 基础池文件缺失 → 仅选股候选)")

    for i, ws in enumerate(week_starts):
        if i + 1 < len(week_starts):
            we = week_starts[i + 1] - pd.Timedelta(days=1)
        else:
            we = test_end_dt

        cycle = _run_week_cycle(base_pool, ws, we, test_end_dt, hold_days, cal)
        if cycle is None:
            continue
        print(f"  [{i+1}/{len(week_starts)}] {cycle['ws']}~{cycle['we']}: "
              f"趋势池 {len(cycle['cycle_pool'])} 只 "
              f"(基准 {pd.Timestamp(cycle['as_of_date']).date()})")
        all_predictions.append(cycle["pred"])
        print(f"       {cycle['ws']}~{cycle['we']}: {len(cycle['pred'])} 条信号")

    if not all_predictions:
        print("❌ 本次窗口无有效训练/预测结果 (数据不足), 信号文件保持不变")
        return None

    final_pred = pd.concat(all_predictions)
    final_pred = final_pred[~final_pred.index.duplicated(keep='first')].sort_index()

    if append and TREND_SIGNAL_FILE.exists():
        try:
            old = pd.read_pickle(TREND_SIGNAL_FILE)
            if isinstance(old, pd.Series):
                old = old.to_frame("score")
            _old_n = len(old)
            _old_range = (str(old.index.get_level_values("datetime").min())[:10],
                          str(old.index.get_level_values("datetime").max())[:10])
            # 重叠日期以本次新算的为准 (keep='last'), 窗口外历史原样保留
            merged = pd.concat([old, final_pred])
            merged = merged[~merged.index.duplicated(keep='last')].sort_index()
            _new_n = len(final_pred)
            _covered = _old_n + _new_n - len(merged)
            print(f"\n🔀 增量合并: 原有 {_old_n} 条 ({_old_range[0]}~{_old_range[1]}) "
                  f"+ 本次 {_new_n} 条 → {len(merged)} 条 "
                  f"(新增 {len(merged) - _old_n}, 覆盖 {_covered})")
            final_pred = merged
        except Exception as e:
            print(f"⚠️ 读取已有信号失败 ({e}), 退化为整文件覆盖")
    elif append:
        print(f"ℹ️ {TREND_SIGNAL_FILE} 不存在 → 本次按全量写入")

    final_pred.to_pickle(str(TREND_SIGNAL_FILE))
    _rng = (str(final_pred.index.get_level_values("datetime").min())[:10],
            str(final_pred.index.get_level_values("datetime").max())[:10])
    print(f"\n✅ 趋势滚动训练完成: {len(final_pred)} 条 ({_rng[0]}~{_rng[1]}) → {TREND_SIGNAL_FILE}")
    return final_pred


# ================== 邮件发送 ==================
def _send_trend_report_email(pick_date, result, n_candidates, guidance, breaker_note=None):
    """发送趋势策略邮件报告 (含明日操作指导)。result 可为 None (仅指导邮件)。"""
    try:
        print(f"🔍 配置文件路径: {CONFIG_PATH}")
        _email_cfg = load_config_from_ini("email", str(CONFIG_PATH))
        TO_EMAILS = [e.strip() for e in _email_cfg.get("to_emails", "").split(",") if e.strip()] or [_email_cfg.get("to_email", "")]
        FROM_EMAIL = _email_cfg.get("from_email", "")
        # 密码优先取 env/.env/config.ini[secrets], 兼容旧的 [email]from_password
        FROM_PASSWORD = get_secret("SMTP_PASSWORD") or _email_cfg.get("from_password", "")
        SMTP_SERVER = _email_cfg.get("smtp_server", "smtp.qq.com")
        SMTP_PORT = int(_email_cfg.get("smtp_port", "587"))

        print(f"📧 邮件配置 - 发件人: {FROM_EMAIL}")
        print(f"📧 邮件配置 - 收件人: {TO_EMAILS}")

        html_body = generate_trend_report_html(pick_date, result, n_candidates, guidance,
                                               breaker_note=breaker_note)
        subject = f"📈 趋势跟踪策略报告 - {pick_date}"

        for to_email in TO_EMAILS:
            send_email(
                subject=subject,
                body=html_body,
                to_email=to_email,
                from_email=FROM_EMAIL,
                from_password=FROM_PASSWORD,
                smtp_server=SMTP_SERVER,
                smtp_port=SMTP_PORT,
                content_type="html"
            )
        print("📧 邮件报告已发送成功！")
    except Exception as e:
        print(f"❌ 邮件发送失败: {e}")


# ================== 实盘单日预测 ==================
def append_signal_history(pred, signal_file=None):
    """把当周信号增量并入信号库 TREND_SIGNAL_FILE。

    为什么需要: predict_day 的 _run_week_cycle 每次现算当周信号但不落盘, 导致
    信号库只在有人手动跑 roll_train 时才增长 —— 闸门连关数周(如 2026-08-27~12-03)
    后信号库就停在旧日期, 模型失效熔断/IC 研究都会拿到过期数据。

    去重与 roll_train 一致: 重叠日期以本次新算的为准(keep='last'), 窗口外原样保留。
    原子写: 先写 .tmp 再 os.replace, 避免中断时留下半截 pkl。
    """
    import os

    target = Path(signal_file) if signal_file else TREND_SIGNAL_FILE
    if pred is None or len(pred) == 0:
        return 0
    new = pred.to_frame("score") if isinstance(pred, pd.Series) else pred.copy()
    new.index.names = ["datetime", "instrument"]
    old = pd.DataFrame()
    if target.exists():
        try:
            old = pd.read_pickle(target)
            if isinstance(old, pd.Series):
                old = old.to_frame("score")
            old.index.names = ["datetime", "instrument"]
        except Exception as e:
            print(f"⚠️ 旧信号文件读取失败({e}), 本次跳过增量写入以保护原文件")
            return 0
    before = len(old)
    merged = pd.concat([old, new]) if len(old) else new
    merged = merged[~merged.index.duplicated(keep="last")].sort_index()
    tmp = target.with_suffix(".pkl.tmp")
    merged.to_pickle(str(tmp))
    os.replace(tmp, target)
    added = len(merged) - before
    print(f"💾 信号库增量更新: {before} → {len(merged)} 条 (新增/覆盖 {added:+d})")
    return added


def _cycle_and_signal_refresh(base_pool, asof_date, hold_days, topk, cal):
    """训练本周模型 → 增量写入信号库 → 评估熔断。三步顺序不可调换。

    定位"权威信号"所在周 (与 roll 一致): roll 的周测试段为 [周一, 下周一],
    周一那天的信号由"上一周模型"产出(dedup keep='first'), 其余日期由"本周模型"产出。
    这里复现同样的周归属, 保证 predict 与 roll 信号同源。

    为什么顺序固定: 熔断只读信号库。若在写入信号库之前就因 block 提前返回, 信号库
    停止增长, 指标永远停在旧值 —— "指标恢复后自动解除"就永远不可能发生(死锁)。
    闸门关闭日也必须走到这里: 否则信号库冻结在关闸日, 重开那天的熔断读到的是陈旧值
    (缺口短时为正的 +1.59%)或直接"无法判定"(缺口长时) —— 两条路都是 triggered=False,
    等于**误放行**, 而 12-04 的真实值是 -3.18%。误放行比误拦截危险得多。

    返回 (cycle, breaker_note, brk); cycle=None 表示当周无有效训练窗口。
    """
    monday_of = asof_date - pd.Timedelta(days=asof_date.weekday())
    anchor = monday_of - pd.Timedelta(days=7) if asof_date == monday_of else monday_of
    next_monday = anchor + pd.Timedelta(days=7)

    cycle = _run_week_cycle(
        base_pool, anchor, next_monday - pd.Timedelta(days=1),
        test_end=next_monday, hold_days=hold_days, cal=cal,
    )
    if cycle is None:
        return None, None, None

    # 增量补信号库: 熔断与 IC 研究都依赖它, 不能只在手动 roll_train 时才长
    append_signal_history(cycle["pred"])

    bmode = str(TREND_RULES.get("model_breaker_mode", "warn")).lower()
    if bmode == "off":
        return cycle, "模型状态监控已关闭 (model_breaker_mode=off)", None

    from qlib_project.strategy.model_breaker import (
        compute_model_breaker, format_breaker_line)
    brk = compute_model_breaker(asof_date, topk=topk)
    note = format_breaker_line(brk)
    print("\n" + note)
    return cycle, note, brk


def predict_day(date_str, stock_pool_path, data_path, hold_days=None, topk=None,
                use_market_filter=None, min_price=None, vol_ratio_max=None):
    """实盘单日推荐: 与 roll 回测同一逻辑 (当周重训 + 每周重筛池 + 回测同款过滤)。

    输出 = backtest_trend 在对应执行日看到的买入候选:
      - 用"目标日期权威信号所在周"的模型(训练数据只到本周之前, 无前视)
      - 股票池 = 基础池 + 本周开始时点 filter_by_trend
      - 过滤 = apply_trend_buy_filter (与回测买入门完全一致)
      - 大盘<MA20 且 use_market_filter=True → **暂停买入**(不出推荐/不写 csv), 与回测一致

    参数默认全部取自 constants.TREND_RULES (单一事实源), 避免回测与实盘参数漂移。
    """
    hold_days = TREND_RULES["hold_days"] if hold_days is None else hold_days
    topk = TREND_RULES["topk"] if topk is None else topk
    use_market_filter = (TREND_RULES["use_market_filter"]
                         if use_market_filter is None else use_market_filter)
    min_price = TREND_RULES["min_price"] if min_price is None else min_price
    vol_ratio_max = TREND_RULES["vol_ratio_max"] if vol_ratio_max is None else vol_ratio_max

    _ensure_qlib_init(data_path)

    cal = D.calendar(start_time="2021-01-01", end_time="2027-12-31")
    target = pd.Timestamp(date_str)

    # 基础候选池: 与 roll 相同口径 (仅选股候选, 训练/预测范围见下方"当周趋势池")
    if stock_pool_path and Path(stock_pool_path).exists():
        base_pool = load_stock_pool(stock_pool_path)
        print(f"  📦 候选基础池: {len(base_pool)} 只 (来自 {Path(stock_pool_path).name})")
    else:
        base_pool = get_mainboard_universe(
            cal[0].strftime('%Y-%m-%d'), cal[-1].strftime('%Y-%m-%d'))
        print(f"  📦 候选基础池: {len(base_pool)} 只 (全主板; my_base_pool.txt 缺失 → 仅选股候选)")

    # 数据源可能滞后: 回退到最近有特征数据的交易日 (决策基准日 asof)
    # 探测标的用 constants.PROBE_CODES (与 run_daily_predict 同一组),
    # 不能用 base_pool[:20] —— 那 20 只恰好停牌/退市时会误判"今日无数据"。
    _recent = [d for d in cal if d <= target][-5:]
    if not _recent:
        _recent = list(cal)[-5:]
    asof_date = None
    for _day in reversed(_recent):
        _probe = D.features(PROBE_CODES, ["$close"], start_time=_day, end_time=_day)
        if _probe is not None and not _probe.empty:
            asof_date = _day
            if _day != target:
                print(f"⚠️ {date_str} 无特征数据, 回退到 {_day.date()}")
            break
    if asof_date is None:
        print("❌ 无法获取行情数据 (目标日期无特征数据)")
        return None
    print(f"\n📈 趋势预测, 决策基准日: {pd.Timestamp(asof_date).date()}")

    # 大盘 MA20 状态 (与回测同一个状态机 utils.market_gate: asof 收盘 vs MA20, 含滞回带/连续确认)。
    # 无论风控开关是否打开都要取: 邮件/持仓指导需要真实显示大盘位置, 否则关掉风控后会误报"健康"。
    # 闸门状态不落盘, 而是回放最近 250 天重算 —— 避免状态文件与回测漂移。
    from qlib_project.utils.market_gate import gate_on_date

    gate_buf = float(TREND_RULES["market_gate_buffer"])
    gate_cfm = int(TREND_RULES["market_gate_confirm"])
    market_ok, hs_close, hs_ma20 = gate_on_date(asof_date, buffer=gate_buf, confirm=gate_cfm)

    # 仓位管理: 生成持仓操作指导 (含大盘状态提醒)
    from qlib_project.strategy.position_manager import build_daily_guidance

    pick_date = pd.Timestamp(asof_date).strftime('%Y-%m-%d')

    # ⛔ 大盘风控闸门: 与回测 backtest_trend 完全一致 —— 大盘<MA20 暂停买入(不清仓)。
    # 闸门关闭时不出推荐、不写 trend_picks csv (csv 是"推荐记录", 暂停日不该留可执行信号),
    # 但**仍然训练并把当周信号增量写入信号库** —— 信号维护与买入决策必须解耦。
    # 否则闸门连关数月 → 信号库冻结在关闸日 → 重开那天的熔断读到陈旧指标而误放行。
    if use_market_filter and not market_ok:
        breaker_note = None
        try:
            _cyc, breaker_note, _ = _cycle_and_signal_refresh(
                base_pool, asof_date, hold_days, topk, cal)
        except Exception as _e:   # 信号维护失败不得影响"暂停买入"这条主结论
            print(f"⚠️ 闸门关闭日信号维护失败(不影响暂停买入): {type(_e).__name__}: {_e}")
        guidance = build_daily_guidance(
            asof_date=asof_date, market_ok=False, buy_result=None, buy_paused=True)
        _pos = ("在 MA20 下方" if (hs_close is not None and hs_ma20 is not None
                                  and hs_close < hs_ma20)
                else f"未站上 MA20+{gate_buf:.0%} 缓冲带")
        _num = (f", HS300 {hs_close:.2f} / MA20 {hs_ma20:.2f}"
                if hs_close is not None and hs_ma20 is not None else "")
        print(f"\n⛔ 大盘{_pos} ({pick_date}{_num}) → 暂停买入 "
              f"(与回测风控口径一致, 今日不出推荐)")
        _send_trend_report_email(pick_date, None, 0, guidance,
                                 breaker_note=breaker_note)
        return None

    guidance = build_daily_guidance(asof_date=asof_date, market_ok=market_ok,
                                    buy_result=None, buy_paused=False)

    # 训练本周模型 → 增量写信号库 → 评估熔断 (顺序固定, 见函数 docstring)
    cycle, breaker_note, _brk = _cycle_and_signal_refresh(
        base_pool, asof_date, hold_days, topk, cal)
    if cycle is None:
        print("❌ 当周无有效训练/预测窗口 (数据不足)")
        return None
    pred = cycle["pred"]
    _bmode = str(TREND_RULES.get("model_breaker_mode", "warn")).lower()

    if _bmode == "block" and _brk and _brk.get("triggered"):
        guidance = build_daily_guidance(asof_date=asof_date, market_ok=market_ok,
                                        buy_result=None, buy_paused=True)
        print("⛔ 模型失效熔断触发 → 暂停买入 (闸门虽开, 但模型近月无正期望;"
              " 与回测口径一致, 不清仓)")
        _send_trend_report_email(pick_date, None, 0, guidance,
                                 breaker_note=breaker_note)
        return None

    print(f"  🎯 当周趋势池: {len(cycle['cycle_pool'])} 只 "
          f"(锚定周 {cycle['ws']}~{cycle['we']}, "
          f"基准 {pd.Timestamp(cycle['as_of_date']).date()})")

    # 取 <= asof 的最新信号 (与回测 'latest signal <= asof' 一致)
    sig = pred[pred.index.get_level_values("datetime") <= asof_date]
    if sig.empty:
        print("❌ 目标日期无可用信号")
        return None
    latest_sig_day = sig.index.get_level_values("datetime").max()
    sig_day = sig[sig.index.get_level_values("datetime") == latest_sig_day]
    day_scores = sig_day["score"]
    day_scores.index = sig_day.index.get_level_values("instrument")

    result, n_candidates = apply_trend_buy_filter(
        day_scores, asof_date=asof_date, topk=topk,
        min_price=min_price, vol_ratio_max=vol_ratio_max,
        max_bias_20d=TREND_RULES.get("buy_max_bias_20d"),
        max_cum5=TREND_RULES.get("buy_max_cum5"))
    if result.empty:
        print("❌ 过滤后无候选 (当日无符合条件的趋势股), 仅发送操作指导")
        _send_trend_report_email(pick_date, None, n_candidates, guidance,
                                 breaker_note=breaker_note)
        return None

    result = result.copy()
    result.index = result.index.astype(str).str.upper().str.strip()
    result = result.sort_values("score", ascending=False).head(topk)

    print(f"\n✅ 趋势推荐 Top{len(result)} ({pick_date}):")
    print(result[['score', 'bias_5d', 'bias_20d', 'vol_ratio']].to_string())

    # 重建操作指导 (带上今日买入候选 + 大盘状态) —— 先算"可执行清单", 再落盘 csv
    guidance = build_daily_guidance(asof_date=asof_date, market_ok=market_ok,
                                    buy_result=result, buy_paused=False)
    actionable = {str(c).upper() for c in (guidance.get("buy_codes") or [])}

    # 保存: actionable=False 的原因可能是"已持仓 / 止损冷却期 / 仓位已满",
    # 具体见邮件"明日可买入候选"; 用列标记避免照着 csv 重复买入同一只票。
    TREND_PREDICTIONS_DIR.mkdir(parents=True, exist_ok=True)
    out_csv = TREND_PREDICTIONS_DIR / f"trend_picks_{pick_date}.csv"
    _out = result[['score', 'bias_5d', 'bias_20d', 'vol_ratio']].copy()
    _out["actionable"] = [str(i).upper() in actionable for i in _out.index]
    _out.to_csv(out_csv)
    print(f"\n💾 已保存至: {out_csv} (可执行 {int(_out['actionable'].sum())}/{len(_out)} 只)")

    # 发送邮件报告 (含明日操作指导 + 模型状态)
    _send_trend_report_email(pick_date, result, n_candidates, guidance,
                             breaker_note=breaker_note)

    return result


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument("--mode", type=str, choices=["roll", "predict"], default="predict")
    parser.add_argument("--date", type=str, default=pd.Timestamp.now().strftime('%Y-%m-%d'))
    parser.add_argument("--test_start", type=str, default=None,
                        help="滚动训练起点; 省略时: 全量=2026-01-01, 增量(--append)=最近 4 周")
    parser.add_argument("--test_end", type=str, default=None, help="滚动训练终点; 省略=今天")
    parser.add_argument("--append", action="store_true",
                        help="增量模式: 只训练该窗口内的周次, 结果 merge 进已有信号文件 (不覆盖历史)")
    parser.add_argument("--hold_days", type=int, default=TREND_RULES["hold_days"])
    parser.add_argument("--topk", type=int, default=TREND_RULES["topk"])
    parser.add_argument("--market-filter", type=int, default=int(TREND_RULES["use_market_filter"]),
                        help="大盘MA20风控(1开0关, 与回测一致)")
    args = parser.parse_args()

    if args.mode == "roll":
        # 基础池传 BASE_POOL(仅主板/行业过滤, 不含动态量价过滤):
        # roll 内部每周按当时行情重新趋势选股; 若文件不存在则自动退回全主板候选。
        # 增量(--append): 只补最近一段的周次, 历史信号保留 → 用于让回测跟上最新行情。
        _today = pd.Timestamp.now().normalize()
        _start = args.test_start or ((_today - pd.Timedelta(days=28)).strftime('%Y-%m-%d')
                                     if args.append else "2026-01-01")
        _end = args.test_end or _today.strftime('%Y-%m-%d')
        roll_train(_start, _end, BASE_POOL, DATA_PATH, args.hold_days, append=args.append)
    elif args.mode == "predict":
        # ===== 单日预测模式: 与 roll 回测同一逻辑 =====
        # 每次运行训练"目标日期权威信号所在周"的模型(训练数据只到本周之前), 无前视。
        predict_day(args.date, BASE_POOL, DATA_PATH, args.hold_days, args.topk,
                    use_market_filter=bool(args.market_filter))
