"""默认配置与可选覆盖（CONTRACTS.md §5）。

``configs/base.yaml`` 尚不存在（不在 T01 文件所有权内，已在 handoffs/T01.md 提 PROPOSAL）。
这里内置与 CONTRACTS 一致的默认值；若 ``configs/base.yaml`` 存在，则按 key 深度合并覆盖。
"""
from __future__ import annotations

import copy
from pathlib import Path
from typing import Any, Dict, Optional

from . import paths

DEFAULT_CONFIG: Dict[str, Any] = {
    "universe": {
        "min_list_days": 250,
        "min_adv_rank": 0.40,
        "real_price_min": 3.0,
        "real_price_max": 50.0,
        # 以下为 T01 内部口径（见 handoffs/T01.md）
        "adv_window": 20,
        "adv_min_periods": 15,
        "limit_tolerance": 0.002,
        "one_word_tolerance": 0.002,
        "new_listing_no_limit_days": 5,
        "limit_pct_main": 0.10,
        # 数据驱动发现：主板 ST 涨跌幅限制 2026-07-06 起由 5% 调整为 10%
        # （证据见 artifacts/universe/data_quality_report.md §4/§5；已在 handoffs/T01.md 提 PROPOSAL）
        "st_limit_pct_before": 0.05,
        "st_limit_pct_after": 0.10,
        "st_limit_change_date": "2026-07-06",
        # 涨跌幅上界余量：超过 limit_pct + cap 视为无涨跌幅限制日（如重整复牌首日），不标涨跌停
        "limit_excess_cap": 0.01,
    },
    "backtest": {
        "holdout_start": "2025-01-01",
        "purge_days": 20,
        "embargo_days": 5,
    },
    "splits": {
        "dev": ["2016-08-09", "2022-12-31"],
        "valid": ["2023-01-01", "2024-12-31"],
        "holdout": ["2025-01-01", "2026-12-16"],
    },
}


def _deep_merge(base: Dict[str, Any], override: Dict[str, Any]) -> Dict[str, Any]:
    out = copy.deepcopy(base)
    for k, v in (override or {}).items():
        if isinstance(v, dict) and isinstance(out.get(k), dict):
            out[k] = _deep_merge(out[k], v)
        else:
            out[k] = v
    return out


def load_config(path: Optional[Path] = None) -> Dict[str, Any]:
    """返回合并后的配置字典（base.yaml 存在时覆盖默认值）。"""
    cfg_path = Path(path) if path is not None else paths.BASE_CONFIG
    merged = copy.deepcopy(DEFAULT_CONFIG)
    if cfg_path.exists():
        try:
            import yaml  # 延迟导入：无 yaml 时退回默认值
        except ImportError:  # pragma: no cover
            return merged
        loaded = yaml.safe_load(cfg_path.read_text(encoding="utf-8")) or {}
        if isinstance(loaded, dict):
            merged = _deep_merge(merged, loaded)
    return merged


def config_hash(cfg: Optional[Dict[str, Any]] = None) -> str:
    """配置的稳定 sha256（key 排序 JSON）。"""
    import hashlib
    import json

    payload = cfg if cfg is not None else load_config()
    blob = json.dumps(payload, ensure_ascii=False, sort_keys=True, default=str)
    return hashlib.sha256(blob.encode("utf-8")).hexdigest()
