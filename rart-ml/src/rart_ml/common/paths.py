"""统一路径常量（CONTRACTS.md §1）。

不写死用户目录：优先取环境变量 ``RART_ML_REPO_ROOT``，否则由本文件位置向上
查找同时含 ``rart-ml/`` 与 ``investment-qlib/`` 的仓库根目录。
"""
from __future__ import annotations

import os
from pathlib import Path


def _detect_repo_root() -> Path:
    env = os.environ.get("RART_ML_REPO_ROOT")
    if env:
        return Path(env).expanduser().resolve()
    here = Path(__file__).resolve()
    for parent in here.parents:
        if (parent / "rart-ml").is_dir() and (parent / "investment-qlib").is_dir():
            return parent
    # 兜底：rart-ml/src/rart_ml/common/paths.py -> parents[4] == 仓库根
    return here.parents[4]


REPO_ROOT: Path = _detect_repo_root()
RAW_DATA: Path = REPO_ROOT / "investment-qlib" / "data" / "source" / "qlib_bin"
ST_DATA: Path = REPO_ROOT / "investment-qlib" / "data" / "source" / "st_info"
STOCK_BASIC: Path = REPO_ROOT / "investment-qlib" / "data" / "cache" / "stock_basic.csv"
SHARED_ROOT: Path = REPO_ROOT / "rart-ml"
SRC_ROOT: Path = SHARED_ROOT / "src"
CONFIGS_ROOT: Path = SHARED_ROOT / "configs"
ARTIFACTS_ROOT: Path = SHARED_ROOT / "artifacts"
UNIVERSE_DIR: Path = ARTIFACTS_ROOT / "universe"
TMP_DIR: Path = ARTIFACTS_ROOT / "tmp"

# ---- 只读市场数据子路径 ----
QLIB_CALENDAR: Path = RAW_DATA / "calendars" / "day.txt"
QLIB_INSTRUMENTS: Path = RAW_DATA / "instruments" / "all.txt"
QLIB_FEATURES: Path = RAW_DATA / "features"
ST_CALENDAR: Path = ST_DATA / "st_calendar.parquet"
ST_SNAPSHOTS: Path = ST_DATA / "st_daily_snapshots.parquet"
ST_NAMECHANGE: Path = ST_DATA / "st_namechange.parquet"
BASE_CONFIG: Path = CONFIGS_ROOT / "base.yaml"


def ensure_dir(path: Path) -> Path:
    """创建目录并返回它（只用于 artifacts 下的派生目录）。"""
    p = Path(path)
    p.mkdir(parents=True, exist_ok=True)
    return p
