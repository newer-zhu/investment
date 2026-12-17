"""数据运维路径常量（仅保留 qlib bin / ST 日历维护所需）。

新策略 RART-ML 的配置、路径与契约统一在 `rart-ml/CONTRACTS.md` 与
`rart-ml/configs/` 维护；本文件不再承载任何交易规则。
"""
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]   # investment-qlib/
REPO_ROOT = PROJECT_ROOT.parent                       # investment/ (repo root)

CONFIG_PATH = REPO_ROOT / "config.ini"

# ================== 行情数据（qlib bin） ==================
DATA_PATH = PROJECT_ROOT / "data" / "source" / "qlib_bin"

# ================== ST 日历（点阵风险警示名单，不进 dolt） ==================
ST_DATA_DIR = PROJECT_ROOT / "data" / "source" / "st_info"
ST_SNAPSHOT_RAW = ST_DATA_DIR / "st_daily_snapshots.parquet"
ST_NAMECHANGE_RAW = ST_DATA_DIR / "st_namechange.parquet"
ST_CALENDAR = ST_DATA_DIR / "st_calendar.parquet"
ST_UPDATE_STATE = ST_DATA_DIR / "update_state.json"
