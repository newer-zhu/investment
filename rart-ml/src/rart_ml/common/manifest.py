"""产物 manifest / 哈希 / 代码版本（CONTRACTS.md §7）。"""
from __future__ import annotations

import datetime as _dt
import hashlib
import json
import subprocess
from pathlib import Path
from typing import Any, Dict, Optional

from . import paths
from .config import config_hash as _config_hash


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def git_code_version(repo_root: Optional[Path] = None) -> str:
    """git 短 commit + 工作区脏标记；不可用时返回 'unknown'。"""
    root = Path(repo_root) if repo_root is not None else paths.REPO_ROOT
    try:
        head = subprocess.run(
            ["git", "-C", str(root), "rev-parse", "--short", "HEAD"],
            capture_output=True, text=True, timeout=10, check=True,
        ).stdout.strip()
        dirty = subprocess.run(
            ["git", "-C", str(root), "status", "--porcelain"],
            capture_output=True, text=True, timeout=10, check=True,
        ).stdout.strip()
        return f"{head}-dirty" if dirty else head
    except Exception:
        return "unknown"


def write_manifest(
    out_dir: Path,
    *,
    data_max_date: str,
    rows: int,
    config_hash: Optional[str] = None,
    notes: str = "",
    extra: Optional[Dict[str, Any]] = None,
) -> Path:
    """写 ``out_dir/manifest.json``（CONTRACTS §7 必备字段 + 可选 extra）。"""
    out = Path(out_dir)
    out.mkdir(parents=True, exist_ok=True)
    manifest: Dict[str, Any] = {
        "created_at": _dt.datetime.now().astimezone().isoformat(timespec="seconds"),
        "code_version": git_code_version(),
        "config_hash": config_hash if config_hash is not None else _config_hash(),
        "data_max_date": str(data_max_date),
        "rows": int(rows),
        "notes": notes,
    }
    if extra:
        manifest["extra"] = extra
    path = out / "manifest.json"
    path.write_text(json.dumps(manifest, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    return path
