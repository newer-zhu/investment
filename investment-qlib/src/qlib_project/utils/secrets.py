"""凭据读取 (stdlib only, 可被任何入口安全导入)。

优先级: 环境变量 > investment-qlib/.env > 仓库根 config.ini 的 [secrets]/[email] 段 > default

约定: 真实密钥只写在 .env 或 config.ini (两者均已加入 .gitignore), 绝不写进受版本控制的代码。
"""
from __future__ import annotations

import os
import configparser
from pathlib import Path
from functools import lru_cache

# utils/secrets.py -> utils -> qlib_project -> src -> investment-qlib
PROJECT_ROOT = Path(__file__).resolve().parents[3]
ENV_FILE = PROJECT_ROOT / ".env"
CONFIG_PATH = PROJECT_ROOT.parent / "config.ini"

# 业务名 -> config.ini 键名 (历史命名不同)
_ALIASES = {
    "SMTP_PASSWORD": ("SMTP_PASSWORD", "from_password"),
    "SMTP_USER": ("SMTP_USER", "from_email"),
}


@lru_cache(maxsize=1)
def _dotenv() -> dict:
    """解析 .env (KEY=VALUE, 支持 # 注释与引号), 不依赖 python-dotenv。"""
    if not ENV_FILE.exists():
        return {}
    values = {}
    for raw in ENV_FILE.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, val = line.split("=", 1)
        values[key.strip()] = val.strip().strip('"').strip("'")
    return values


@lru_cache(maxsize=1)
def _ini() -> configparser.ConfigParser:
    parser = configparser.ConfigParser()
    if CONFIG_PATH.exists():
        parser.read(CONFIG_PATH, encoding="utf-8")
    return parser


def get_secret(name: str, default: str = "") -> str:
    """按优先级取凭据; 取不到返回 default。"""
    if os.environ.get(name):
        return os.environ[name]

    env_val = _dotenv().get(name)
    if env_val:
        return env_val

    ini = _ini()
    for key in _ALIASES.get(name, (name,)):
        for section in ("secrets", "email", "tushare"):
            if ini.has_option(section, key):
                val = ini.get(section, key).strip()
                if val:
                    return val
    return default


def require_secret(name: str) -> str:
    """取凭据, 缺失时抛出可读错误 (避免带着空 token 跑到半夜才失败)。"""
    value = get_secret(name)
    if not value:
        raise RuntimeError(
            f"缺少凭据 {name}: 请设置环境变量, 或在 {ENV_FILE} / {CONFIG_PATH} 的 [secrets] 段配置"
        )
    return value
