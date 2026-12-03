# utils.py
"""通用小工具: 邮件发送 / INI 配置读取 / 行业关键词匹配 / 代码格式转换 / 股票池读取。

历史注意: 这里曾有一批为旧"超跌反弹 + akshare"流水线服务的函数(generate 报告、
akshare 交易日历、CSV 挑选等), 已在 2026-12 清理。删掉 akshare 顶层 import 是
关键 —— 它已不在 pyproject 依赖里, 残留会让干净环境 import 阶段直接崩掉。
"""
from __future__ import annotations

import configparser
import os
import smtplib
from email.header import Header
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from functools import lru_cache

from qlib_project.utils.logger import logger


def load_config_from_ini(section: str,
                         path: str | None = None,
                         config_path_env: str = "EMAIL_JOB_CONFIG",
                         default_path: str = "config.ini") -> dict:
    """
    通用的 INI 配置读取函数，返回指定 section 下的键值字典（去除空值）。
    优先级：显式 path > 环境变量 EMAIL_JOB_CONFIG > 默认 config.ini
    """
    if path is None:
        path = os.getenv(config_path_env, default_path)
    if not os.path.exists(path):
        return {}
    parser = configparser.ConfigParser()
    parser.read(path, encoding="utf-8")
    if not parser.has_section(section):
        return {}
    values = {k: v for k, v in parser.items(section) if v is not None and v != ""}
    return values


def send_email(subject: str, body: str, to_email: str,
               from_email: str, from_password: str,
               smtp_server: str = "smtp.gmail.com", smtp_port: int = 587,
               content_type: str = "plain"):
    """
    发送邮件通知

    :param subject: 邮件主题
    :param body: 邮件正文
    :param to_email: 收件人邮箱
    :param from_email: 发件人邮箱
    :param from_password: 发件人邮箱的授权码/密码
    :param smtp_server: SMTP服务器，默认 Gmail
    :param smtp_port: SMTP端口，默认 587
    """
    try:
        message = MIMEMultipart()
        message['From'] = from_email
        message['To'] = to_email
        message['Subject'] = Header(subject, 'utf-8')

        subtype = 'html' if content_type.lower() == 'html' else 'plain'
        message.attach(MIMEText(body, subtype, 'utf-8'))

        if smtp_port == 465:
            # SSL 连接（QQ邮箱等）
            server = smtplib.SMTP_SSL(smtp_server, smtp_port)
        else:
            # TLS 连接（Gmail等）
            server = smtplib.SMTP(smtp_server, smtp_port)
            server.starttls()

        server.login(from_email, from_password)
        server.sendmail(from_email, [to_email], message.as_string())
        server.quit()

        logger.info(f"邮件发送成功：{from_email} -> {to_email}")

    except Exception as e:
        logger.error(f"邮件发送失败：{from_email} -> {to_email}: {e}", exc_info=True)


@lru_cache(maxsize=1024)
def is_industry(
    industry: str,
    keywords: tuple[str, ...]
) -> bool:
    """行业名是否命中任一关键词(大小写不敏感)。keywords 必须是 tuple 才能走 lru_cache。"""
    if not industry:
        return False
    industry = industry.lower()
    return any(k.lower() in industry for k in keywords)


def load_stock_pool(txt_path: str) -> list[str]:
    """读每行一个代码的股票池文件。"""
    with open(txt_path, "r", encoding="utf-8") as f:
        return [line.strip() for line in f if line.strip()]


def tushare_to_qlib(code: str) -> str:
    """600000.SH -> SH600000 ; 000001.SZ -> SZ000001 (无点时原样返回)"""
    if "." not in str(code):
        return code
    num, exch = str(code).split(".")
    return f"{exch.upper()}{num}"


__all__ = [
    "load_config_from_ini",
    "send_email",
    "is_industry",
    "load_stock_pool",
    "tushare_to_qlib",
]
