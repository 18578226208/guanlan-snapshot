"""通用工具：时间、数值、格式化、脱敏。仅标准库。"""

from __future__ import annotations

import math
import re
import time
from datetime import datetime, timedelta
from typing import Any
from zoneinfo import ZoneInfo

BEIJING_TZ = ZoneInfo("Asia/Shanghai")
HK_TZ = ZoneInfo("Asia/Hong_Kong")
US_TZ = ZoneInfo("America/New_York")

MARKET_TZ = {"A": BEIJING_TZ, "HK": HK_TZ, "US": US_TZ}
MARKET_TZ_LABEL = {"A": "北京时间", "HK": "香港时间", "US": "美东时间"}
MARKET_LABEL = {"A": "A股", "HK": "港股", "US": "美股", "OTHER": "其他"}
MARKET_CURRENCY = {
    "A": ("CNY", "¥"),
    "HK": ("HKD", "HK$"),
    "US": ("USD", "$"),
    "OTHER": ("CNY", "¥"),
}


class ConfigError(ValueError):
    """配置校验错误（消息可直接展示给用户）。"""


def now_ts() -> float:
    return datetime.now(tz=BEIJING_TZ).timestamp()


def tz_for_market(market: str) -> ZoneInfo:
    return MARKET_TZ.get(market, BEIJING_TZ)


def tz_label_for_market(market: str) -> str:
    return MARKET_TZ_LABEL.get(market, "北京时间")


def beijing_now(now: float | None = None) -> datetime:
    ts = time.time() if now is None else now
    return datetime.fromtimestamp(ts, tz=BEIJING_TZ)


def fmt_ts(ts: float | int | None, tz: ZoneInfo | None = None, fmt: str = "%m-%d %H:%M") -> str:
    if ts is None:
        return "—"
    try:
        return datetime.fromtimestamp(float(ts), tz=tz or BEIJING_TZ).strftime(fmt)
    except (OverflowError, OSError, ValueError):
        return "—"


def fmt_full(ts: float | None = None) -> str:
    return beijing_now(ts).strftime("%Y-%m-%d %H:%M:%S")


def today_beijing(now: float | None = None) -> str:
    return beijing_now(now).strftime("%Y-%m-%d")


def to_float(value: Any) -> float | None:
    """把 Eastmoney 的 "-" / None / 空串安全转为 float。"""
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        f = float(value)
        return None if math.isnan(f) or math.isinf(f) else f
    text = str(value).strip().replace(",", "")
    if text in ("", "-", "--", "—", "None", "null", "N/A"):
        return None
    try:
        f = float(text)
    except ValueError:
        return None
    return None if math.isnan(f) or math.isinf(f) else f


def to_int(value: Any, default: int | None = None) -> int | None:
    f = to_float(value)
    if f is None:
        return default
    try:
        return int(f)
    except (OverflowError, ValueError):
        return default


def clamp(value: float, low: float, high: float) -> float:
    return max(low, min(high, value))


def rnd(value: Any, digits: int = 2) -> float | None:
    f = to_float(value)
    return None if f is None else round(f, digits)


def safe_div(a: float | None, b: float | None) -> float | None:
    if a is None or b is None or b == 0:
        return None
    return a / b


def fmt_number(value: float | None, digits: int = 2, suffix: str = "") -> str:
    if value is None:
        return "—"
    return f"{value:,.{digits}f}{suffix}"


def fmt_signed(value: float | None, digits: int = 2, suffix: str = "%") -> str:
    if value is None:
        return "—"
    return f"{value:+.{digits}f}{suffix}"


_VOL_UNITS = {
    "A": ("手", "万手", "亿手"),
    "HK": ("股", "万股", "亿股"),
    "US": ("股", "万股", "亿股"),
    "OTHER": ("", "万", "亿"),
}


def fmt_volume(volume: float | None, market: str = "A") -> str:
    """A 股成交量单位为手；港股/美股为股。"""
    if volume is None:
        return "—"
    unit, wan, yi = _VOL_UNITS.get(market, _VOL_UNITS["OTHER"])
    if abs(volume) >= 1e8:
        return f"{volume / 1e8:.2f}{yi}"
    if abs(volume) >= 1e4:
        return f"{volume / 1e4:.2f}{wan}"
    return f"{volume:,.0f}{unit}"


def fmt_amount(amount: float | None) -> str:
    if amount is None:
        return "—"
    if abs(amount) >= 1e8:
        return f"{amount / 1e8:.2f}亿"
    if abs(amount) >= 1e4:
        return f"{amount / 1e4:.2f}万"
    return f"{amount:,.0f}"


def truncate_text(text: str, max_chars: int = 300) -> str:
    text = str(text or "").strip()
    if len(text) <= max_chars:
        return text
    return text[: max(0, max_chars - 1)].rstrip() + "…"


def truncate_utf8(text: str, max_bytes: int) -> str:
    """按 UTF-8 字节上限截断，不切坏多字节字符。"""
    text = str(text or "")
    if len(text.encode("utf-8")) <= max_bytes:
        return text
    suffix = "…"
    budget = max(0, max_bytes - len(suffix.encode("utf-8")))
    out = []
    used = 0
    for ch in text:
        size = len(ch.encode("utf-8"))
        if used + size > budget:
            break
        out.append(ch)
        used += size
    return "".join(out) + suffix


_SECRET_PATTERNS = [
    re.compile(r"(bot\d+:)[A-Za-z0-9_\-]+"),
    re.compile(r"(sk-)[A-Za-z0-9_\-]{6,}"),
    re.compile(r"(key=)[^&\s]+", re.IGNORECASE),
    re.compile(r"(sendkey=)[^&\s]+", re.IGNORECASE),
    re.compile(r"(token=)[^&\s]+", re.IGNORECASE),
]


def redact_secrets(text: str, extra_secrets: list[str] | None = None) -> str:
    """从错误信息里去掉常见密钥形态，并可额外传入已知秘密原文。"""
    result = str(text or "")
    for secret in extra_secrets or []:
        if secret and len(str(secret)) >= 4:
            result = result.replace(str(secret), "***")
    for pattern in _SECRET_PATTERNS:
        result = pattern.sub(lambda m: m.group(1) + "***", result)
    return result


def compact_error(exc: BaseException, max_chars: int = 300) -> str:
    msg = str(exc).strip() or exc.__class__.__name__
    return redact_secrets(truncate_text(msg, max_chars))
