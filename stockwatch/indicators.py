"""技术指标计算（纯函数，无外部依赖）。"""

from __future__ import annotations

import math
from statistics import pstdev
from typing import Any, Iterable


def sma(values: list[float], period: int) -> list[float | None]:
    if period <= 0:
        return [None] * len(values)
    out: list[float | None] = [None] * len(values)
    running = 0.0
    for i, value in enumerate(values):
        running += value
        if i >= period:
            running -= values[i - period]
        if i >= period - 1:
            out[i] = running / period
    return out


def ema(values: list[float], period: int) -> list[float | None]:
    if not values or period <= 0:
        return [None] * len(values)
    alpha = 2.0 / (period + 1.0)
    out: list[float | None] = [None] * len(values)
    prev = values[0]
    out[0] = prev
    for i in range(1, len(values)):
        prev = alpha * values[i] + (1 - alpha) * prev
        out[i] = prev
    return out


def rsi(closes: list[float], period: int = 14) -> list[float | None]:
    out: list[float | None] = [None] * len(closes)
    if period <= 0 or len(closes) < period + 1:
        return out
    gains: list[float] = []
    losses: list[float] = []
    for i in range(1, len(closes)):
        delta = closes[i] - closes[i - 1]
        gains.append(max(delta, 0.0))
        losses.append(max(-delta, 0.0))
    avg_gain = sum(gains[:period]) / period
    avg_loss = sum(losses[:period]) / period
    out[period] = _rsi_value(avg_gain, avg_loss)
    for i in range(period, len(gains)):
        avg_gain = (avg_gain * (period - 1) + gains[i]) / period
        avg_loss = (avg_loss * (period - 1) + losses[i]) / period
        out[i + 1] = _rsi_value(avg_gain, avg_loss)
    return out


def _rsi_value(avg_gain: float, avg_loss: float) -> float:
    if avg_loss <= 0:
        return 100.0 if avg_gain > 0 else 50.0
    rs = avg_gain / avg_loss
    return 100.0 - 100.0 / (1.0 + rs)


def macd(
    closes: list[float], fast: int = 12, slow: int = 26, signal: int = 9
) -> dict[str, list[float | None]]:
    if not closes:
        return {"dif": [], "dea": [], "hist": []}
    ema_fast = ema(closes, fast)
    ema_slow = ema(closes, slow)
    dif: list[float | None] = [
        (f - s) if f is not None and s is not None else None for f, s in zip(ema_fast, ema_slow)
    ]
    valid_dif = [v for v in dif if v is not None]
    dea_valid = ema(valid_dif, signal)
    dea: list[float | None] = [None] * len(dif)
    j = 0
    for i, v in enumerate(dif):
        if v is not None:
            dea[i] = dea_valid[j]
            j += 1
    hist: list[float | None] = [
        (2.0 * (d - e)) if d is not None and e is not None else None for d, e in zip(dif, dea)
    ]
    return {"dif": dif, "dea": dea, "hist": hist}


def bollinger(
    closes: list[float], period: int = 20, width: float = 2.0
) -> dict[str, list[float | None]]:
    mid = sma(closes, period)
    upper: list[float | None] = [None] * len(closes)
    lower: list[float | None] = [None] * len(closes)
    for i, m in enumerate(mid):
        if m is None or i < period - 1:
            continue
        window = closes[i - period + 1:i + 1]
        std = pstdev(window) if len(window) > 1 else 0.0
        upper[i] = m + width * std
        lower[i] = m - width * std
    return {"mid": mid, "upper": upper, "lower": lower}


def atr(bars: list[dict[str, Any]], period: int = 14) -> list[float | None]:
    out: list[float | None] = [None] * len(bars)
    if len(bars) < 2 or period <= 0:
        return out
    true_ranges: list[float] = []
    for i in range(1, len(bars)):
        high = _num(bars[i].get("h"))
        low = _num(bars[i].get("l"))
        prev_close = _num(bars[i - 1].get("c"))
        if high is None or low is None or prev_close is None:
            true_ranges.append(0.0)
            continue
        tr = max(high - low, abs(high - prev_close), abs(low - prev_close))
        true_ranges.append(max(tr, 0.0))
    if len(true_ranges) < period:
        return out
    avg = sum(true_ranges[:period]) / period
    out[period] = avg
    for i in range(period, len(true_ranges)):
        avg = (avg * (period - 1) + true_ranges[i]) / period
        out[i + 1] = avg
    return out


def _num(value: Any) -> float | None:
    if value is None:
        return None
    try:
        f = float(value)
    except (TypeError, ValueError):
        return None
    if math.isnan(f) or math.isinf(f):
        return None
    return f


def _last(values: list[float | None]) -> float | None:
    if not values:
        return None
    v = values[-1]
    return None if v is None else float(v)


def compute_indicators(bars: list[dict[str, Any]]) -> dict[str, Any]:
    """基于日线（按时间正序）计算最新指标快照与图表均线序列。"""
    closes = [float(b["c"]) for b in bars if _num(b.get("c")) is not None and float(b["c"]) > 0]
    empty = {
        "ma5": None, "ma10": None, "ma20": None, "ma60": None, "ma20_slope_pct": None,
        "rsi14": None, "macd": {"dif": None, "dea": None, "hist": None, "prev_hist": None,
                                "golden_cross": False, "death_cross": False},
        "boll": {"upper": None, "mid": None, "lower": None},
        "atr14": None, "atr_pct": None, "ret5_pct": None, "ret20_pct": None,
        "arrays": {"ma5": [], "ma10": [], "ma20": [], "ma60": []},
        "series": {"rsi14": [], "hist": []},
    }
    if not closes:
        return empty
    ma5 = sma(closes, 5)
    ma10 = sma(closes, 10)
    ma20 = sma(closes, 20)
    ma60 = sma(closes, 60)
    rsi_arr = rsi(closes, 14)
    macd_obj = macd(closes)
    boll = bollinger(closes, 20, 2.0)
    atr_arr = atr(bars, 14)
    dif, dea, hist = macd_obj["dif"], macd_obj["dea"], macd_obj["hist"]
    latest_close = closes[-1]

    slope = None
    if len(ma20) >= 6 and ma20[-1] is not None and ma20[-6] not in (None, 0):
        slope = (ma20[-1] / ma20[-6] - 1.0) * 100.0
    golden = death = False
    if len(dif) >= 2 and all(v is not None for v in (dif[-2], dif[-1], dea[-2], dea[-1])):
        golden = bool(dif[-2] <= dea[-2] and dif[-1] > dea[-1])
        death = bool(dif[-2] >= dea[-2] and dif[-1] < dea[-1])
    atr_last = _last(atr_arr)
    return {
        "ma5": _last(ma5),
        "ma10": _last(ma10),
        "ma20": _last(ma20),
        "ma60": _last(ma60),
        "ma20_slope_pct": slope,
        "rsi14": _last(rsi_arr),
        "macd": {
            "dif": _last(dif),
            "dea": _last(dea),
            "hist": _last(hist),
            "prev_hist": hist[-2] if len(hist) >= 2 else None,
            "golden_cross": golden,
            "death_cross": death,
        },
        "boll": {"upper": _last(boll["upper"]), "mid": _last(boll["mid"]), "lower": _last(boll["lower"])},
        "atr14": atr_last,
        "atr_pct": (atr_last / latest_close * 100.0) if atr_last is not None and latest_close > 0 else None,
        "ret5_pct": (latest_close / closes[-6] - 1.0) * 100.0 if len(closes) >= 6 and closes[-6] > 0 else None,
        "ret20_pct": (latest_close / closes[-21] - 1.0) * 100.0 if len(closes) >= 21 and closes[-21] > 0 else None,
        "arrays": {"ma5": ma5, "ma10": ma10, "ma20": ma20, "ma60": ma60},
        "series": {"rsi14": rsi_arr, "hist": hist},
    }

