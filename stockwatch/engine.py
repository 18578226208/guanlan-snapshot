"""量化规律统计、规则评分、本地复盘、AI 提示词与结果归一化。"""

from __future__ import annotations

import json
import math
import re
import time
from datetime import datetime
from statistics import pstdev
from typing import Any
from zoneinfo import ZoneInfo

from . import indicators as ind
from .util import BEIJING_TZ, fmt_signed, rnd, tz_for_market, to_float

RULE_VERSION = "local-rules-v1"
STOP_LOSS_PCT = 8.0
TAKE_PROFIT_PCT = 15.0

WEEKDAY_LABELS = ["周一", "周二", "周三", "周四", "周五"]


class AIReportFormatError(ValueError):
    """AI 返回内容不符合约定格式。"""


def _price(value: Any) -> float | None:
    """解析价格：支持数字或 '34.5元' 这类字符串。"""
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        f = float(value)
        return f if math.isfinite(f) and f > 0 else None
    text = str(value).strip().replace(",", "")
    m = re.search(r"-?\d+(?:\.\d+)?", text)
    if not m:
        return None
    try:
        f = float(m.group(0))
    except ValueError:
        return None
    return f if math.isfinite(f) and f > 0 else None


def _confidence(value: Any, default: int = 55) -> int:
    if isinstance(value, bool):
        return default
    if isinstance(value, (int, float)):
        f = float(value)
    else:
        m = re.search(r"-?\d+(?:\.\d+)?", str(value or ""))
        if not m:
            return default
        f = float(m.group(0))
    if not math.isfinite(f):
        return default
    if 0 < f <= 1.0:
        f *= 100
    return int(max(0, min(100, round(f))))


def _clean_str(value: Any, default: str = "", max_chars: int = 800) -> str:
    if value is None:
        return default
    if isinstance(value, (dict, list)):
        return default
    text = str(value).strip()
    if not text:
        return default
    return text[:max_chars]


# ---------------------------------------------------------------------------
# 日线合并与规律统计
# ---------------------------------------------------------------------------


def effective_daily(klines: list[dict[str, Any]] | None, quote: dict[str, Any] | None) -> list[dict[str, Any]]:
    """把实时行情合并进日线：同一交易日替换最后一根，新交易日追加一根。"""
    bars: list[dict[str, Any]] = []
    for bar in klines or []:
        if not isinstance(bar, dict) or bar.get("c") is None or bar.get("t") is None:
            continue
        bars.append(dict(bar))
    if not quote or quote.get("price") is None:
        return bars
    price = float(quote["price"])
    if price <= 0:
        return bars
    trade_date = str(quote.get("trade_date") or "")[:10]
    if not trade_date:
        return bars
    pct = quote.get("pct")
    volume = quote.get("volume")
    amount = quote.get("amount")
    if bars and str(bars[-1].get("t"))[:10] == trade_date:
        last = bars[-1]
        open_p = quote.get("open") if quote.get("open") is not None else last.get("o")
        high_p = quote.get("high") if quote.get("high") is not None else last.get("h")
        low_p = quote.get("low") if quote.get("low") is not None else last.get("l")
        high_p = max(v for v in [high_p, open_p, price] if v is not None)
        low_p = min(v for v in [low_p, open_p, price] if v is not None)
        last.update({
            "o": open_p,
            "h": high_p,
            "l": low_p,
            "c": price,
            "v": volume if volume is not None else last.get("v"),
            "a": amount if amount is not None else last.get("a"),
            "pct": pct if pct is not None else last.get("pct"),
            "amp": quote.get("amplitude") if quote.get("amplitude") is not None else last.get("amp"),
            "turnover": quote.get("turnover") if quote.get("turnover") is not None else last.get("turnover"),
        })
        return bars
    if not bars or trade_date > str(bars[-1].get("t"))[:10]:
        prev_close = bars[-1].get("c") if bars else quote.get("prev_close")
        open_p = quote.get("open") if quote.get("open") is not None else prev_close
        high_p = quote.get("high") if quote.get("high") is not None else max(open_p or price, price)
        low_p = quote.get("low") if quote.get("low") is not None else min(open_p or price, price)
        bars.append({
            "t": trade_date,
            "o": open_p,
            "h": max(v for v in [high_p, open_p, price] if v is not None),
            "l": min(v for v in [low_p, open_p, price] if v is not None),
            "c": price,
            "v": volume,
            "a": amount,
            "pct": pct,
            "amp": quote.get("amplitude"),
            "turnover": quote.get("turnover"),
        })
    return bars


def _bar_pcts(bars: list[dict[str, Any]]) -> list[float | None]:
    pcts: list[float | None] = []
    for i, bar in enumerate(bars):
        p = bar.get("pct")
        if p is None and i > 0 and bars[i - 1].get("c"):
            p = (float(bar["c"]) / float(bars[i - 1]["c"]) - 1.0) * 100.0
        pcts.append(None if p is None else float(p))
    return pcts


def compute_key_levels(bars: list[dict[str, Any]], ind_result: dict[str, Any]) -> dict[str, list[float]]:
    if not bars:
        return {"support": [], "resistance": []}
    price = float(bars[-1]["c"])
    atr = ind_result.get("atr14")
    if not atr or atr <= 0:
        atr = price * 0.02
    candidates: list[float] = []

    def add(value: Any) -> None:
        f = to_float(value)
        if f is not None and f > 0 and math.isfinite(f):
            candidates.append(f)

    for key in ("ma20", "ma60"):
        add(ind_result.get(key))
    boll = ind_result.get("boll") or {}
    for key in ("lower", "mid", "upper"):
        add(boll.get(key))
    for n in (10, 20, 60):
        window = bars[-n:]
        lows = [float(b["l"]) for b in window if b.get("l") is not None]
        highs = [float(b["h"]) for b in window if b.get("h") is not None]
        if lows:
            add(min(lows))
        if highs:
            add(max(highs))
    last = bars[-1]
    high, low, close = to_float(last.get("h")), to_float(last.get("l")), to_float(last.get("c"))
    if high is not None and low is not None and close is not None:
        pivot = (high + low + close) / 3.0
        add(2 * pivot - high)  # S1
        add(pivot - (high - low))  # S2
        add(2 * pivot - low)  # R1
        add(pivot + (high - low))  # R2

    def pick(cands: list[float], reverse: bool) -> list[float]:
        picked: list[float] = []
        for v in sorted(cands, reverse=reverse):
            if any(abs(v - p) / max(p, 1e-9) < 0.003 for p in picked):
                continue
            picked.append(v)
            if len(picked) >= 3:
                break
        return picked

    supports = pick([c for c in candidates if c < price * 0.995], reverse=True)
    resistances = pick([c for c in candidates if c > price * 1.005], reverse=False)
    # 用 ATR 补足，避免只有 1 个或没有关键位
    for k in (1.5, 2.5, 3.5):
        if len(supports) >= 2:
            break
        v = price - k * atr
        if v > 0 and not any(abs(v - p) / max(p, 1e-9) < 0.003 for p in supports + [price]):
            supports.append(v)
    supports = sorted(supports, reverse=True)[:3]
    for k in (1.5, 2.5, 3.5):
        if len(resistances) >= 2:
            break
        v = price + k * atr
        if not any(abs(v - p) / max(p, 1e-9) < 0.003 for p in resistances + [price]):
            resistances.append(v)
    resistances = sorted(resistances)[:3]
    return {
        "support": [round(v, 2) for v in supports if v > 0],
        "resistance": [round(v, 2) for v in resistances if v > 0],
    }


def compute_pattern_stats(bars: list[dict[str, Any]], ind_result: dict[str, Any]) -> dict[str, Any]:
    n = len(bars)
    pcts = _bar_pcts(bars)
    key_levels = compute_key_levels(bars, ind_result)
    empty_weekday = [
        {"weekday": wd, "label": WEEKDAY_LABELS[wd], "samples": 0, "avg_pct": None, "win_rate": None}
        for wd in range(5)
    ]
    if n < 2:
        return {
            "sample_days": n, "win_rate_20": None, "avg_amplitude_20": None, "volatility_20": None,
            "ma20_above_rate_60": None, "streak": {"direction": "flat", "days": 0},
            "weekday": empty_weekday, "best_weekday": None, "worst_weekday": None,
            "big_move": {
                "threshold_pct": 3.0,
                "up": {"events": 0, "next5_avg_pct": None, "next5_win_rate": None},
                "down": {"events": 0, "next5_avg_pct": None, "next5_win_rate": None},
            },
            "key_levels": key_levels,
            "summary_lines": ["历史样本不足，暂无法统计涨跌规律。"],
        }

    last20 = pcts[-20:]
    valid20 = [p for p in last20 if p is not None]
    win_rate_20 = round(sum(1 for p in valid20 if p > 0) / len(valid20) * 100.0, 1) if valid20 else None

    amps: list[float] = []
    start = max(1, n - 20)
    for i in range(start, n):
        prev_close = float(bars[i - 1]["c"])
        high, low = to_float(bars[i].get("h")), to_float(bars[i].get("l"))
        if prev_close > 0 and high is not None and low is not None:
            amps.append((high - low) / prev_close * 100.0)
    avg_amplitude_20 = round(sum(amps) / len(amps), 2) if amps else None

    volatility_20 = None
    if len(valid20) >= 2:
        volatility_20 = round(pstdev(valid20) / 100.0 * math.sqrt(252) * 100.0, 1)

    ma20_arr = (ind_result.get("arrays") or {}).get("ma20") or []
    above_total = above_count = 0
    for i in range(max(0, n - 60), n):
        if i < len(ma20_arr) and ma20_arr[i] is not None:
            above_total += 1
            if float(bars[i]["c"]) > float(ma20_arr[i]):
                above_count += 1
    ma20_above_rate_60 = round(above_count / above_total * 100.0, 1) if above_total else None

    streak_dir, streak_days = "flat", 0
    for p in reversed(pcts):
        if p is None:
            break
        d = "up" if p > 0 else ("down" if p < 0 else "flat")
        if d == "flat":
            break
        if streak_days == 0:
            streak_dir = d
            streak_days = 1
        elif d == streak_dir:
            streak_days += 1
        else:
            break

    weekday_rows: list[dict[str, Any]] = []
    weekday_limit = min(120, n)
    for wd in range(5):
        vals: list[float] = []
        for i in range(n - weekday_limit, n):
            try:
                bar_wd = datetime.strptime(str(bars[i]["t"])[:10], "%Y-%m-%d").weekday()
            except (ValueError, TypeError):
                continue
            if bar_wd == wd and pcts[i] is not None:
                vals.append(float(pcts[i]))
        weekday_rows.append({
            "weekday": wd,
            "label": WEEKDAY_LABELS[wd],
            "samples": len(vals),
            "avg_pct": round(sum(vals) / len(vals), 2) if vals else None,
            "win_rate": round(sum(1 for v in vals if v > 0) / len(vals) * 100.0, 1) if vals else None,
        })
    eligible = [r for r in weekday_rows if r["samples"] >= 3 and r["avg_pct"] is not None]
    best_weekday = max(eligible, key=lambda r: r["avg_pct"]) if eligible else None
    worst_weekday = min(eligible, key=lambda r: r["avg_pct"]) if eligible else None

    threshold = 3.0
    up_returns: list[float] = []
    down_returns: list[float] = []
    for i in range(n - 5):
        p = pcts[i]
        if p is None:
            continue
        nxt = float(bars[i + 5]["c"]) / float(bars[i]["c"]) - 1.0
        if p >= threshold:
            up_returns.append(nxt * 100.0)
        elif p <= -threshold:
            down_returns.append(nxt * 100.0)

    def _agg(vals: list[float]) -> dict[str, Any]:
        if not vals:
            return {"events": 0, "next5_avg_pct": None, "next5_win_rate": None}
        return {
            "events": len(vals),
            "next5_avg_pct": round(sum(vals) / len(vals), 2),
            "next5_win_rate": round(sum(1 for v in vals if v > 0) / len(vals) * 100.0, 1),
        }

    big_move = {"threshold_pct": threshold, "up": _agg(up_returns), "down": _agg(down_returns)}

    summary_lines: list[str] = []
    if win_rate_20 is not None:
        up_days = sum(1 for p in valid20 if p > 0)
        summary_lines.append(
            f"近 20 个交易日上涨 {up_days} 天（胜率 {win_rate_20:.1f}%），平均振幅 "
            f"{avg_amplitude_20 if avg_amplitude_20 is not None else '—'}%，年化波动率 "
            f"{volatility_20 if volatility_20 is not None else '—'}%。"
        )
    if best_weekday and worst_weekday and best_weekday["weekday"] != worst_weekday["weekday"]:
        summary_lines.append(
            f"近 120 个交易日样本中，{best_weekday['label']}相对最强（平均 {best_weekday['avg_pct']:+.2f}%，"
            f"上涨概率 {best_weekday['win_rate']:.1f}%），{worst_weekday['label']}相对最弱（平均 "
            f"{worst_weekday['avg_pct']:+.2f}%，上涨概率 {worst_weekday['win_rate']:.1f}%）；样本有限，不代表未来。"
        )
    else:
        summary_lines.append("周内样本不足，暂无法稳定比较各交易日的平均表现。")
    up_txt = (
        f"单日涨幅≥{threshold:.0f}% 共 {big_move['up']['events']} 次，其后 5 日平均 "
        f"{fmt_signed(big_move['up']['next5_avg_pct'])}、上涨概率 {big_move['up']['next5_win_rate'] if big_move['up']['next5_win_rate'] is not None else '—'}%"
        if big_move["up"]["events"] else f"单日涨幅≥{threshold:.0f}% 的样本为 0 次"
    )
    down_txt = (
        f"单日跌幅≥{threshold:.0f}% 共 {big_move['down']['events']} 次，其后 5 日平均 "
        f"{fmt_signed(big_move['down']['next5_avg_pct'])}、上涨概率 {big_move['down']['next5_win_rate'] if big_move['down']['next5_win_rate'] is not None else '—'}%"
        if big_move["down"]["events"] else f"单日跌幅≥{threshold:.0f}% 的样本为 0 次"
    )
    summary_lines.append(f"样本内 {up_txt}；{down_txt}。历史规律仅供参考。")
    if ma20_above_rate_60 is not None:
        direction_txt = {"up": "上涨", "down": "下跌"}.get(streak_dir, "持平")
        streak_txt = f"当前连续{direction_txt} {streak_days} 个交易日" if streak_days else "当前无连续涨跌"
        summary_lines.append(
            f"近 60 个交易日有 {ma20_above_rate_60:.1f}% 的时间收盘站上 MA20；{streak_txt}。"
        )
    return {
        "sample_days": n,
        "win_rate_20": win_rate_20,
        "avg_amplitude_20": avg_amplitude_20,
        "volatility_20": volatility_20,
        "ma20_above_rate_60": ma20_above_rate_60,
        "streak": {"direction": streak_dir, "days": streak_days},
        "weekday": weekday_rows,
        "best_weekday": best_weekday,
        "worst_weekday": worst_weekday,
        "big_move": big_move,
        "key_levels": key_levels,
        "summary_lines": summary_lines,
    }


# ---------------------------------------------------------------------------
# 评分
# ---------------------------------------------------------------------------


def _empty_indicators() -> dict[str, Any]:
    return {
        "ma5": None, "ma10": None, "ma20": None, "ma60": None, "ma20_slope_pct": None,
        "rsi14": None,
        "macd": {"dif": None, "dea": None, "hist": None, "prev_hist": None, "golden_cross": False, "death_cross": False},
        "boll": {"upper": None, "mid": None, "lower": None},
        "atr14": None, "atr_pct": None, "ret5_pct": None, "ret20_pct": None,
        "arrays": {"ma5": [], "ma10": [], "ma20": [], "ma60": []},
        "series": {"rsi14": [], "hist": []},
    }


def _neutral_analysis(now: int) -> dict[str, Any]:
    return {
        "score": 0.0, "zone": "NEUTRAL", "strength": "normal", "action_text": "中性",
        "components": [], "reasons": ["暂无足够行情数据，无法评分"], "ai_bias": 0.0,
        "ai_action": None, "ai_report_id": None, "computed_at": now,
    }


def rule_score(
    bars: list[dict[str, Any]],
    quote: dict[str, Any],
    ind_result: dict[str, Any],
    stock: dict[str, Any],
    config: dict[str, Any],
    latest_ai_report: dict[str, Any] | None = None,
    now: float | None = None,
) -> dict[str, Any]:
    ts_now = time.time() if now is None else float(now)
    price = to_float(quote.get("price"))
    if price is None and bars:
        price = to_float(bars[-1].get("c"))
    if price is None:
        return _neutral_analysis(int(ts_now))
    pct = to_float(quote.get("pct"))
    if pct is None:
        pct = 0.0
    components: list[dict[str, Any]] = []

    def add(key: str, label: str, score: float, detail: str) -> None:
        if abs(score) < 0.05:
            return
        components.append({"key": key, "label": label, "score": round(float(score), 1), "detail": detail})

    # ----- 趋势 -----
    ma5, ma10, ma20, ma60 = (to_float(ind_result.get(k)) for k in ("ma5", "ma10", "ma20", "ma60"))
    if ma20:
        diff_pct = (price / ma20 - 1.0) * 100.0
        if diff_pct >= 1.0:
            add("ma20", "价格 vs MA20", 10, f"现价 {price:.2f} 高于 MA20 {ma20:.2f}（+{diff_pct:.1f}%）")
        elif diff_pct >= 0:
            add("ma20", "价格 vs MA20", 6, f"现价 {price:.2f} 略高于 MA20 {ma20:.2f}（+{diff_pct:.1f}%）")
        elif diff_pct > -1.0:
            add("ma20", "价格 vs MA20", -6, f"现价 {price:.2f} 略低于 MA20 {ma20:.2f}（{diff_pct:.1f}%）")
        else:
            add("ma20", "价格 vs MA20", -10, f"现价 {price:.2f} 低于 MA20 {ma20:.2f}（{diff_pct:.1f}%）")
    if ma5 and ma10 and ma20:
        if ma5 > ma10 > ma20:
            add("ma_align", "均线排列", 10, f"均线多头排列（MA5 {ma5:.2f} > MA10 {ma10:.2f} > MA20 {ma20:.2f}）")
        elif ma5 < ma10 < ma20:
            add("ma_align", "均线排列", -10, f"均线空头排列（MA5 {ma5:.2f} < MA10 {ma10:.2f} < MA20 {ma20:.2f}）")
        elif ma5 > ma10:
            add("ma_align", "均线排列", 4, f"短期均线转强（MA5 {ma5:.2f} > MA10 {ma10:.2f}）")
        else:
            add("ma_align", "均线排列", -4, f"短期均线走弱（MA5 {ma5:.2f} < MA10 {ma10:.2f}）")
    slope = to_float(ind_result.get("ma20_slope_pct"))
    if slope is not None:
        if slope >= 0.5:
            add("ma20_slope", "MA20 斜率", 5, f"MA20 近 5 日上移 {slope:+.2f}%，中期趋势向上")
        elif slope <= -0.5:
            add("ma20_slope", "MA20 斜率", -5, f"MA20 近 5 日下移 {slope:+.2f}%，中期趋势向下")
    if ma60:
        if price > ma60:
            add("ma60", "价格 vs MA60", 5, f"现价站上 MA60 {ma60:.2f}，中期结构偏强")
        else:
            add("ma60", "价格 vs MA60", -5, f"现价位于 MA60 {ma60:.2f} 下方，中期结构偏弱")

    # ----- 动量 -----
    rsi = to_float(ind_result.get("rsi14"))
    if rsi is not None:
        if rsi <= 25:
            add("rsi", "RSI14", 12, f"RSI14 为 {rsi:.1f}，深度超卖，短线反弹概率上升但需防趋势下行")
        elif rsi <= 35:
            add("rsi", "RSI14", 8, f"RSI14 为 {rsi:.1f}，超卖区，关注止跌信号")
        elif rsi <= 45:
            add("rsi", "RSI14", 4, f"RSI14 为 {rsi:.1f}，偏弱但接近中性")
        elif rsi < 65:
            pass
        elif rsi < 75:
            add("rsi", "RSI14", -5, f"RSI14 为 {rsi:.1f}，偏超买，追高需谨慎")
        elif rsi < 85:
            add("rsi", "RSI14", -9, f"RSI14 为 {rsi:.1f}，超买区，回撤风险上升")
        else:
            add("rsi", "RSI14", -12, f"RSI14 为 {rsi:.1f}，严重超买，警惕高位震荡")

    macd_obj = ind_result.get("macd") or {}
    dif, dea, hist, prev_hist = (to_float(macd_obj.get(k)) for k in ("dif", "dea", "hist", "prev_hist"))
    if macd_obj.get("golden_cross"):
        add("macd", "MACD", 8, "MACD 金叉（DIF 上穿 DEA），短线动能转强")
    elif macd_obj.get("death_cross"):
        add("macd", "MACD", -8, "MACD 死叉（DIF 下穿 DEA），短线动能转弱")
    elif hist is not None:
        if hist > 0:
            stronger = prev_hist is None or hist >= prev_hist
            add("macd", "MACD", 6 if stronger else 3, f"MACD 红柱 {hist:+.3f}，动能{'增强' if stronger else '减弱'}")
        elif hist < 0:
            weaker = prev_hist is None or hist <= prev_hist
            add("macd", "MACD", -6 if weaker else -3, f"MACD 绿柱 {hist:+.3f}，动能{'走弱' if weaker else '收敛'}")

    boll = ind_result.get("boll") or {}
    lower, mid, upper = (to_float(boll.get(k)) for k in ("lower", "mid", "upper"))
    if lower is not None and price <= lower * 1.005:
        add("boll", "布林带", 6, f"现价触及/跌破布林下轨 {lower:.2f}，短线超卖")
    elif upper is not None and price >= upper * 0.995:
        add("boll", "布林带", -5, f"现价触及/突破布林上轨 {upper:.2f}，短线偏热")
    elif mid is not None:
        if price > mid:
            add("boll", "布林带", 3, f"现价位于布林中轨 {mid:.2f} 上方")
        else:
            add("boll", "布林带", -3, f"现价位于布林中轨 {mid:.2f} 下方")

    # ----- 量价 / 位置 -----
    prior20 = bars[-21:-1] if len(bars) >= 21 else []
    if prior20:
        highs = [to_float(b.get("h")) for b in prior20]
        lows = [to_float(b.get("l")) for b in prior20]
        prior_high = max((v for v in highs if v is not None), default=None)
        prior_low = min((v for v in lows if v is not None), default=None)
        if prior_high is not None and price > prior_high * 1.001:
            add("breakout", "20 日突破", 10, f"现价突破前 20 日高点 {prior_high:.2f}，趋势突破形态")
        elif prior_low is not None and price < prior_low * 0.999:
            add("breakout", "20 日突破", -10, f"现价跌破前 20 日低点 {prior_low:.2f}，破位风险")

    vol_ratio = to_float(quote.get("volume_ratio"))
    if vol_ratio is None and len(bars) >= 6:
        today_vol = to_float(bars[-1].get("v"))
        prev_vols = [to_float(b.get("v")) for b in bars[-6:-1]]
        prev_vols = [v for v in prev_vols if v is not None and v > 0]
        if today_vol is not None and today_vol > 0 and prev_vols:
            vol_ratio = today_vol / (sum(prev_vols) / len(prev_vols))
    if vol_ratio is not None and vol_ratio > 0:
        if vol_ratio >= 1.4 and pct > 0:
            add("volume", "量价配合", 10 if vol_ratio >= 2.0 else 7,
                f"放量上涨（量比 {vol_ratio:.2f}，涨幅 {pct:+.2f}%），资金参与度提升")
        elif vol_ratio >= 1.4 and pct < 0:
            add("volume", "量价配合", -10 if vol_ratio >= 2.0 else -7,
                f"放量下跌（量比 {vol_ratio:.2f}，跌幅 {pct:+.2f}%），抛压较重")
        elif vol_ratio <= 0.65 and pct > 0:
            add("volume", "量价配合", -2, f"缩量上涨（量比 {vol_ratio:.2f}），追涨动能不足")

    ret5 = to_float(ind_result.get("ret5_pct"))
    if ret5 is not None:
        if ret5 <= -8:
            add("ret5", "近 5 日涨跌", 6, f"近 5 日累计下跌 {ret5:.1f}%，短线超跌，存在技术性反弹需求")
        elif ret5 <= -5:
            add("ret5", "近 5 日涨跌", 3, f"近 5 日累计下跌 {ret5:.1f}%，短线偏弱")
        elif ret5 >= 12:
            add("ret5", "近 5 日涨跌", -6, f"近 5 日累计上涨 {ret5:.1f}%，短线涨幅较大，注意获利回吐")
        elif ret5 >= 8:
            add("ret5", "近 5 日涨跌", -3, f"近 5 日累计上涨 {ret5:.1f}%，短线偏热")

    # ----- DeepSeek 观点 -----
    ai_bias = 0.0
    ai_action: str | None = None
    ai_report_id: int | None = None
    if latest_ai_report and str(latest_ai_report.get("source") or "") == "deepseek":
        rep_ts = to_float(latest_ai_report.get("ts"))
        ttl_min = int(((config.get("ai") or {}).get("ai_bias_ttl_minutes") or 720))
        if rep_ts is not None and 0 <= ts_now - rep_ts <= ttl_min * 60:
            action = str(latest_ai_report.get("action") or "").upper()
            confidence = to_float(latest_ai_report.get("confidence")) or 0.0
            if action in ("BUY", "SELL"):
                ai_action = action
                ai_report_id = latest_ai_report.get("id")
                sign = 1.0 if action == "BUY" else -1.0
                ai_bias = round(sign * max(0.0, min(100.0, confidence)) / 100.0 * 25.0, 1)
                add(
                    "ai", "DeepSeek 观点", ai_bias,
                    f"DeepSeek 复盘方向为 {action}、信心 {int(round(confidence))}/100（在有效期内）",
                )
            elif action in ("HOLD", "WATCH"):
                ai_action = action
                ai_report_id = latest_ai_report.get("id")

    # ----- 持仓风控 -----
    risk_flags: list[str] = []
    cost = to_float(stock.get("cost_price"))
    if cost and cost > 0:
        pnl_pct = (price / cost - 1.0) * 100.0
        if pnl_pct <= -STOP_LOSS_PCT:
            add("position", "持仓风控", -25, f"持仓浮亏 {pnl_pct:.1f}%，已触及 -{STOP_LOSS_PCT:.0f}% 止损观察线")
            risk_flags.append("stop_loss")
        elif pnl_pct >= TAKE_PROFIT_PCT:
            weakening = (
                (rsi is not None and rsi >= 65)
                or (hist is not None and prev_hist is not None and hist < prev_hist)
                or (ma5 is not None and price < ma5)
            )
            if weakening:
                add("position", "持仓风控", -18,
                    f"持仓浮盈 {pnl_pct:.1f}%，且短线动能转弱，注意分批止盈")
                risk_flags.append("take_profit")
            elif pnl_pct >= 25:
                add("position", "持仓风控", -10,
                    f"持仓浮盈 {pnl_pct:.1f}%，可上移止盈线并考虑分批兑现")
                risk_flags.append("take_profit")
            else:
                add("position", "持仓风控", -4,
                    f"持仓浮盈 {pnl_pct:.1f}%，趋势尚可，上移止盈线保护利润")

    total = max(-100.0, min(100.0, sum(c["score"] for c in components)))
    total = round(total, 1)
    sig_cfg = config.get("signals") or {}
    buy_th = float(sig_cfg.get("buy_threshold", 28))
    sell_th = float(sig_cfg.get("sell_threshold", -28))
    strong_th = float(sig_cfg.get("strong_threshold", 52))
    if total >= buy_th:
        zone = "BUY"
    elif total <= sell_th:
        zone = "SELL"
    else:
        zone = "NEUTRAL"
    strength = "strong" if abs(total) >= strong_th and zone != "NEUTRAL" else "normal"
    action_text = {"BUY": "偏多", "SELL": "偏空", "NEUTRAL": "中性"}[zone]
    ranked = sorted(components, key=lambda c: abs(c["score"]), reverse=True)
    reasons = [c["detail"] for c in ranked if abs(c["score"]) >= 3][:5]
    if not reasons:
        reasons = ["技术面多空信号均衡，暂未形成明显优势"]
    return {
        "score": total,
        "zone": zone,
        "strength": strength,
        "action_text": action_text,
        "components": components,
        "reasons": reasons,
        "ai_bias": round(ai_bias, 1),
        "ai_action": ai_action,
        "ai_report_id": ai_report_id,
        "risk_flags": risk_flags,
        "computed_at": int(ts_now),
    }


def analyze(
    klines: list[dict[str, Any]] | None,
    quote: dict[str, Any] | None,
    stock: dict[str, Any],
    config: dict[str, Any],
    latest_ai_report: dict[str, Any] | None = None,
    now: float | None = None,
) -> dict[str, Any]:
    ts_now = time.time() if now is None else float(now)
    bars = effective_daily(klines, quote)
    if not bars or quote is None or quote.get("price") is None:
        ind_result = _empty_indicators()
        stats = compute_pattern_stats(bars, ind_result)
        analysis = _neutral_analysis(int(ts_now))
        return {"bars": bars, "indicators": ind_result, "stats": stats, "analysis": analysis}
    ind_result = ind.compute_indicators(bars)
    stats = compute_pattern_stats(bars, ind_result)
    analysis = rule_score(bars, quote, ind_result, stock, config, latest_ai_report, ts_now)
    return {"bars": bars, "indicators": ind_result, "stats": stats, "analysis": analysis}


# ---------------------------------------------------------------------------
# 本地规则复盘
# ---------------------------------------------------------------------------


def _price_note(value: float | None) -> str:
    return f"{value:.2f}" if value is not None else "—"


def build_local_report(
    stock: dict[str, Any],
    quote: dict[str, Any],
    indicators: dict[str, Any],
    stats: dict[str, Any],
    analysis: dict[str, Any],
    now: float | None = None,
    *,
    error: str | None = None,
) -> dict[str, Any]:
    ts_now = time.time() if now is None else float(now)
    name = stock.get("name") or quote.get("name") or "该股票"
    price = to_float(quote.get("price")) or 0.0
    pct = to_float(quote.get("pct")) or 0.0
    score = float(analysis.get("score") or 0.0)
    zone = analysis.get("zone") or "NEUTRAL"
    reasons = analysis.get("reasons") or []
    support_list = list((stats.get("key_levels") or {}).get("support") or [])
    resistance_list = list((stats.get("key_levels") or {}).get("resistance") or [])
    atr = to_float(indicators.get("atr14"))
    if atr is None or atr <= 0:
        atr = max(price * 0.025, 0.01)
    s1 = to_float(support_list[0]) if support_list else max(price - 1.5 * atr, 0.01)
    r1 = to_float(resistance_list[0]) if resistance_list else price + 1.5 * atr
    if s1 is None or s1 <= 0:
        s1 = max(price - 1.5 * atr, 0.01)
    if r1 is None or r1 <= s1:
        r1 = max(price + 1.5 * atr, s1 + 0.5 * atr)

    cost = to_float(stock.get("cost_price"))
    if zone == "BUY":
        action = "BUY"
    elif zone == "SELL":
        action = "SELL"
    elif cost:
        action = "HOLD"
    else:
        action = "WATCH"
    if action in ("BUY", "SELL"):
        confidence = int(max(50, min(88, round(45 + abs(score) * 0.7))))
    else:
        confidence = int(max(40, min(60, round(40 + abs(score) * 0.4))))

    zone_phrase = {
        "BUY": "综合评分进入偏多买入观察区",
        "SELL": "综合评分进入偏空卖出/减仓观察区",
        "NEUTRAL": "综合评分处于中性区间，方向尚不明确",
    }[zone]
    top_detail = "；".join(reasons[:2])
    summary = f"{name}最新价 {price:.2f} 元（{pct:+.2f}%），{zone_phrase}（评分 {score:+.1f}）。"
    if top_detail:
        summary += f" 主要依据：{top_detail}。"
    if action == "BUY":
        summary += f" 关注 {s1:.2f} 附近支撑与 {r1:.2f} 附近压力，宜分批而不是一次性追高。"
    elif action == "SELL":
        summary += f" 上方压力参考 {r1:.2f}，下方支撑参考 {s1:.2f}，反弹减仓与破位防守需同时准备。"
    else:
        summary += f" 上方压力参考 {r1:.2f}，下方支撑参考 {s1:.2f}，等待方向选择后再行动。"
    summary += " 以上为本地量化规则复盘，未调用 DeepSeek，仅供研究参考。"

    # 趋势描述
    ma5, ma10, ma20, ma60 = (to_float(indicators.get(k)) for k in ("ma5", "ma10", "ma20", "ma60"))
    rsi = to_float(indicators.get("rsi14"))
    macd_obj = indicators.get("macd") or {}
    hist, prev_hist = to_float(macd_obj.get("hist")), to_float(macd_obj.get("prev_hist"))
    trend_parts: list[str] = []
    if ma5 and ma10 and ma20:
        if ma5 > ma10 > ma20:
            trend_parts.append("均线呈多头排列")
        elif ma5 < ma10 < ma20:
            trend_parts.append("均线呈空头排列")
        else:
            trend_parts.append("均线交织，趋势尚未形成一致方向")
    if ma20:
        trend_parts.append(f"现价位于 MA20（{ma20:.2f}）{'上方' if price >= ma20 else '下方'}")
    slope = to_float(indicators.get("ma20_slope_pct"))
    if slope is not None:
        trend_parts.append(f"MA20 近 5 日{'上移' if slope > 0 else '下移'} {abs(slope):.2f}%")
    if ma60:
        trend_parts.append(f"MA60 为 {ma60:.2f}")
    if rsi is not None:
        rsi_desc = "超卖区" if rsi <= 35 else ("超买区" if rsi >= 70 else "中性区")
        trend_parts.append(f"RSI14 为 {rsi:.1f}（{rsi_desc}）")
    if hist is not None:
        trend_parts.append(
            f"MACD 柱为 {hist:+.3f}，较前值{'走强' if prev_hist is not None and hist > prev_hist else '走弱' if prev_hist is not None else '—'}"
        )
    trend = "；".join(trend_parts) + "。" if trend_parts else "指标样本不足，暂无法判断趋势。"

    # 规律
    patterns: list[dict[str, str]] = []
    best, worst = stats.get("best_weekday"), stats.get("worst_weekday")
    if best and worst and best.get("samples", 0) >= 3:
        patterns.append({
            "title": "周内效应",
            "detail": (
                f"近 120 个交易日样本中，{best['label']}相对最强（平均 {best['avg_pct']:+.2f}%，"
                f"上涨概率 {best['win_rate']:.1f}%，样本 {best['samples']} 次）；{worst['label']}相对最弱"
                f"（平均 {worst['avg_pct']:+.2f}%，上涨概率 {worst['win_rate']:.1f}%）。样本有限，仅作参考。"
            ),
        })
    big = stats.get("big_move") or {}
    up, down = big.get("up") or {}, big.get("down") or {}
    if up.get("events") or down.get("events"):
        up_text = (
            f"单日涨幅≥{big.get('threshold_pct', 3):.0f}% 后，未来 5 日平均 {fmt_signed(up.get('next5_avg_pct'))}、"
            f"上涨概率 {up.get('next5_win_rate') if up.get('next5_win_rate') is not None else '—'}%（{up.get('events', 0)} 次）"
        )
        down_text = (
            f"单日跌幅≥{big.get('threshold_pct', 3):.0f}% 后，未来 5 日平均 {fmt_signed(down.get('next5_avg_pct'))}、"
            f"上涨概率 {down.get('next5_win_rate') if down.get('next5_win_rate') is not None else '—'}%（{down.get('events', 0)} 次）"
        )
        patterns.append({"title": "大涨/大跌后的 5 日表现", "detail": f"{up_text}；{down_text}。历史样本不代表未来。"})
    wr, amp, vol = stats.get("win_rate_20"), stats.get("avg_amplitude_20"), stats.get("volatility_20")
    if wr is not None:
        patterns.append({
            "title": "近期波动特征",
            "detail": (
                f"近 20 个交易日上涨天数占比 {wr:.1f}%，平均振幅 {amp if amp is not None else '—'}%，"
                f"年化波动率约 {vol if vol is not None else '—'}%；近 60 日站上 MA20 的时间占比 "
                f"{stats.get('ma20_above_rate_60') if stats.get('ma20_above_rate_60') is not None else '—'}%。"
            ),
        })
    streak = stats.get("streak") or {}
    if streak.get("days"):
        direction = "上涨" if streak.get("direction") == "up" else "下跌"
        patterns.append({
            "title": "短线节奏",
            "detail": f"当前连续{direction} {streak.get('days')} 个交易日；连续同向波动后，短线波动可能放大，注意节奏与仓位。",
        })
    if not patterns:
        patterns.append({"title": "样本不足", "detail": "历史样本较少，尚未形成稳定的统计规律，请以风险控制为先。"})
    patterns = patterns[:4]

    # 交易计划
    buy_low = round(s1, 2)
    buy_high = round(max(buy_low, min(price, s1 + 0.55 * atr)), 2)
    if buy_high <= 0:
        buy_high = buy_low
    stop_loss = round(max(0.01, buy_low - 0.8 * atr), 2)
    take_profit = round(max(r1, buy_high + 1.2 * atr), 2)
    if action == "BUY":
        buy_trigger = "回踩买入区缩量企稳，或放量突破压力位后回踩不破时，可分批关注；跌破止损位则取消计划。"
    elif action == "SELL":
        buy_trigger = "暂不左侧抄底；仅在回踩买入区出现明确止跌信号（放量阳线或分时走强）时小仓观察，跌破止损位放弃。"
    else:
        buy_trigger = "等待回踩买入区缩量企稳并出现放量阳线，或放量突破压力位后再评估；不追高。"
    if action == "SELL":
        sell_low = round(price, 2)
        sell_high = round(max(price * 1.005, min(r1, price + 0.8 * atr)), 2)
        sell_trigger = (
            f"当前评分进入偏空区，可考虑分批减仓/止盈止损；若反弹至 {r1:.2f} 附近滞涨可继续减仓，"
            f"若重新放量站上 {r1:.2f} 则重新评估。"
        )
    else:
        sell_low = round(r1, 2)
        sell_high = round(max(sell_low, r1 + 0.4 * atr), 2)
        sell_trigger = (
            f"反弹至压力区 {sell_low:.2f}–{sell_high:.2f} 出现放量滞涨或冲高回落时，可分批止盈/减仓；"
            f"若放量突破并站稳 {sell_high:.2f} 上方，则上移止盈线。"
        )

    # 风险
    risks: list[str] = []
    atr_pct = to_float(indicators.get("atr_pct"))
    if atr_pct is not None and atr_pct >= 4:
        risks.append(f"ATR 波动率约 {atr_pct:.1f}%，短线波动较大，应控制单笔仓位。")
    if rsi is not None and rsi >= 70:
        risks.append("RSI 处于超买区，追高后短线回撤风险上升。")
    if rsi is not None and rsi <= 35 and ma20 and price < ma20:
        risks.append("超卖不等于见底，下跌趋势中指标可能持续钝化。")
    vol_ratio = to_float(quote.get("volume_ratio"))
    if vol_ratio is not None and vol_ratio >= 1.4 and pct < 0:
        risks.append("放量下跌显示短线抛压较重，需等待量能收缩与止跌信号。")
    if quote.get("stale"):
        risks.append("当前行情数据可能滞后，请以交易软件实时价格为准。")
    if int(stats.get("sample_days") or 0) < 60:
        risks.append("历史样本不足 60 个交易日，统计规律的可靠性有限。")
    risks.append("系统性风险、行业轮动、公司公告或业绩变化可能使技术信号失效。")
    risks = risks[:5]

    watch_points: list[str] = [
        f"支撑位 {s1:.2f} 与压力位 {r1:.2f} 的得失。",
        f"能否放量收复/守住 MA20（{ma20:.2f}）。" if ma20 else "成交量能否配合放大。",
    ]
    if vol_ratio is not None:
        watch_points.append(f"量比（当前 {vol_ratio:.2f}）能否持续配合价格方向。")
    if cost:
        watch_points.append(f"持仓成本 {cost:.2f} 元与止损/止盈纪律的执行。")
    watch_points = watch_points[:4]

    data_notes = (
        f"数据截至 {quote.get('trade_date') or (stats.get('latest_trade_date') or '最新交易日')}；"
        "技术指标基于前复权日线；本地规则复盘不消耗 DeepSeek 额度；"
        f"统计样本 {stats.get('sample_days', 0)} 个交易日。"
    )
    if error:
        data_notes += f" AI 调用失败：{error}"
    return {
        "action": action,
        "confidence": confidence,
        "horizon": "短线 1-3 个交易日 / 波段 1-4 周",
        "summary": summary,
        "trend": trend,
        "patterns": patterns,
        "key_levels": {"support": support_list[:3], "resistance": resistance_list[:3]},
        "buy_plan": {
            "zone_low": buy_low,
            "zone_high": buy_high,
            "trigger": buy_trigger,
            "stop_loss": stop_loss,
            "take_profit": take_profit,
        },
        "sell_plan": {
            "zone_low": sell_low,
            "zone_high": sell_high,
            "trigger": sell_trigger,
        },
        "risks": risks,
        "watch_points": watch_points,
        "data_notes": data_notes,
    }


# ---------------------------------------------------------------------------
# AI 提示词
# ---------------------------------------------------------------------------


SYSTEM_PROMPT = """你是「观澜」股市观察台的资深量化复盘分析师，擅长把技术指标、量价结构、历史统计与持仓约束转化为清晰、可执行、不过度自信的复盘结论。

硬性规则：
1. 只使用用户消息中提供的行情、指标、统计、K线、分时、公告与资讯数据；资讯只提供标题与摘要，可能不完整、重复或含媒体观点。不要编造新闻、财报、政策、机构观点、公告正文或盘中不存在的数据；数据不足时在 data_notes 中明确说明。
2. 不承诺收益，不使用“必涨、必跌、稳赚、确定、一定会”等绝对化表述。所有判断都是概率与情景分析，必须写明触发条件和失效条件。
3. 结合趋势、动量、量价、波动率、关键位、历史统计规律、用户持仓成本与浮动盈亏给出结论。对 A 股考虑 T+1 与涨跌停约束；对港股/美股考虑无涨跌停、跳空与隔夜风险。
4. 如果用户已持仓，要同时考虑止盈、止损与仓位管理；如果未持仓，重点给出等待条件与买入区间，不鼓励追高。
5. 计划中的价格必须来自给定数据或由其推导（支撑/压力/均线/ATR），并保持合理：止损应低于买入区，目标价应高于买入区；无法给出时用 null，不要编造。
6. 只输出一个 JSON 对象，不要 Markdown 代码块、不要注释、不要额外文字。所有文字用简体中文，数字保留 2 位小数（confidence 为 0–100 整数）。

输出 JSON 结构（所有字段必须存在）：
{
  "action": "BUY" | "SELL" | "HOLD" | "WATCH",
  "confidence": 0-100 的整数,
  "horizon": "适用周期，如：短线 1-3 个交易日 / 波段 1-4 周",
  "summary": "2-3 句核心结论，包含方向、主要依据和最关键的操作条件",
  "trend": "趋势与动能判断，2-4 句，引用具体指标数值",
  "patterns": [{"title": "规律短标题", "detail": "带样本数与数据的规律描述，说明局限"}],
  "key_levels": {"support": [价格, ...], "resistance": [价格, ...]},
  "buy_plan": {"zone_low": 价格或null, "zone_high": 价格或null, "trigger": "触发条件", "stop_loss": 价格或null, "take_profit": 价格或null},
  "sell_plan": {"zone_low": 价格或null, "zone_high": 价格或null, "trigger": "触发条件"},
  "risks": ["风险1", "风险2", "风险3"],
  "watch_points": ["下一交易日或未来几日的具体观察点1", "观察点2"],
  "data_notes": "数据截止时间、样本限制、缺失数据说明"
}

action 含义：BUY=当前已具备分批买入/加仓条件；SELL=当前应减仓/止盈/止损；HOLD=已持仓以持有观察为主；WATCH=未持仓以等待为主。不要为了给出明确方向而夸大把握；当多空证据冲突时，应降低 confidence 并给出等待条件。"""


def _fmt_num(value: Any, digits: int = 2) -> str:
    f = to_float(value)
    return "—" if f is None else f"{f:.{digits}f}"


def _fmt_indicator_snapshot(ind_result: dict[str, Any], quote: dict[str, Any]) -> str:
    lines = [
        f"MA5/MA10/MA20/MA60: {_fmt_num(ind_result.get('ma5'))} / {_fmt_num(ind_result.get('ma10'))} / "
        f"{_fmt_num(ind_result.get('ma20'))} / {_fmt_num(ind_result.get('ma60'))}",
        f"MA20 近5日斜率: {_fmt_num(ind_result.get('ma20_slope_pct'))}%",
        f"RSI14: {_fmt_num(ind_result.get('rsi14'))}",
    ]
    macd_obj = ind_result.get("macd") or {}
    lines.append(
        f"MACD: DIF {_fmt_num(macd_obj.get('dif'), 3)} / DEA {_fmt_num(macd_obj.get('dea'), 3)} / "
        f"柱 {_fmt_num(macd_obj.get('hist'), 3)}（前值 {_fmt_num(macd_obj.get('prev_hist'), 3)}）"
        f"{'，金叉' if macd_obj.get('golden_cross') else '，死叉' if macd_obj.get('death_cross') else ''}"
    )
    boll = ind_result.get("boll") or {}
    lines.append(
        f"BOLL: 上轨 {_fmt_num(boll.get('upper'))} / 中轨 {_fmt_num(boll.get('mid'))} / 下轨 {_fmt_num(boll.get('lower'))}"
    )
    lines.append(
        f"ATR14: {_fmt_num(ind_result.get('atr14'))}（占现价 {_fmt_num(ind_result.get('atr_pct'))}%）；"
        f"量比: {_fmt_num(quote.get('volume_ratio'))}；近5日/近20日涨跌: "
        f"{_fmt_num(ind_result.get('ret5_pct'))}% / {_fmt_num(ind_result.get('ret20_pct'))}%"
    )
    return "\n".join(lines)


def _fmt_intraday_summary(intraday: dict[str, Any] | None) -> str:
    if not intraday or not intraday.get("points"):
        return "无可用分时数据。"
    pts = intraday["points"]
    prev = to_float(intraday.get("prev_close"))
    first, last = pts[0], pts[-1]
    highs = [p for p in pts if p.get("price") is not None]
    if not highs:
        return "无可用分时数据。"
    high = max(highs, key=lambda p: p["price"])
    low = min(highs, key=lambda p: p["price"])
    total_vol = sum(to_float(p.get("vol")) or 0.0 for p in pts)
    parts = [
        f"分时日期 {intraday.get('date') or '—'}：开盘 {_fmt_num(first.get('price'))}，最高 {_fmt_num(high.get('price'))}（{high.get('t')}），"
        f"最低 {_fmt_num(low.get('price'))}（{low.get('t')}），最新 {_fmt_num(last.get('price'))}",
    ]
    if prev:
        parts.append(f"相对昨收 {(last['price'] / prev - 1) * 100:+.2f}%")
    if last.get("avg") is not None:
        parts.append(f"均价 {_fmt_num(last.get('avg'))}")
    if len(pts) > 30 and pts[-31].get("price"):
        parts.append(f"尾盘30分钟 {(last['price'] / pts[-31]['price'] - 1) * 100:+.2f}%")
    parts.append(f"累计成交量 {round(total_vol, 2)}")
    return "；".join(parts) + "。"


def build_ai_prompt(
    stock: dict[str, Any],
    quote: dict[str, Any],
    indicators: dict[str, Any],
    stats: dict[str, Any],
    analysis: dict[str, Any],
    bars: list[dict[str, Any]],
    announcements: list[dict[str, str]] | None,
    intraday: dict[str, Any] | None,
    now: float,
    *,
    market_status: dict[str, Any] | None = None,
    radar_mode: bool = False,
    news_items: list[dict[str, Any]] | None = None,
) -> tuple[str, str]:
    name = stock.get("name") or quote.get("name") or ""
    code = stock.get("code") or quote.get("code") or ""
    market = stock.get("market") or quote.get("market") or "A"
    market_label = {"A": "A股", "HK": "港股", "US": "美股"}.get(market, "其他市场")
    status_text = (market_status or {}).get("status_text") or "未知"
    is_open = bool((market_status or {}).get("is_open"))
    dt_text = datetime.fromtimestamp(now, tz=tz_for_market(market)).strftime("%Y-%m-%d %H:%M")
    ts_bj = datetime.fromtimestamp(now, tz=BEIJING_TZ).strftime("%Y-%m-%d %H:%M")

    cost = to_float(stock.get("cost_price"))
    shares = to_float(stock.get("shares"))
    price = to_float(quote.get("price"))
    if cost and price:
        pnl_pct = (price / cost - 1.0) * 100.0
        pos_text = f"已持仓：成本价 {cost:.2f}，持股数量 {shares if shares is not None else '未填写'}，当前浮动盈亏 {pnl_pct:+.2f}%。"
    elif cost:
        pos_text = f"已填写成本价 {cost:.2f}，未填写持股数量。"
    else:
        pos_text = "用户未填写持仓成本（可能空仓或未录入）；请同时给出未持仓者的等待/买入条件，以及已持仓者的止盈止损参考。"

    lines = [
        f"请对以下股票做一次严谨的复盘。当前北京时间：{ts_bj}；上市地时间：{dt_text}；市场状态：{status_text}。",
        f"是否为连续竞价时段：{'是' if is_open else '否'}。{'若当前非交易时段，请明确说明价格是最近收盘价，计划用于下一交易日，不要假设盘中实时波动。' if not is_open else ''}",
        "",
        f"【标的】{name}（{code}，{market_label}，secid={stock.get('secid')}）",
        f"【最新行情】现价 {_fmt_num(price)}，涨跌幅 {_fmt_num(quote.get('pct'))}%，今开 {_fmt_num(quote.get('open'))}，最高 {_fmt_num(quote.get('high'))}，最低 {_fmt_num(quote.get('low'))}，昨收 {_fmt_num(quote.get('prev_close'))}，成交量 {quote.get('volume_text') or '—'}，成交额 {quote.get('amount_text') or '—'}，换手率 {_fmt_num(quote.get('turnover'))}%，量比 {_fmt_num(quote.get('volume_ratio'))}，振幅 {_fmt_num(quote.get('amplitude'))}%，市盈率(动) {_fmt_num(quote.get('pe'))}，市净率 {_fmt_num(quote.get('pb'))}，总市值 {quote.get('market_cap') if quote.get('market_cap') is not None else '—'}，行情时间 {quote.get('ts_text') or '—'}（{quote.get('tz_label') or '—'}）。",
        f"【持仓信息】{pos_text}",
        "",
        "【技术指标（基于前复权日线，已合并最新价）】",
        _fmt_indicator_snapshot(indicators, quote),
        "",
        "【量化规律统计（历史样本，不是未来预测）】",
        f"样本天数：{stats.get('sample_days', 0)}；近20日胜率：{_fmt_num(stats.get('win_rate_20'), 1)}%；近20日平均振幅：{_fmt_num(stats.get('avg_amplitude_20'))}%；近20日年化波动率：{_fmt_num(stats.get('volatility_20'), 1)}%；近60日站上MA20比例：{_fmt_num(stats.get('ma20_above_rate_60'), 1)}%；连续涨跌：{(stats.get('streak') or {}).get('direction')} {(stats.get('streak') or {}).get('days')} 天。",
    ]
    weekday = stats.get("weekday") or []
    if weekday:
        lines.append("各交易日统计（近120日样本）：" + "；".join(
            f"{r['label']} 样本{r['samples']}次 平均{_fmt_num(r.get('avg_pct'))}% 胜率{_fmt_num(r.get('win_rate'), 1)}%"
            for r in weekday
        ))
    big = stats.get("big_move") or {}
    lines.append(
        f"大涨大跌后5日：涨幅≥{big.get('threshold_pct', 3)}% 样本 {(big.get('up') or {}).get('events', 0)} 次，"
        f"后5日平均 {_fmt_num((big.get('up') or {}).get('next5_avg_pct'))}%、胜率 {_fmt_num((big.get('up') or {}).get('next5_win_rate'), 1)}%；"
        f"跌幅≥{big.get('threshold_pct', 3)}% 样本 {(big.get('down') or {}).get('events', 0)} 次，"
        f"后5日平均 {_fmt_num((big.get('down') or {}).get('next5_avg_pct'))}%、胜率 {_fmt_num((big.get('down') or {}).get('next5_win_rate'), 1)}%。"
    )
    for line in stats.get("summary_lines") or []:
        lines.append(f"- {line}")
    lines += [
        "",
        f"【当前规则量化评分】综合评分 {analysis.get('score'):+.1f}（区间约 -100 到 +100，正偏多、负偏空），区域：{analysis.get('zone')}，规则方向：{analysis.get('action_text')}。",
    ]
    for comp in analysis.get("components") or []:
        lines.append(f"- {comp.get('label')}: {comp.get('score'):+.1f}（{comp.get('detail')}）")
    key_levels = stats.get("key_levels") or {}
    lines += [
        "",
        f"【规则计算的关键位（仅供参考）】支撑：{key_levels.get('support') or '—'}；压力：{key_levels.get('resistance') or '—'}。",
        "",
        "【最近 30 个交易日日线（前复权；日期,开盘,最高,最低,收盘,成交量,涨跌幅%）】",
    ]
    for bar in bars[-30:]:
        pct = bar.get("pct")
        if pct is None and bar.get("c") is not None:
            pct = None
        lines.append(
            f"{bar.get('t')},{_fmt_num(bar.get('o'))},{_fmt_num(bar.get('h'))},{_fmt_num(bar.get('l'))},"
            f"{_fmt_num(bar.get('c'))},{_fmt_num(bar.get('v'), 0)},{_fmt_num(pct)}"
        )
    lines += ["", f"【分时摘要】{_fmt_intraday_summary(intraday)}"]
    announcements = announcements or []
    if announcements:
        lines.append("【近期公告标题（仅标题，未提供正文）】")
        for item in announcements[:6]:
            lines.append(f"- {item.get('date') or '—'} {item.get('title')}")
    else:
        lines.append("【近期公告】无可用公告数据（可能为非 A 股或接口未返回）；不要编造公告内容。")
    news_items = [
        x for x in (news_items or [])
        if isinstance(x, dict) and str(x.get("kind") or "news") == "news" and str(x.get("title") or "").strip()
    ]
    if news_items:
        lines.append("【近期相关财经资讯（媒体标题+摘要，按时间倒序；可能重复、片面或含噪音）】")
        for item in news_items[:6]:
            stamp = str(item.get("published_text") or "")
            source = str(item.get("source") or "财经媒体")
            tag = "重要" if item.get("material") else "一般"
            title = str(item.get("title") or "").strip()[:140]
            summary = str(item.get("summary") or "").strip().replace("\n", " ")[:220]
            line = f"- [{stamp}｜{source}｜{tag}] {title}"
            if summary:
                line += f"｜摘要：{summary}"
            lines.append(line)
    else:
        lines.append("【近期相关财经资讯】无可用资讯数据（可能为非 A 股、接口未返回或近期无直接提及该股的报道）；不要编造新闻。")
    lines += [
        "",
        "请基于以上信息输出严格 JSON。要求：",
        "- 结论必须给出明确的 action（BUY/SELL/HOLD/WATCH）与 confidence（0-100）；证据冲突时降低信心并给出条件。",
        "- patterns 至少 2 条、至多 4 条，必须引用提供的样本数或统计值，并说明“样本有限/历史不代表未来”。",
        "- buy_plan 与 sell_plan 必须同时给出，价格参考支撑/压力/ATR/均线；若某项不适用可填 null，但 trigger 必须具体。",
        "- 结合持仓信息：若已持仓，明确止损/止盈纪律；若未持仓，避免追高并给出等待条件。",
        "- 结合当前是否交易时段：非交易时段要说明计划用于下一交易日。",
        "- 将公告与资讯纳入买卖时机判断：区分公司公告与媒体资讯/传闻；评估资讯对基本面、情绪与风险的实际影响，并在 summary 或 risks 中说明关键资讯。重大负面事件（如立案调查、处罚、诉讼、减持、业绩预亏等）应降低信心、避免追涨并给出防守/减仓条件；重大正面事件也要防止追高。若资讯无实质影响或只是被动提及，请明确“不改变技术面判断”，不要因单条标题就极端改变结论，也不要编造资讯正文。",
        "- 缺少可用资讯时，按技术面、量价与公告计划判断即可，并在 data_notes 中注明资讯缺失。",
        "- 不要输出任何 JSON 之外的内容。",
    ]
    if radar_mode:
        lines += [
            "",
            "【本次任务特别说明：全市场机会雷达】",
            "该股票不在用户自选列表中，用户当前未持有，且这是系统全市场扫描发现的机会，用户希望知道“现在是否值得立即关注买入、最合适的参考买入价是多少”。请额外遵守：",
            "- 你不是在写常规持仓复盘，而是在做“买点筛查”：只有当技术面、量价、风险回报与当前价位综合合适时才给 BUY；若当前价高于合理买入区，或需要等待回踩/确认，请给 WATCH，并在 buy_plan 中给出清晰的等待买入区，不要为了给方向而勉强给 BUY。",
            "- buy_plan.zone_low / zone_high 必须给出“可执行的买入区间”（不是遥远的历史低点）；如果当前价处于该区间，请在 summary 中明确写出“当前价处于买入区，参考买入价约 X.XX 元”。如果当前价高于买入区，请明确写出“当前价高于理想买入区，等待回踩 X.XX–X.XX 元”。",
            "- trigger 要写成下一交易时段可执行的触发/失效条件（例如回踩企稳、放量突破、跌破某价取消），并考虑 T+1。",
            "- risks 必须包含对短线追高、T+1、波动率或数据局限的提示；不要因为扫描命中就夸大机会。",
        ]
    return SYSTEM_PROMPT, "\n".join(lines)


# ---------------------------------------------------------------------------
# AI 结果归一化
# ---------------------------------------------------------------------------


_ACTION_ALIASES = {
    "BUY": "BUY", "STRONG_BUY": "BUY", "STRONGBUY": "BUY", "ADD": "BUY",
    "买入": "BUY", "买": "BUY", "加仓": "BUY", "增持": "BUY", "强烈买入": "BUY",
    "SELL": "SELL", "STRONG_SELL": "SELL", "STRONGSELL": "SELL", "REDUCE": "SELL",
    "卖出": "SELL", "卖": "SELL", "减仓": "SELL", "清仓": "SELL", "止损": "SELL", "强烈卖出": "SELL",
    "HOLD": "HOLD", "持有": "HOLD", "持仓": "HOLD", "继续持有": "HOLD",
    "WATCH": "WATCH", "WAIT": "WATCH", "观望": "WATCH", "等待": "WATCH", "中性": "WATCH", "暂不操作": "WATCH",
}


def _normalize_action(value: Any, default: str) -> str:
    if isinstance(value, str):
        key = value.strip().upper().replace(" ", "_").replace("-", "_")
        if key in _ACTION_ALIASES:
            return _ACTION_ALIASES[key]
        for token in ("STRONG_BUY", "STRONG_SELL", "BUY", "SELL", "HOLD", "WATCH", "WAIT"):
            if token in key:
                return _ACTION_ALIASES[token]
        raw = value.strip()
        if raw in _ACTION_ALIASES:
            return _ACTION_ALIASES[raw]
        for cn, act in (("买入", "BUY"), ("加仓", "BUY"), ("增持", "BUY"), ("卖出", "SELL"),
                        ("减仓", "SELL"), ("清仓", "SELL"), ("止损", "SELL"), ("持有", "HOLD"),
                        ("观望", "WATCH"), ("等待", "WATCH")):
            if cn in raw:
                return act
    return default


def _norm_patterns(value: Any, fallback: list[dict[str, str]]) -> list[dict[str, str]]:
    out: list[dict[str, str]] = []
    if isinstance(value, list):
        for item in value:
            if len(out) >= 5:
                break
            if isinstance(item, dict):
                title = _clean_str(item.get("title") or item.get("name") or item.get("pattern"), "", 60)
                detail = _clean_str(item.get("detail") or item.get("description") or item.get("desc"), "", 400)
                if detail or title:
                    out.append({"title": title or "规律", "detail": detail or title})
            elif isinstance(item, str) and item.strip():
                out.append({"title": "观察", "detail": item.strip()[:400]})
    return out or fallback


def _norm_str_list(value: Any, fallback: list[str], max_items: int = 6, max_chars: int = 300) -> list[str]:
    out: list[str] = []
    if isinstance(value, list):
        for item in value:
            if len(out) >= max_items:
                break
            if isinstance(item, dict):
                item = item.get("text") or item.get("detail") or item.get("title") or ""
            text = _clean_str(item, "", max_chars)
            if text:
                out.append(text)
    elif isinstance(value, str) and value.strip():
        out = [value.strip()[:max_chars]]
    return out or list(fallback)


def _norm_levels(value: Any, fallback: dict[str, list[float]]) -> dict[str, list[float]]:
    out: dict[str, list[float]] = {}
    if isinstance(value, dict):
        for key in ("support", "resistance"):
            raw = value.get(key)
            nums: list[float] = []
            if isinstance(raw, list):
                for item in raw:
                    f = _price(item)
                    if f is not None and not any(abs(f - n) < 0.005 for n in nums):
                        nums.append(round(f, 2))
            if key == "support":
                nums = sorted(nums, reverse=True)[:4]
            else:
                nums = sorted(nums)[:4]
            out[key] = nums or list(fallback.get(key) or [])
    else:
        out = {"support": list(fallback.get("support") or []), "resistance": list(fallback.get("resistance") or [])}
    return out


def _norm_plan(value: Any, fallback: dict[str, Any], keys: tuple[str, ...]) -> dict[str, Any]:
    base = {k: fallback.get(k) for k in keys}
    if not isinstance(value, dict):
        return base
    for key in keys:
        if key == "trigger":
            base[key] = _clean_str(value.get(key), base.get("trigger") or "", 400) or (base.get("trigger") or "")
        else:
            if key in value and value.get(key) is not None:
                f = _price(value.get(key))
                base[key] = round(f, 2) if f is not None else base.get(key)
    low, high = base.get("zone_low"), base.get("zone_high")
    if low is not None and high is not None and low > high:
        base["zone_low"], base["zone_high"] = high, low
    return base


def normalize_ai_report(obj: Any, fallback: dict[str, Any]) -> dict[str, Any]:
    """把模型返回的 JSON 归一化为契约结构；缺失字段用本地规则结果补齐。"""
    if not isinstance(obj, dict):
        raise AIReportFormatError("AI 返回内容不是 JSON 对象")
    raw: dict[str, Any] = obj
    if "action" not in raw and "summary" not in raw:
        for key in ("report", "data", "result", "analysis"):
            nested = raw.get(key)
            if isinstance(nested, dict) and ("action" in nested or "summary" in nested):
                raw = nested
                break
    action = _normalize_action(raw.get("action"), str(fallback.get("action") or "WATCH"))
    confidence = _confidence(raw.get("confidence"), int(fallback.get("confidence") or 55))
    patterns = _norm_patterns(raw.get("patterns"), list(fallback.get("patterns") or []))
    levels = _norm_levels(raw.get("key_levels"), fallback.get("key_levels") or {})
    buy_keys = ("zone_low", "zone_high", "trigger", "stop_loss", "take_profit")
    sell_keys = ("zone_low", "zone_high", "trigger")
    buy_plan = _norm_plan(raw.get("buy_plan"), fallback.get("buy_plan") or {}, buy_keys)
    sell_plan = _norm_plan(raw.get("sell_plan"), fallback.get("sell_plan") or {}, sell_keys)
    # 基本合理性修正
    if buy_plan.get("stop_loss") is not None and buy_plan.get("zone_low") is not None:
        if buy_plan["stop_loss"] >= buy_plan["zone_low"]:
            buy_plan["stop_loss"] = round(max(0.01, buy_plan["zone_low"] * 0.96), 2)
    if buy_plan.get("take_profit") is not None and buy_plan.get("zone_low") is not None:
        if buy_plan["take_profit"] <= buy_plan["zone_low"]:
            buy_plan["take_profit"] = round(buy_plan["zone_low"] * 1.08, 2)
    result = {
        "action": action,
        "confidence": confidence,
        "horizon": _clean_str(raw.get("horizon"), str(fallback.get("horizon") or "短线 1-3 个交易日 / 波段 1-4 周"), 80),
        "summary": _clean_str(raw.get("summary"), str(fallback.get("summary") or ""), 900),
        "trend": _clean_str(raw.get("trend"), str(fallback.get("trend") or ""), 700),
        "patterns": patterns,
        "key_levels": levels,
        "buy_plan": buy_plan,
        "sell_plan": sell_plan,
        "risks": _norm_str_list(raw.get("risks"), list(fallback.get("risks") or []), 6, 300),
        "watch_points": _norm_str_list(raw.get("watch_points"), list(fallback.get("watch_points") or []), 6, 300),
        "data_notes": _clean_str(raw.get("data_notes"), str(fallback.get("data_notes") or ""), 500),
    }
    if not result["summary"]:
        result["summary"] = str(fallback.get("summary") or "AI 未返回摘要，请结合指标与风险提示自行判断。")
    return result
