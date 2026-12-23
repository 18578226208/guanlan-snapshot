"""东方财富公开行情接口封装 + 各市场交易时段判断。仅标准库。"""

from __future__ import annotations

import json
import logging
import math
import time
import http.client
import html
import re
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass
from datetime import date, datetime, time as dtime, timedelta
from typing import Any

from .util import (
    BEIJING_TZ,
    HK_TZ,
    MARKET_CURRENCY,
    MARKET_LABEL,
    MARKET_TZ,
    US_TZ,
    fmt_amount,
    fmt_ts,
    fmt_volume,
    tz_for_market,
    tz_label_for_market,
    to_float,
    to_int,
)

logger = logging.getLogger("stockwatch.market")

UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)
HEADERS = {
    "User-Agent": UA,
    "Referer": "https://quote.eastmoney.com/",
    "Accept": "application/json,text/plain,*/*",
}

SEARCH_URL = "https://searchapi.eastmoney.com/api/suggest/get"
QUOTE_URL = "https://push2.eastmoney.com/api/qt/ulist.np/get"
CLIST_URL = "https://push2.eastmoney.com/api/qt/clist/get"
KLINE_URL = "https://push2his.eastmoney.com/api/qt/stock/kline/get"
TENCENT_KLINE_URLS = (
    # 腾讯财经代理域名：web.ifzq.gtimg.cn 在高频请求时可能返回 501/WAF，先走代理域更稳
    "https://proxy.finance.qq.com/ifzqgtimg/appstock/app/fqkline/get",
    "https://web.ifzq.gtimg.cn/appstock/app/fqkline/get",
)
TRENDS_URL = "https://push2.eastmoney.com/api/qt/stock/trends2/get"
ANN_URL = "https://np-anotice-stock.eastmoney.com/api/security/ann"
NEWS_SEARCH_URL = "https://search-api-web.eastmoney.com/search/jsonp"
SEARCH_TOKEN = "D43BF722C8E33BDC906FB84D85E326E8"

QUOTE_FIELDS = (
    "f12,f13,f14,f1,f2,f3,f4,f5,f6,f7,f8,f9,f10,f15,f16,f17,f18,f20,f21,f23,"
    "f24,f25,f22,f11,f62,f115,f124,f152"
)

ALLOWED_CLASSIFY = {"AStock", "HK", "UsStock", "Fund", "Index"}

_eastmoney_kline_block_until = 0.0
_eastmoney_quote_block_until = 0.0

# 资讯“重要”关键词（只用于打标与是否触发临时 AI 复评，不代表利好/利空判断）
NEWS_MATERIAL_KEYWORDS = (
    "立案", "调查", "处罚", "警示", "退市", "风险提示", "诉讼", "仲裁", "起诉", "制裁",
    "出口管制", "禁令", "涉军", "冻结", "质押", "违规", "问询", "监管", "减持", "增持",
    "回购", "中标", "重大合同", "合同", "订单", "业绩预告", "业绩快报", "预增", "预减",
    "预亏", "扭亏", "分红", "派息", "权益分派", "利润分配", "除权除息", "收购", "重组", "并购", "定增", "非公开发行", "可转债",
    "控制权", "举牌", "停牌", "复牌", "终止", "股权激励", "员工持股", "注销", "投产",
    "获批", "涨价", "提价", "降价", "商誉", "担保", "权益变动", "分拆", "注册",
    "年度报告", "半年度报告", "季度报告", "财报", "亏损", "营收", "净利",
)
NEWS_ROUTINE_KEYWORDS = (
    "翌日披露", "董事会会议", "股东大会", "法律意见", "独立董事", "监事会", "公司章程",
    "信息披露", "投资者关系", "网上说明会", "业绩说明会", "招募说明书", "上市公告书",
)


class MarketDataError(RuntimeError):
    """行情抓取失败的友好错误。"""


def _request_json(
    url: str,
    *,
    timeout: float = 10.0,
    retries: int = 2,
    headers: dict[str, str] | None = None,
) -> dict[str, Any]:
    last_err: Exception | None = None
    for attempt in range(retries + 1):
        req = urllib.request.Request(url, headers=headers or HEADERS, method="GET")
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                raw = resp.read()
            text = raw.decode("utf-8", errors="replace")
            data = json.loads(text)
            if not isinstance(data, dict):
                raise MarketDataError("行情数据格式异常")
            return data
        except urllib.error.HTTPError as exc:
            last_err = exc
            if exc.code < 500 and exc.code != 429:
                break
        except (urllib.error.URLError, TimeoutError, OSError, http.client.HTTPException, json.JSONDecodeError, ValueError) as exc:
            last_err = exc
        if attempt < retries:
            time.sleep(0.45 + 0.45 * attempt)
    if isinstance(last_err, urllib.error.HTTPError):
        raise MarketDataError(f"行情接口返回 HTTP {last_err.code}") from last_err
    if isinstance(last_err, (TimeoutError,)):
        raise MarketDataError("行情接口请求超时") from last_err
    if isinstance(last_err, urllib.error.URLError):
        reason = getattr(last_err, "reason", last_err)
        raise MarketDataError(f"无法连接行情数据源：{str(reason)[:120]}") from last_err
    if isinstance(last_err, (OSError, http.client.HTTPException)):
        raise MarketDataError(f"行情数据源连接中断：{type(last_err).__name__}") from last_err
    raise MarketDataError(f"行情数据解析失败：{str(last_err)[:120]}") from last_err


# ---------------------------------------------------------------------------
# 市场归属 / 交易时段
# ---------------------------------------------------------------------------


def infer_market(secid: str, classify: str = "") -> str:
    prefix = str(secid).split(".", 1)[0]
    if prefix in ("0", "1"):
        return "A"
    if prefix in ("116", "124"):
        return "HK"
    if prefix in ("105", "106", "107", "100", "153"):
        return "US"
    if classify in ("AStock", "Fund"):
        return "A"
    if classify == "HK":
        return "HK"
    if classify == "UsStock":
        return "US"
    return "OTHER"


def infer_exchange(secid: str, market: str) -> str:
    prefix = str(secid).split(".", 1)[0]
    code = str(secid).split(".", 1)[-1]
    if market == "A":
        if prefix == "1":
            return "SH"
        if code.startswith(("4", "8", "92")):
            return "BJ"
        return "SZ"
    if market == "HK":
        return "HK"
    if market == "US":
        return "US"
    return "OTHER"


def market_label_for(secid: str, market: str, classify: str = "") -> str:
    prefix = str(secid).split(".", 1)[0]
    code = str(secid).split(".", 1)[-1]
    if market == "A":
        if classify == "Index":
            return "指数"
        if classify == "Fund":
            return "沪基" if prefix == "1" else "深基"
        if prefix == "1":
            return "沪A" if code.startswith("6") else "沪市"
        if code.startswith(("4", "8", "92")):
            return "北A"
        return "深A" if code.startswith(("00", "30")) else "深市"
    if market == "HK":
        return "港股"
    if market == "US":
        return "美股"
    return "其他"


@dataclass
class MarketClock:
    market: str
    tz: Any
    now_local: datetime
    is_trading_day: bool
    phase: str
    status_text: str
    is_open: bool
    open_dt: datetime | None
    close_dt: datetime | None
    lunch_start: datetime | None = None
    lunch_end: datetime | None = None

    def minutes_to_close(self) -> float | None:
        if not self.is_open or self.close_dt is None:
            return None
        return max(0.0, (self.close_dt - self.now_local).total_seconds() / 60.0)


def market_clock(market: str, now: float | None = None) -> MarketClock:
    ts = time.time() if now is None else float(now)
    if market not in ("A", "HK", "US"):
        local = datetime.fromtimestamp(ts, tz=BEIJING_TZ)
        return MarketClock(
            market="OTHER", tz=BEIJING_TZ, now_local=local, is_trading_day=False,
            phase="closed", status_text="跟踪", is_open=False, open_dt=None, close_dt=None,
        )
    tz = MARKET_TZ[market]
    local = datetime.fromtimestamp(ts, tz=tz)
    weekday = local.weekday()
    is_trading_day = weekday < 5
    day = local.date()
    if market == "A":
        open_t, close_t = dtime(9, 30), dtime(15, 0)
        lunch_start_t, lunch_end_t = dtime(11, 30), dtime(13, 0)
        auction_start, auction_end = dtime(9, 15), dtime(9, 25)
    elif market == "HK":
        open_t, close_t = dtime(9, 30), dtime(16, 0)
        lunch_start_t, lunch_end_t = dtime(12, 0), dtime(13, 0)
        auction_start = auction_end = None
    else:
        open_t, close_t = dtime(9, 30), dtime(16, 0)
        lunch_start_t = lunch_end_t = None
        auction_start = auction_end = None
    open_dt = datetime.combine(day, open_t, tzinfo=tz)
    close_dt = datetime.combine(day, close_t, tzinfo=tz)
    lunch_start = datetime.combine(day, lunch_start_t, tzinfo=tz) if lunch_start_t else None
    lunch_end = datetime.combine(day, lunch_end_t, tzinfo=tz) if lunch_end_t else None

    if not is_trading_day:
        phase, text, is_open = "weekend", "休市（周末）", False
    elif local < open_dt:
        if auction_start and auction_end and auction_start <= local.time() < auction_end:
            phase, text, is_open = "auction", "集合竞价", False
        else:
            phase, text, is_open = "pre_open", "未开盘", False
    elif lunch_start and lunch_end and lunch_start <= local < lunch_end:
        phase, text, is_open = "lunch", "午间休市", False
    elif local < close_dt:
        phase, text, is_open = "open", "交易中", True
    else:
        phase, text, is_open = "closed", "已收盘", False
    return MarketClock(
        market=market, tz=tz, now_local=local, is_trading_day=is_trading_day,
        phase=phase, status_text=text, is_open=is_open,
        open_dt=open_dt, close_dt=close_dt, lunch_start=lunch_start, lunch_end=lunch_end,
    )


def market_status(market: str, now: float | None = None) -> dict[str, Any]:
    clock = market_clock(market, now)
    label = MARKET_LABEL.get(market, "其他")
    tz_label = tz_label_for_market(market)
    return {
        "market": market,
        "label": label,
        "is_open": bool(clock.is_open),
        "phase": clock.phase,
        "status_text": clock.status_text,
        "now": clock.now_local.strftime("%Y-%m-%d %H:%M"),
        "tz": getattr(clock.tz, "key", "Asia/Shanghai"),
        "tz_label": tz_label,
        "is_trading_day": bool(clock.is_trading_day),
    }


def all_market_status(now: float | None = None) -> dict[str, dict[str, Any]]:
    return {m: market_status(m, now) for m in ("A", "HK", "US")}


def minutes_to_close(market: str, now: float | None = None) -> float | None:
    return market_clock(market, now).minutes_to_close()


def is_after_close_for(market: str, trade_date: str, delay_minutes: int, now: float | None = None) -> bool:
    """判断当前时间是否已经越过 trade_date 的收盘 + 延迟（用于收盘深度复盘）。

    周末/下一交易日盘前会返回 True；若 trade_date 是今天且尚未到收盘+延迟则 False。
    """
    if market not in ("A", "HK", "US"):
        return False
    clock = market_clock(market, now)
    try:
        d = date.fromisoformat(str(trade_date)[:10])
    except ValueError:
        return False
    close_t = dtime(15, 0) if market == "A" else dtime(16, 0)
    close_dt = datetime.combine(d, close_t, tzinfo=clock.tz) + timedelta(minutes=max(0, int(delay_minutes)))
    return clock.now_local >= close_dt


# ---------------------------------------------------------------------------
# 行情
# ---------------------------------------------------------------------------


def _texts(price: float | None, market: str) -> dict[str, Any]:
    currency, symbol = MARKET_CURRENCY.get(market, MARKET_CURRENCY["OTHER"])
    return {"currency": currency, "currency_symbol": symbol}


def build_quote(
    raw: dict[str, Any],
    secid: str,
    market: str,
    classify: str = "",
) -> dict[str, Any]:
    code = str(raw.get("f12") or secid.split(".", 1)[-1])
    ts = to_int(raw.get("f124"))
    if ts is not None and ts <= 0:
        ts = None
    tz = tz_for_market(market)
    ts_text = fmt_ts(ts, tz, "%m-%d %H:%M") if ts else "—"
    trade_date = datetime.fromtimestamp(ts, tz=tz).strftime("%Y-%m-%d") if ts else None
    price = to_float(raw.get("f2"))
    volume = to_float(raw.get("f5"))
    amount = to_float(raw.get("f6"))
    quote: dict[str, Any] = {
        "secid": secid,
        "code": code,
        "name": str(raw.get("f14") or code),
        "market": market,
        "classify": classify,
        "price": price,
        "change": to_float(raw.get("f4")),
        "pct": to_float(raw.get("f3")),
        "open": to_float(raw.get("f17")),
        "high": to_float(raw.get("f15")),
        "low": to_float(raw.get("f16")),
        "prev_close": to_float(raw.get("f18")),
        "volume": volume,
        "amount": amount,
        "amplitude": to_float(raw.get("f7")),
        "turnover": to_float(raw.get("f8")),
        "volume_ratio": to_float(raw.get("f10")),
        "pe": to_float(raw.get("f9")),
        "pe_ttm": to_float(raw.get("f115")),
        "pb": to_float(raw.get("f23")),
        "market_cap": to_float(raw.get("f20")),
        "float_cap": to_float(raw.get("f21")),
        "main_inflow": to_float(raw.get("f62")),
        "ret_60d": to_float(raw.get("f24")),
        "ret_ytd": to_float(raw.get("f25")),
        "speed": to_float(raw.get("f22")),
        "ts": ts,
        "ts_text": ts_text,
        "trade_date": trade_date,
        "stale": price is None or ts is None,
        "volume_text": fmt_volume(volume, market),
        "amount_text": fmt_amount(amount),
        "updated_label": ts_text,
        "tz_label": tz_label_for_market(market),
    }
    quote.update(_texts(price, market))
    return quote


def apply_staleness(
    quote: dict[str, Any] | None,
    status: dict[str, Any],
    fresh_seconds: int,
    now: float | None = None,
) -> dict[str, Any] | None:
    """按当前市场状态与新鲜度阈值标记 stale；返回新 dict，不修改缓存。"""
    if quote is None:
        return None
    out = dict(quote)
    if out.get("price") is None or out.get("ts") is None:
        out["stale"] = True
        return out
    ts_val = float(out["ts"])
    ts_now = time.time() if now is None else float(now)
    age = ts_now - ts_val
    out["age_seconds"] = max(0, int(round(age)))
    out["stale"] = bool(status.get("is_open") and age > max(10, int(fresh_seconds)))
    return out


def fetch_quotes(secids: list[str], meta: dict[str, dict[str, Any]] | None = None) -> dict[str, dict[str, Any]]:
    """批量拉取行情。东财主源失败时自动切换腾讯行情备用源。"""
    global _eastmoney_quote_block_until
    unique = [s for s in dict.fromkeys(secids) if s]
    result: dict[str, dict[str, Any]] = {}
    meta = meta or {}
    for start in range(0, len(unique), 40):
        chunk = unique[start:start + 40]
        em_error: Exception | None = None
        got: set[str] = set()
        if time.time() >= _eastmoney_quote_block_until:
            params = {
                "fltt": "2",
                "invt": "2",
                "fields": QUOTE_FIELDS,
                "secids": ",".join(chunk),
            }
            url = QUOTE_URL + "?" + urllib.parse.urlencode(params, safe=",")
            try:
                payload = _request_json(url, timeout=6.0, retries=1)
            except MarketDataError as exc:
                em_error = exc
                _eastmoney_quote_block_until = time.time() + 60.0
                logger.warning("东财行情不可用，切换腾讯备用源: %s", exc)
                payload = {}
            data = payload.get("data") if isinstance(payload, dict) else None
            diff = data.get("diff") if isinstance(data, dict) else None
            if isinstance(diff, dict):
                diff = list(diff.values())
            if isinstance(diff, list):
                for raw in diff:
                    if not isinstance(raw, dict):
                        continue
                    prefix = raw.get("f13")
                    code = raw.get("f12")
                    if prefix is None or code is None:
                        continue
                    secid = f"{prefix}.{code}"
                    if secid not in chunk:
                        continue
                    info = meta.get(secid) or {}
                    market = info.get("market") or infer_market(secid)
                    classify = info.get("classify") or ""
                    result[secid] = build_quote(raw, secid, market, classify)
                    got.add(secid)
        missing = [s for s in chunk if s not in got]
        if missing:
            try:
                result.update(_fetch_quotes_tencent(missing, meta))
            except MarketDataError as exc:
                if not got:
                    raise (em_error or exc)
                logger.warning("部分行情备用源也失败: %s", exc)
    return result


def fetch_a_share_ranked(limit: int = 60, main_board_only: bool = False) -> list[dict[str, Any]]:
    """按成交额从高到低获取 A 股榜单（用于全市场机会雷达的机会池）。

    返回按成交额排序的 quote dict 列表（含 secid/code/name/price/pct/...）。
    main_board_only=True 时只取沪深主板（fs=m:0+t:6,m:1+t:2），排除创业板/科创板；
    默认包含创业板/科创板；始终不包含北交所、B 股、基金、指数。
    """
    count = max(20, min(120, int(limit)))
    fs = "m:0+t:6,m:1+t:2" if main_board_only else "m:0+t:6,m:0+t:80,m:1+t:2,m:1+t:23"
    params = {
        "pn": "1",
        "pz": str(count),
        "po": "1",
        "np": "1",
        "fltt": "2",
        "invt": "2",
        "fid": "f6",
        "fs": fs,
        "fields": QUOTE_FIELDS,
    }
    url = CLIST_URL + "?" + urllib.parse.urlencode(params, safe=",")
    payload = _request_json(url, timeout=10.0, retries=1)
    data = payload.get("data") if isinstance(payload, dict) else None
    diff = data.get("diff") if isinstance(data, dict) else None
    if isinstance(diff, dict):
        diff = list(diff.values())
    if not isinstance(diff, list):
        return []
    out: list[dict[str, Any]] = []
    seen: set[str] = set()
    for raw in diff:
        if not isinstance(raw, dict):
            continue
        prefix, code = raw.get("f13"), raw.get("f12")
        if prefix is None or code is None:
            continue
        secid = f"{prefix}.{code}"
        if secid in seen:
            continue
        name = str(raw.get("f14") or code)
        upper = name.upper()
        if "ST" in upper or "退" in name:
            continue
        quote = build_quote(raw, secid, "A", "AStock")
        if quote.get("price") is None or quote.get("price", 0) <= 0:
            continue
        seen.add(secid)
        out.append(quote)
        if len(out) >= count:
            break
    return out


def _tencent_symbol(secid: str) -> str | None:
    prefix, code = str(secid).split(".", 1)
    if prefix == "1":
        return f"sh{code}"
    if prefix == "0":
        return f"sz{code}"
    if prefix == "116":
        return f"hk{code}"
    if prefix in ("105", "106", "107"):
        return f"us{code}"
    return None


def _parse_tencent_timestamp(raw: str, market: str) -> int | None:
    text = str(raw or "").strip()
    if not text:
        return None
    tz = tz_for_market(market)
    for fmt in ("%Y%m%d%H%M%S", "%Y/%m/%d %H:%M:%S", "%Y-%m-%d %H:%M:%S"):
        try:
            return int(datetime.strptime(text, fmt).replace(tzinfo=tz).timestamp())
        except ValueError:
            continue
    return None


def _fetch_quotes_tencent(secids: list[str], meta: dict[str, dict[str, Any]]) -> dict[str, dict[str, Any]]:
    """腾讯批量行情备用源。字段位置因市场而异，只提取已验证的公共字段。"""
    mapping: dict[str, str] = {}
    symbols: list[str] = []
    for secid in secids:
        sym = _tencent_symbol(secid)
        if sym:
            mapping[secid] = sym
            symbols.append(sym)
    if not symbols:
        raise MarketDataError("该标的暂不支持备用行情源")
    result: dict[str, dict[str, Any]] = {}
    for start in range(0, len(symbols), 40):
        chunk = symbols[start:start + 40]
        url = "https://qt.gtimg.cn/q=" + ",".join(chunk)
        req = urllib.request.Request(url, headers={"User-Agent": UA, "Referer": "https://gu.qq.com/"})
        last_err: Exception | None = None
        text = ""
        for attempt in range(2):
            try:
                with urllib.request.urlopen(req, timeout=8.0) as resp:
                    raw = resp.read()
                text = raw.decode("gbk", errors="replace")
                break
            except Exception as exc:  # noqa: BLE001
                last_err = exc
                if attempt == 0:
                    time.sleep(0.5)
        if not text:
            raise MarketDataError(f"备用行情源连接失败：{type(last_err).__name__ if last_err else '空响应'}")
        for line in text.split(";"):
            line = line.strip()
            if not line or "=" not in line:
                continue
            key, _, value = line.partition("=")
            symbol = key.strip().removeprefix("v_")
            secid = next((sid for sid, sym in mapping.items() if sym == symbol), None)
            if not secid:
                continue
            body = value.strip().strip('"')
            f = body.split("~")
            if len(f) < 35:
                continue
            info = meta.get(secid) or {}
            market = info.get("market") or infer_market(secid)
            classify = info.get("classify") or ""
            code = str(secid).split(".", 1)[-1]
            ts = _parse_tencent_timestamp(f[30] if len(f) > 30 else "", market)
            price = to_float(f[3])
            volume = to_float(f[6])
            if market == "A":
                amount = (to_float(f[37]) or 0.0) * 10000.0 if to_float(f[37]) is not None else None
                pe = to_float(f[52]) if len(f) > 52 else None
                pe_ttm = to_float(f[39])
                pb = to_float(f[46])
                volume_ratio = to_float(f[49])
                mcap = (to_float(f[45]) or 0.0) * 1e8 if to_float(f[45]) is not None else None
                float_cap = (to_float(f[44]) or 0.0) * 1e8 if to_float(f[44]) is not None else None
            elif market == "HK":
                amount = to_float(f[37])
                pe = to_float(f[39])
                pe_ttm = None
                pb = to_float(f[47])
                volume_ratio = to_float(f[50])
                mcap = (to_float(f[45]) or 0.0) * 1e8 if to_float(f[45]) is not None else None
                float_cap = (to_float(f[44]) or 0.0) * 1e8 if to_float(f[44]) is not None else None
            else:
                amount = to_float(f[37])
                pe = to_float(f[39])
                pe_ttm = None
                pb = to_float(f[51]) if len(f) > 51 else None
                volume_ratio = None
                mcap = (to_float(f[45]) or 0.0) * 1e8 if to_float(f[45]) is not None else None
                float_cap = (to_float(f[44]) or 0.0) * 1e8 if to_float(f[44]) is not None else None
            raw_obj = {
                "f12": code, "f14": f[1] or code, "f2": price, "f3": to_float(f[32]),
                "f4": to_float(f[31]), "f5": volume, "f6": amount, "f7": to_float(f[43]),
                "f8": to_float(f[38]), "f9": pe, "f10": volume_ratio, "f15": to_float(f[33]),
                "f16": to_float(f[34]), "f17": to_float(f[5]), "f18": to_float(f[4]),
                "f20": mcap, "f21": float_cap, "f23": pb, "f24": None, "f25": None,
                "f22": None, "f115": pe_ttm, "f124": ts, "f62": None,
            }
            result[secid] = build_quote(raw_obj, secid, market, classify)
    if not result:
        raise MarketDataError("备用行情源未返回数据")
    return result


# ---------------------------------------------------------------------------
# K 线 / 分时 / 公告
# ---------------------------------------------------------------------------


def _parse_kline_row(row: str) -> dict[str, Any] | None:
    parts = str(row).split(",")
    if len(parts) < 8:
        return None
    close = to_float(parts[2])
    if close is None or close <= 0:
        return None
    return {
        "t": parts[0],
        "o": to_float(parts[1]),
        "h": to_float(parts[3]),
        "l": to_float(parts[4]),
        "c": close,
        "v": to_float(parts[5]),
        "a": to_float(parts[6]),
        "amp": to_float(parts[7]),
        "pct": to_float(parts[8]) if len(parts) > 8 else None,
        "turnover": to_float(parts[10]) if len(parts) > 10 else None,
    }


def _kline_row_from_arrays(
    stamp: str,
    open_v: Any,
    close_v: Any,
    high_v: Any,
    low_v: Any,
    volume_v: Any,
    amount_v: Any,
    prev_close: float | None,
) -> dict[str, Any] | None:
    o, c, h, l = to_float(open_v), to_float(close_v), to_float(high_v), to_float(low_v)
    if c is None or c <= 0:
        return None
    pct = ((c / prev_close - 1.0) * 100.0) if prev_close and prev_close > 0 else None
    amp = ((h - l) / prev_close * 100.0) if prev_close and prev_close > 0 and h is not None and l is not None else None
    return {
        "t": str(stamp)[:10],
        "o": o,
        "h": h,
        "l": l,
        "c": c,
        "v": to_float(volume_v),
        "a": to_float(amount_v),
        "amp": round(amp, 2) if amp is not None else None,
        "pct": round(pct, 2) if pct is not None else None,
        "turnover": None,
    }


def _fetch_kline_tencent(secid: str, limit: int) -> list[dict[str, Any]]:
    """腾讯 K 线备用源：A 股/港股前复权日线可用，字段少于东财。"""
    prefix, code = str(secid).split(".", 1)
    if prefix == "1":
        symbol = f"sh{code}"
    elif prefix == "0":
        symbol = f"sz{code}"
    elif prefix == "116":
        symbol = f"hk{code}"
    else:
        return []
    params = {"param": f"{symbol},day,,,{max(20, int(limit))},qfq"}
    query = urllib.parse.urlencode(params)
    last_err: MarketDataError | None = None
    for base in TENCENT_KLINE_URLS:
        try:
            payload = _request_json(
                base + "?" + query, timeout=12.0, retries=1,
                headers={"User-Agent": UA, "Referer": "https://gu.qq.com/"},
            )
        except MarketDataError as exc:
            last_err = exc
            continue
        data = payload.get("data") if isinstance(payload, dict) else None
        node = data.get(symbol) if isinstance(data, dict) else None
        if not isinstance(node, dict):
            continue
        rows = node.get("qfqday") or node.get("day") or []
        if not isinstance(rows, list):
            continue
        out: list[dict[str, Any]] = []
        prev_close: float | None = None
        for row in rows:
            if not isinstance(row, (list, tuple)) or len(row) < 6:
                continue
            bar = _kline_row_from_arrays(row[0], row[1], row[2], row[3], row[4], row[5], None, prev_close)
            if bar is None:
                continue
            out.append(bar)
            prev_close = bar["c"]
        if out:
            out.sort(key=lambda b: b["t"])
            return out[-limit:]
    if last_err is not None:
        raise last_err
    return []


def _fetch_kline_sina_a(secid: str, limit: int) -> list[dict[str, Any]]:
    """新浪 A 股日线（最后兜底）。

    说明：新浪该接口通常为不复权日线，且缺少成交额/换手率字段；仅在腾讯两个域名都失败时
    用于恢复走势与指标。成交量单位与腾讯（手）不同，但量比/均量比较不受影响。
    """
    prefix, code = str(secid).split(".", 1)
    if prefix == "1":
        symbol = f"sh{code}"
    elif prefix == "0":
        symbol = f"sz{code}"
    else:
        return []
    if not re.fullmatch(r"[0-9A-Za-z]{4,8}", code):
        return []
    params = {"symbol": symbol, "scale": "240", "ma": "no", "datalen": str(max(20, int(limit)))}
    url = (
        "https://money.finance.sina.com.cn/quotes_service/api/json_v2.php/"
        "CN_MarketData.getKLineData?" + urllib.parse.urlencode(params)
    )
    last_err: Exception | None = None
    text = ""
    for attempt in range(2):
        try:
            req = urllib.request.Request(
                url, headers={"User-Agent": UA, "Referer": "https://finance.sina.com.cn/"},
            )
            with urllib.request.urlopen(req, timeout=12.0) as resp:
                text = resp.read().decode("utf-8", errors="replace")
            break
        except Exception as exc:  # noqa: BLE001
            last_err = exc
            if attempt == 0:
                time.sleep(0.4)
    if not text:
        raise MarketDataError(f"新浪 A 股 K 线备用源失败：{type(last_err).__name__ if last_err else '空响应'}")
    try:
        rows = json.loads(text)
    except json.JSONDecodeError as exc:
        raise MarketDataError("新浪 A 股 K 线备用源数据解析失败") from exc
    if not isinstance(rows, list):
        return []
    parsed: list[dict[str, Any]] = []
    for row in rows:
        if not isinstance(row, dict):
            continue
        stamp = str(row.get("day") or "")[:10]
        if not stamp:
            continue
        parsed.append({
            "d": stamp, "o": row.get("open"), "h": row.get("high"), "l": row.get("low"),
            "c": row.get("close"), "v": row.get("volume"),
        })
    parsed.sort(key=lambda r: r["d"])
    out: list[dict[str, Any]] = []
    prev_close: float | None = None
    for row in parsed:
        bar = _kline_row_from_arrays(
            row["d"], row["o"], row["c"], row["h"], row["l"], row["v"], None, prev_close,
        )
        if bar is None:
            continue
        out.append(bar)
        prev_close = bar["c"]
    return out[-limit:]


def _fetch_kline_sina_us(secid: str, limit: int) -> list[dict[str, Any]]:
    """新浪美股日线备用源（含较长历史）。"""
    prefix, code = str(secid).split(".", 1)
    if prefix not in ("105", "106", "107") or not re.fullmatch(r"[A-Za-z0-9.\-]{1,12}", code):
        return []
    url = (
        "https://stock.finance.sina.com.cn/usstock/api/jsonp.php/var%20_"
        + code
        + "_=/US_MinKService.getDailyK?symbol="
        + urllib.parse.quote(code)
        + "&___qn=3"
    )
    req = urllib.request.Request(url, headers={"User-Agent": UA, "Referer": "https://stock.finance.sina.com.cn/"})
    last_err: Exception | None = None
    text = ""
    for attempt in range(2):
        try:
            with urllib.request.urlopen(req, timeout=15.0) as resp:
                text = resp.read().decode("utf-8", errors="replace")
            break
        except Exception as exc:  # noqa: BLE001
            last_err = exc
            if attempt == 0:
                time.sleep(0.5)
    if not text:
        raise MarketDataError(f"美股备用行情源失败：{type(last_err).__name__ if last_err else '空响应'}")
    start, end = text.find("(["), text.rfind("])")
    if start == -1 or end == -1:
        return []
    try:
        rows = json.loads(text[start + 1:end + 1])
    except json.JSONDecodeError as exc:
        raise MarketDataError("美股备用行情源数据解析失败") from exc
    if not isinstance(rows, list):
        return []
    parsed: list[dict[str, Any]] = []
    for row in rows:
        if not isinstance(row, dict):
            continue
        stamp = str(row.get("d") or "")[:10]
        if not stamp:
            continue
        parsed.append({
            "d": stamp, "o": row.get("o"), "c": row.get("c"), "h": row.get("h"),
            "l": row.get("l"), "v": row.get("v"), "a": row.get("a"),
        })
    parsed.sort(key=lambda r: r["d"])
    out: list[dict[str, Any]] = []
    prev_close: float | None = None
    for row in parsed:
        amount = to_float(row.get("a"))
        bar = _kline_row_from_arrays(
            row["d"], row["o"], row["c"], row["h"], row["l"], row["v"],
            amount if amount and amount > 0 else None, prev_close,
        )
        if bar is None:
            continue
        out.append(bar)
        prev_close = bar["c"]
    return out[-limit:]


def fetch_kline(secid: str, limit: int = 250, klt: int = 101, fqt: int = 1) -> list[dict[str, Any]]:
    """拉取日线。东财主源失败时自动切换腾讯（A/HK）或新浪（US）备用源。"""
    global _eastmoney_kline_block_until
    if klt != 101:
        # 备用源只实现日线；其他周期直接走东财
        _eastmoney_kline_block_until = 0.0
    original_error: Exception | None = None
    if klt != 101 or time.time() >= _eastmoney_kline_block_until:
        try:
            bars = _fetch_kline_eastmoney(secid, limit, klt, fqt)
            _eastmoney_kline_block_until = 0.0
            if bars or klt != 101:
                return bars
        except MarketDataError as exc:
            original_error = exc
            if klt == 101:
                _eastmoney_kline_block_until = time.time() + 180.0
                logger.warning("东财 K 线不可用，切换备用源: %s", exc)
    if klt != 101:
        raise original_error or MarketDataError("K 线获取失败")
    try:
        if str(secid).startswith(("105.", "106.", "107.")):
            bars = _fetch_kline_sina_us(secid, limit)
            if bars:
                return bars
        else:
            try:
                bars = _fetch_kline_tencent(secid, limit)
            except MarketDataError as exc:
                original_error = original_error or exc
                bars = []
            if bars:
                return bars
            try:
                bars = _fetch_kline_sina_a(secid, limit)
            except MarketDataError as exc:
                original_error = original_error or exc
                bars = []
            if bars:
                logger.warning("腾讯 K 线不可用，已切换新浪 A 股备用源: %s", secid)
                return bars
    except MarketDataError as exc:
        original_error = original_error or exc
    if original_error is not None:
        raise original_error
    raise MarketDataError("K 线数据为空")


def _fetch_kline_eastmoney(secid: str, limit: int = 250, klt: int = 101, fqt: int = 1) -> list[dict[str, Any]]:
    params = {
        "secid": secid,
        "klt": str(klt),
        "fqt": str(fqt),
        "lmt": str(int(limit)),
        "end": "20500101",
        "fields1": "f1,f2,f3,f4,f5,f6",
        "fields2": "f51,f52,f53,f54,f55,f56,f57,f58,f59,f60,f61",
    }
    url = KLINE_URL + "?" + urllib.parse.urlencode(params)
    payload = _request_json(url, timeout=12.0, retries=1)
    data = payload.get("data") if isinstance(payload, dict) else None
    if not isinstance(data, dict):
        return []
    klines = data.get("klines") or []
    if not isinstance(klines, list):
        return []
    bars: list[dict[str, Any]] = []
    for row in klines:
        bar = _parse_kline_row(row)
        if bar is not None:
            bars.append(bar)
    bars.sort(key=lambda b: b["t"])
    return bars


def aggregate_weekly(daily: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """把日线聚合为周线（ISO 周）；pct 相对上一周收盘。"""
    groups: list[list[dict[str, Any]]] = []
    keys: list[tuple[int, int]] = []
    for bar in daily:
        try:
            iso = date.fromisoformat(str(bar["t"])[:10]).isocalendar()
            key = (iso[0], iso[1])
        except (ValueError, TypeError):
            continue
        if not keys or keys[-1] != key:
            keys.append(key)
            groups.append([])
        groups[-1].append(bar)
    out: list[dict[str, Any]] = []
    prev_close: float | None = None
    for group in groups:
        if not group:
            continue
        closes = [b["c"] for b in group if b.get("c") is not None]
        if not closes:
            continue
        high = max(b["h"] for b in group if b.get("h") is not None) if any(b.get("h") is not None for b in group) else None
        low = min(b["l"] for b in group if b.get("l") is not None) if any(b.get("l") is not None for b in group) else None
        close = closes[-1]
        first = group[0]
        vol = sum(b.get("v") or 0 for b in group)
        amount = sum(b.get("a") or 0 for b in group)
        bar = {
            "t": str(group[-1]["t"]),
            "o": first.get("o"),
            "h": high,
            "l": low,
            "c": close,
            "v": round(vol, 2),
            "a": round(amount, 2),
            "pct": round((close / prev_close - 1) * 100, 2) if prev_close else None,
        }
        out.append(bar)
        prev_close = close
    return out


def fetch_intraday(secid: str) -> dict[str, Any]:
    try:
        data = _fetch_intraday_eastmoney(secid)
        if data.get("points"):
            return data
    except MarketDataError as exc:
        logger.debug("东财分时不可用 %s: %s", secid, exc)
        data = {"date": None, "prev_close": None, "points": []}
    try:
        fallback = _fetch_intraday_tencent(secid)
        if fallback.get("points"):
            return fallback
    except MarketDataError as exc:
        logger.debug("腾讯分时不可用 %s: %s", secid, exc)
    return data


def _fetch_intraday_eastmoney(secid: str) -> dict[str, Any]:
    params = {
        "secid": secid,
        "fields1": "f1,f2,f3,f4,f5,f6,f7,f8,f9,f10,f11,f12,f13",
        "fields2": "f51,f52,f53,f54,f55,f56,f57,f58",
        "ndays": "1",
        "iscr": "0",
    }
    url = TRENDS_URL + "?" + urllib.parse.urlencode(params)
    payload = _request_json(url, timeout=10.0, retries=2)
    data = payload.get("data") if isinstance(payload, dict) else None
    empty = {"date": None, "prev_close": None, "points": []}
    if not isinstance(data, dict):
        return empty
    trends = data.get("trends") or []
    if not isinstance(trends, list) or not trends:
        return empty
    raw_points: list[tuple[str, float, float | None, float | None]] = []
    for row in trends:
        parts = str(row).split(",")
        if len(parts) < 8:
            continue
        stamp = parts[0].strip()
        price = to_float(parts[2])
        if price is None:
            price = to_float(parts[1])
        if price is None:
            continue
        avg = to_float(parts[7])
        vol = to_float(parts[5])
        raw_points.append((stamp, price, avg, vol))
    if not raw_points:
        return empty
    dates = [p[0][:10] for p in raw_points if len(p[0]) >= 10]
    single_date = len(set(dates)) <= 1
    points: list[dict[str, Any]] = []
    for stamp, price, avg, vol in raw_points:
        if single_date:
            label = stamp[11:16] if len(stamp) >= 16 and " " in stamp else stamp
        else:
            label = stamp[5:16] if len(stamp) >= 16 else stamp
        points.append({
            "t": label,
            "price": round(price, 4),
            "avg": round(avg, 4) if avg is not None else None,
            "vol": round(vol, 2) if vol is not None else 0.0,
        })
    prev_close = to_float(data.get("preClose"))
    if prev_close is None or prev_close <= 0:
        prev_close = to_float(data.get("prePrice"))
    if prev_close is not None and prev_close <= 0:
        prev_close = None
    return {
        "date": dates[0] if dates else None,
        "prev_close": prev_close,
        "points": points,
    }


def _fetch_intraday_tencent(secid: str) -> dict[str, Any]:
    """腾讯分时备用源：仅 A 股/港股；把累计成交量换算为每分钟成交量。"""
    symbol = _tencent_symbol(secid)
    prefix = str(secid).split(".", 1)[0]
    if not symbol or prefix not in ("0", "1", "116"):
        return {"date": None, "prev_close": None, "points": []}
    url = "https://web.ifzq.gtimg.cn/appstock/app/minute/query?code=" + urllib.parse.quote(symbol)
    payload = _request_json(
        url, timeout=10.0, retries=1,
        headers={"User-Agent": UA, "Referer": "https://gu.qq.com/"},
    )
    data = payload.get("data") if isinstance(payload, dict) else None
    node = data.get(symbol) if isinstance(data, dict) else None
    if not isinstance(node, dict):
        return {"date": None, "prev_close": None, "points": []}
    minute = node.get("data") if isinstance(node.get("data"), dict) else {}
    rows = minute.get("data") or []
    raw_date = str(minute.get("date") or "")
    date_text = f"{raw_date[:4]}-{raw_date[4:6]}-{raw_date[6:8]}" if len(raw_date) == 8 else None
    prev_close = None
    qt = node.get("qt")
    if isinstance(qt, dict):
        qt_symbol = qt.get(symbol)
        if isinstance(qt_symbol, list) and len(qt_symbol) > 4:
            prev_close = to_float(qt_symbol[4])
    points: list[dict[str, Any]] = []
    prev_cum_vol = 0.0
    for row in rows:
        parts = str(row).split()
        if len(parts) < 3:
            continue
        raw_t, price_s, cum_vol_s = parts[0], parts[1], parts[2]
        price = to_float(price_s)
        cum_vol = to_float(cum_vol_s)
        if price is None:
            continue
        cum_vol = cum_vol or 0.0
        delta = max(0.0, cum_vol - prev_cum_vol) if cum_vol >= prev_cum_vol else cum_vol
        prev_cum_vol = cum_vol
        avg = None
        if len(parts) >= 4:
            amount = to_float(parts[3])
            shares = cum_vol * (100.0 if prefix in ("0", "1") else 1.0)
            if amount is not None and shares > 0:
                avg = round(amount / shares, 4)
        t = raw_t if ":" in raw_t else (f"{raw_t[:2]}:{raw_t[2:4]}" if len(raw_t) >= 4 else raw_t)
        # 过滤盘前/盘后与集合竞价时段，只保留连续竞价时段，避免图表出现异常尾部点
        if ":" in t:
            if t < "09:30":
                continue
            if prefix in ("0", "1") and t > "15:00":
                continue
            if prefix == "116" and t > "16:00":
                continue
        points.append({"t": t, "price": round(price, 4), "avg": avg, "vol": round(delta, 2)})
    return {"date": date_text, "prev_close": prev_close, "points": points}


def _strip_markup(text: Any, limit: int = 220) -> str:
    s = html.unescape(re.sub(r"<[^>]+>", "", str(text or "")))
    s = re.sub(r"\s+", " ", s).strip()
    return s[:limit]


def _parse_beijing_time(value: Any) -> int | None:
    raw = str(value or "").strip()
    if not raw:
        return None
    m = re.match(r"(\d{4})-(\d{2})-(\d{2})(?:[ T](\d{2}):(\d{2})(?::(\d{2}))?)?", raw)
    if not m:
        return None
    try:
        dt = datetime(
            int(m.group(1)), int(m.group(2)), int(m.group(3)),
            int(m.group(4) or 0), int(m.group(5) or 0), int(m.group(6) or 0),
            tzinfo=BEIJING_TZ,
        )
        return int(dt.timestamp())
    except (ValueError, TypeError):
        return None


def classify_news_material(kind: str, title: str, summary: str = "") -> bool:
    """资讯重要度打标：只用于“重要”徽标与是否触发临时 AI 复评，不判断利好/利空。

    - 公告看标题；例行公告（股东大会/翌日披露/法律意见等）不算重要；
    - 媒体资讯要求关键词出现在标题中（正文顺带提及不算），减少指数/ETF 成分股提及误报。
    """
    text = str(title or "")
    if not text:
        return False
    if any(word in text for word in NEWS_ROUTINE_KEYWORDS):
        return False
    return any(word in text for word in NEWS_MATERIAL_KEYWORDS)


def _announcement_items(code: str, limit: int = 8) -> list[dict[str, Any]]:
    """东方财富公告：返回带摘要/链接的资讯条目（A 股）。"""
    params = {
        "sr": "-1",
        "page_size": str(max(1, min(20, int(limit)))),
        "page_index": "1",
        "ann_type": "A",
        "client_source": "web",
        "stock_list": str(code),
    }
    url = ANN_URL + "?" + urllib.parse.urlencode(params)
    payload = _request_json(url, timeout=8.0, retries=0)
    data = payload.get("data") if isinstance(payload, dict) else None
    items = data.get("list") if isinstance(data, dict) else None
    if not isinstance(items, list):
        return []
    out: list[dict[str, Any]] = []
    for item in items[:limit]:
        if not isinstance(item, dict):
            continue
        title = str(item.get("title") or item.get("title_ch") or "").strip()[:160]
        if not title:
            continue
        art_code = str(item.get("art_code") or "").strip()
        raw_dt = str(item.get("display_time") or item.get("notice_date") or "")
        published_ts = _parse_beijing_time(raw_dt)
        date_text = str(item.get("notice_date") or raw_dt)[:10]
        columns = item.get("columns")
        col_names = [
            str(c.get("column_name") or "").strip()
            for c in (columns if isinstance(columns, list) else [])
            if isinstance(c, dict) and c.get("column_name")
        ]
        summary = _strip_markup(" / ".join(col_names), 120)
        if published_ts:
            published_text = fmt_ts(published_ts, tz=BEIJING_TZ, fmt="%m-%d %H:%M")
        else:
            published_text = date_text
        url_detail = (
            f"https://data.eastmoney.com/notices/detail/{code}/{art_code}.html" if art_code else ""
        )
        out.append({
            "news_id": f"ann:{art_code}" if art_code else f"ann:{title[:80]}",
            "kind": "announcement",
            "title": title,
            "summary": summary,
            "source": "公司公告",
            "url": url_detail,
            "published_ts": int(published_ts or 0),
            "published_text": published_text,
            "material": classify_news_material("announcement", title, summary),
        })
    return out


def fetch_announcements(code: str, market: str, limit: int = 5) -> list[dict[str, str]]:
    """兼容旧调用：只返回 title/date 的公告标题。"""
    if market != "A":
        return []
    try:
        items = _announcement_items(code, limit)
    except MarketDataError as exc:
        logger.debug("公告获取失败 %s: %s", code, exc)
        return []
    out: list[dict[str, str]] = []
    for it in items[:limit]:
        date_text = str(it.get("published_text") or "")[:10]
        if it.get("published_ts"):
            date_text = fmt_ts(int(it["published_ts"]), tz=BEIJING_TZ, fmt="%Y-%m-%d")
        out.append({"title": str(it.get("title") or "")[:160], "date": date_text})
    return out


def _news_search_items(name: str, code: str, limit: int = 8) -> list[dict[str, Any]]:
    """东方财富财经资讯搜索（JSONP）。只保留标题直接提及该股的资讯，避免指数/ETF 提及噪音。"""
    keyword = str(name or code or "").strip()
    if not keyword:
        return []
    page_size = max(12, min(30, int(limit) * 3))
    param = {
        "uid": "",
        "keyword": keyword,
        "type": ["cmsArticleWebOld"],
        "client": "web",
        "clientType": "web",
        "clientVersion": "curr",
        "param": {
            "cmsArticleWebOld": {
                "searchScope": "default", "sort": "time", "pageIndex": 1,
                "pageSize": page_size, "preTag": "<em>", "postTag": "</em>",
            }
        },
    }
    url = (
        NEWS_SEARCH_URL + "?cb=cbx&param="
        + urllib.parse.quote(json.dumps(param, ensure_ascii=False, separators=(",", ":")))
    )
    req = urllib.request.Request(
        url, headers={"User-Agent": UA, "Referer": "https://so.eastmoney.com/"},
    )
    last_err: Exception | None = None
    text = ""
    for attempt in range(2):
        try:
            with urllib.request.urlopen(req, timeout=10.0) as resp:
                text = resp.read().decode("utf-8", errors="replace")
            break
        except Exception as exc:  # noqa: BLE001
            last_err = exc
            if attempt == 0:
                time.sleep(0.35)
    if not text:
        raise MarketDataError(f"资讯接口不可用：{type(last_err).__name__ if last_err else '空响应'}")
    start, end = text.find("("), text.rfind(")")
    if start == -1 or end <= start:
        raise MarketDataError("资讯接口返回格式异常")
    try:
        payload = json.loads(text[start + 1:end])
    except json.JSONDecodeError as exc:
        raise MarketDataError("资讯接口数据解析失败") from exc
    result = payload.get("result") if isinstance(payload, dict) else None
    rows = result.get("cmsArticleWebOld") if isinstance(result, dict) else None
    if not isinstance(rows, list):
        return []
    name_s = str(name or "")
    code_s = str(code or "")
    out: list[dict[str, Any]] = []
    seen: set[str] = set()
    for row in rows:
        if not isinstance(row, dict):
            continue
        title = _strip_markup(row.get("title"), 160)
        if not title:
            continue
        if name_s and name_s not in title and (not code_s or code_s not in title):
            continue
        url = str(row.get("url") or "").strip()
        if not url.startswith("http"):
            continue
        news_id = f"news:{row.get('code') or url}"
        if news_id in seen:
            continue
        raw_dt = str(row.get("date") or "")
        ts = _parse_beijing_time(raw_dt) or 0
        summary = _strip_markup(row.get("content"), 220)
        published_text = (
            fmt_ts(ts, tz=BEIJING_TZ, fmt="%m-%d %H:%M") if ts else raw_dt[:16]
        )
        seen.add(news_id)
        out.append({
            "news_id": news_id,
            "kind": "news",
            "title": title,
            "summary": summary,
            "source": _strip_markup(row.get("mediaName"), 30) or "东方财富资讯",
            "url": url,
            "published_ts": int(ts),
            "published_text": published_text,
            "material": classify_news_material("news", title, summary),
        })
        if len(out) >= limit:
            break
    return out


def fetch_stock_news(code: str, name: str, market: str = "A", limit: int = 8) -> list[dict[str, Any]]:
    """自选股资讯：公司公告 + 直接提及该股的财经资讯，按发布时间倒序。

    返回条目含：news_id/kind/title/summary/source/url/published_ts/published_text/material。
    仅 A 股；任一子源失败不影响另一子源；两个子源都失败时返回空列表（调用方保留缓存/旧数据）。
    """
    if market != "A":
        return []
    code = str(code or "").strip()
    name = str(name or "").strip()
    if not code:
        return []
    lim = max(4, min(12, int(limit)))
    items: list[dict[str, Any]] = []
    errors: list[str] = []
    try:
        items.extend(_announcement_items(code, lim))
    except Exception as exc:  # noqa: BLE001
        errors.append(f"公告:{type(exc).__name__}")
        logger.debug("公告资讯获取失败 %s: %s", code, exc)
    try:
        items.extend(_news_search_items(name, code, lim))
    except Exception as exc:  # noqa: BLE001
        errors.append(f"资讯:{type(exc).__name__}")
        logger.debug("财经资讯获取失败 %s: %s", code, exc)
    if not items and errors:
        logger.warning("自选股资讯两个来源均失败 %s（%s）", code, "，".join(errors))
        return []
    # 按 news_id 去重；同一条以发布时间更新者为准
    by_id: dict[str, dict[str, Any]] = {}
    for it in items:
        nid = str(it.get("news_id") or "")
        if not nid:
            continue
        old = by_id.get(nid)
        if old is None or int(it.get("published_ts") or 0) >= int(old.get("published_ts") or 0):
            by_id[nid] = it
    merged = sorted(
        by_id.values(),
        key=lambda x: (int(x.get("published_ts") or 0), str(x.get("news_id") or "")),
        reverse=True,
    )
    return merged


# ---------------------------------------------------------------------------
# 搜索
# ---------------------------------------------------------------------------


def search_stocks(query: str, limit: int = 10) -> list[dict[str, Any]]:
    q = str(query or "").strip()
    if not q:
        return []
    params = {
        "input": q,
        "type": "14",
        "token": SEARCH_TOKEN,
        "count": str(max(limit + 5, 15)),
    }
    url = SEARCH_URL + "?" + urllib.parse.urlencode(params)
    try:
        payload = _request_json(url, timeout=8.0, retries=1)
    except MarketDataError as exc:
        logger.warning("搜索接口不可用，尝试按代码推断: %s", exc)
        return _direct_search(q, limit)
    table = payload.get("QuotationCodeTable") if isinstance(payload, dict) else None
    rows = table.get("Data") if isinstance(table, dict) else None
    if not isinstance(rows, list):
        return []
    out: list[dict[str, Any]] = []
    seen: set[str] = set()
    for row in rows:
        if not isinstance(row, dict):
            continue
        classify = str(row.get("Classify") or "")
        if classify not in ALLOWED_CLASSIFY:
            continue
        secid = str(row.get("QuoteID") or "").strip()
        code = str(row.get("Code") or "").strip()
        name = str(row.get("Name") or code).strip()
        if not secid or "." not in secid or not code or secid in seen:
            continue
        seen.add(secid)
        market = infer_market(secid, classify)
        out.append({
            "secid": secid,
            "code": code,
            "name": name,
            "market": market,
            "market_label": market_label_for(secid, market, classify),
            "classify": classify,
            "exchange": infer_exchange(secid, market),
        })
        if len(out) >= limit:
            break
    # 代码/名称完全匹配优先
    q_lower = q.lower()
    out.sort(key=lambda r: (0 if (r["code"].lower() == q_lower or r["name"].lower() == q_lower) else 1))
    return out or _direct_search(q, limit)


def _direct_search(q: str, limit: int = 10) -> list[dict[str, Any]]:
    """搜索接口失败时按代码形态推断 secid，并用行情接口补名称。"""
    text = q.strip()
    candidates: list[tuple[str, str, str]] = []  # (secid, market, classify)
    if re.fullmatch(r"\d{6}", text):
        prefix = "1" if text[0] in "569" else "0"
        classify = "Fund" if text[0] in "15" else "AStock"
        candidates.append((f"{prefix}.{text}", "A", classify))
    elif re.fullmatch(r"\d{5}", text):
        candidates.append((f"116.{text}", "HK", "HK"))
    elif re.fullmatch(r"[A-Za-z][A-Za-z0-9.\-]{0,9}", text):
        candidates.append((f"105.{text.upper()}", "US", "UsStock"))
    else:
        return []
    out: list[dict[str, Any]] = []
    for secid, market, classify in candidates[:limit]:
        code = secid.split(".", 1)[-1]
        name = code
        try:
            quotes = fetch_quotes([secid], meta={secid: {"market": market, "classify": classify}})
            if secid in quotes:
                name = quotes[secid].get("name") or code
        except MarketDataError:
            pass
        out.append({
            "secid": secid, "code": code, "name": name, "market": market,
            "market_label": market_label_for(secid, market, classify),
            "classify": classify, "exchange": infer_exchange(secid, market),
        })
    return out
