"""本地 HTTP API + 静态前端服务。仅标准库。"""

from __future__ import annotations

import json
import logging
import mimetypes
import os
import re
import threading
import time
import urllib.parse
import hmac
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

from . import APP_NAME, __version__, engine, market
from .config import ConfigError, ConfigStore, public_config
from .db import Database
from .store import MarketStore
from .util import (
    beijing_now,
    compact_error,
    fmt_full,
    fmt_ts,
    rnd,
    to_float,
    today_beijing,
    truncate_text,
)
from .worker import Worker

logger = logging.getLogger("stockwatch.server")

SECID_RE = re.compile(r"^[0-9A-Za-z]{1,6}\.[A-Za-z0-9._\-]{1,18}$")
MAX_BODY_BYTES = 1_000_000


@dataclass
class AppContext:
    config_store: ConfigStore
    db: Database
    store: MarketStore
    worker: Worker
    root_dir: Path
    web_dir: Path
    access_token: str = ""
    started_at: float = field(default_factory=time.time)
    shutdown_requested: bool = False


class ApiError(Exception):
    def __init__(self, status: int, message: str):
        super().__init__(message)
        self.status = status
        self.message = message


# ---------------------------------------------------------------------------
# 序列化
# ---------------------------------------------------------------------------


def stock_public(stock: dict[str, Any]) -> dict[str, Any]:
    return {
        "secid": stock["secid"],
        "code": stock["code"],
        "name": stock["name"],
        "market": stock["market"],
        "classify": stock.get("classify") or "",
        "cost_price": to_float(stock.get("cost_price")),
        "shares": to_float(stock.get("shares")),
        "added_at": stock.get("added_at"),
    }


def analysis_public(analysis: dict[str, Any], full: bool = False) -> dict[str, Any]:
    out: dict[str, Any] = {
        "score": round(float(analysis.get("score") or 0.0), 1),
        "zone": analysis.get("zone") or "NEUTRAL",
        "strength": analysis.get("strength") or "normal",
        "action_text": analysis.get("action_text") or "中性",
        "ai_bias": round(float(analysis.get("ai_bias") or 0.0), 1),
        "ai_action": analysis.get("ai_action"),
        "computed_at": analysis.get("computed_at"),
    }
    if full:
        out["components"] = [
            {
                "key": c.get("key"), "label": c.get("label"),
                "score": round(float(c.get("score") or 0.0), 1), "detail": c.get("detail") or "",
            }
            for c in (analysis.get("components") or [])
        ]
        out["reasons"] = list(analysis.get("reasons") or [])
        out["ai_report_id"] = analysis.get("ai_report_id")
        out["risk_flags"] = list(analysis.get("risk_flags") or [])
    return out


def report_summary(row: dict[str, Any] | None) -> dict[str, Any] | None:
    if not row:
        return None
    return {
        "id": row.get("id"),
        "ts": row.get("ts"),
        "ts_text": fmt_ts(row.get("ts")),
        "trade_date": row.get("trade_date"),
        "source": row.get("source"),
        "model": row.get("model"),
        "trigger": row.get("trigger"),
        "action": row.get("action"),
        "confidence": row.get("confidence"),
        "summary": row.get("summary") or "",
        "price_at_review": row.get("price_at_review"),
    }


def report_full(row: dict[str, Any] | None) -> dict[str, Any] | None:
    if not row:
        return None
    out = report_summary(row) or {}
    payload: Any = {}
    try:
        payload = json.loads(row.get("payload") or "{}")
    except (json.JSONDecodeError, TypeError):
        payload = {}
    out.update({
        "payload": payload if isinstance(payload, dict) else {},
        "prompt_tokens": int(row.get("prompt_tokens") or 0),
        "completion_tokens": int(row.get("completion_tokens") or 0),
        "total_tokens": int(row.get("total_tokens") or 0),
        "cost": float(row.get("cost") or 0.0),
        "duration_ms": int(row.get("duration_ms") or 0),
        "error": row.get("error"),
    })
    return out


def signal_public(row: dict[str, Any]) -> dict[str, Any]:
    reasons: list[Any] = []
    try:
        parsed = json.loads(row.get("reasons") or "[]")
        if isinstance(parsed, list):
            reasons = [str(r) for r in parsed]
    except (json.JSONDecodeError, TypeError):
        reasons = []
    delivery: Any = None
    if row.get("delivery"):
        try:
            parsed = json.loads(row.get("delivery") or "[]")
            if isinstance(parsed, list):
                delivery = parsed
        except (json.JSONDecodeError, TypeError):
            delivery = None
    return {
        "id": row.get("id"),
        "ts": row.get("ts"),
        "ts_text": fmt_ts(row.get("ts")),
        "secid": row.get("secid"),
        "code": row.get("code") or "",
        "name": row.get("name") or "",
        "kind": row.get("kind") or "realtime",
        "action": row.get("action") or "BUY",
        "strength": row.get("strength") or "normal",
        "price": row.get("price"),
        "pct": row.get("pct"),
        "score": row.get("score"),
        "source": row.get("source") or "rule",
        "title": row.get("title") or "",
        "message": row.get("message") or "",
        "reasons": reasons,
        "report_id": row.get("report_id"),
        "notified": bool(row.get("notified")),
        "delivery": delivery,
    }


def usage_public(db: Database, cfg: dict[str, Any], now: float | None = None) -> dict[str, Any]:
    day = today_beijing(now)
    usage = db.usage_get(day)
    ai_cfg = cfg.get("ai") or {}
    call_limit = int(ai_cfg.get("daily_call_limit") or 50)
    token_budget = int(ai_cfg.get("daily_token_budget") or 600000)
    total = int(usage.get("total_tokens") or 0)
    return {
        "day": day,
        "calls": int(usage.get("calls") or 0),
        "prompt_tokens": int(usage.get("prompt_tokens") or 0),
        "completion_tokens": int(usage.get("completion_tokens") or 0),
        "total_tokens": total,
        "cost": round(float(usage.get("cost") or 0.0), 4),
        "call_limit": call_limit,
        "token_budget": token_budget,
        "tokens_remaining": max(0, token_budget - total),
        "cost_currency": "CNY",
    }


def _bars_public(bars: list[dict[str, Any]]) -> list[dict[str, Any]]:
    out = []
    for b in bars:
        out.append({
            "t": b.get("t"),
            "o": rnd(b.get("o")), "h": rnd(b.get("h")), "l": rnd(b.get("l")), "c": rnd(b.get("c")),
            "v": rnd(b.get("v"), 2), "a": rnd(b.get("a"), 2), "pct": rnd(b.get("pct")),
        })
    return out


def _indicators_public(ind: dict[str, Any], quote: dict[str, Any]) -> dict[str, Any]:
    macd = ind.get("macd") or {}
    boll = ind.get("boll") or {}
    return {
        "ma5": rnd(ind.get("ma5")),
        "ma10": rnd(ind.get("ma10")),
        "ma20": rnd(ind.get("ma20")),
        "ma60": rnd(ind.get("ma60")),
        "ma20_slope_pct": rnd(ind.get("ma20_slope_pct")),
        "rsi14": rnd(ind.get("rsi14"), 1),
        "macd": {
            "dif": rnd(macd.get("dif"), 3), "dea": rnd(macd.get("dea"), 3),
            "hist": rnd(macd.get("hist"), 3), "prev_hist": rnd(macd.get("prev_hist"), 3),
        },
        "boll": {"upper": rnd(boll.get("upper")), "mid": rnd(boll.get("mid")), "lower": rnd(boll.get("lower"))},
        "atr14": rnd(ind.get("atr14")),
        "atr_pct": rnd(ind.get("atr_pct")),
        "volume_ratio": rnd(quote.get("volume_ratio")),
        "ret5_pct": rnd(ind.get("ret5_pct")),
        "ret20_pct": rnd(ind.get("ret20_pct")),
    }


def _position_public(stock: dict[str, Any], quote: dict[str, Any] | None) -> dict[str, Any]:
    cost = to_float(stock.get("cost_price"))
    shares = to_float(stock.get("shares"))
    price = to_float(quote.get("price")) if quote else None
    pnl_pct = pnl = market_value = None
    if cost and cost > 0 and price is not None:
        pnl_pct = round((price / cost - 1.0) * 100.0, 2)
    if shares is not None and price is not None:
        market_value = round(shares * price, 2)
    if cost and cost > 0 and shares is not None and price is not None:
        pnl = round((price - cost) * shares, 2)
    return {"cost_price": cost, "shares": shares, "market_value": market_value, "pnl": pnl, "pnl_pct": pnl_pct}


def _status_for(stock: dict[str, Any], statuses: dict[str, dict[str, Any]], now: float) -> dict[str, Any]:
    market_name = stock.get("market") or "OTHER"
    return statuses.get(market_name) or market.market_status(market_name, now)


def _enrich_quote(quote: dict[str, Any] | None, bars: list[dict[str, Any]]) -> dict[str, Any] | None:
    """行情备用源缺少阶段涨幅时，用日线补齐 60 日 / 年初至今涨跌幅（仅展示用）。"""
    if quote is None or not bars:
        return quote
    price = to_float(quote.get("price"))
    if price is None or price <= 0:
        return quote
    out = dict(quote)
    if out.get("ret_60d") is None and len(bars) >= 61:
        base = to_float(bars[-61].get("c"))
        if base and base > 0:
            out["ret_60d"] = round((price / base - 1.0) * 100.0, 2)
    if out.get("ret_ytd") is None:
        trade_date = str(out.get("trade_date") or bars[-1].get("t") or "")[:10]
        year = trade_date[:4]
        if year:
            base = None
            for bar in reversed(bars[:-1]):
                if str(bar.get("t") or "")[:4] and str(bar.get("t"))[:4] < year:
                    base = to_float(bar.get("c"))
                    break
            if base and base > 0:
                out["ret_ytd"] = round((price / base - 1.0) * 100.0, 2)
    return out


def _news_public(row: dict[str, Any], stock: dict[str, Any] | None = None,
                 name: str | None = None, code: str | None = None) -> dict[str, Any]:
    out = {
        "id": row.get("id"),
        "secid": row.get("secid"),
        "name": name if name is not None else str((stock or {}).get("name") or ""),
        "code": code if code is not None else str((stock or {}).get("code") or ""),
        "kind": row.get("kind") or "news",
        "title": row.get("title") or "",
        "summary": row.get("summary") or "",
        "source": row.get("source") or "",
        "url": row.get("url") or "",
        "published_ts": row.get("published_ts"),
        "published_text": row.get("published_text") or "",
        "material": bool(row.get("material")),
        "first_seen_ts": row.get("first_seen_ts"),
    }
    return out


def build_news_feed(ctx: AppContext, now: float, cfg: dict[str, Any]) -> dict[str, Any]:
    """自选股资讯聚合：所有自选（A 股）的公告与直接提及资讯，按发布时间倒序。"""
    ncfg = cfg.get("news") or {}
    limit = max(5, min(30, int(ncfg.get("display_limit") or 12)))
    stocks = ctx.db.list_watchlist()
    by_stock: list[tuple[str, list[dict[str, Any]]]] = []
    for stock in stocks:
        if (stock.get("market") or "A") != "A":
            continue
        secid = str(stock.get("secid") or "")
        name = str(stock.get("name") or "")
        code = str(stock.get("code") or "")
        rows = [_news_public(row, name=name, code=code) for row in ctx.db.list_news(secid, limit=limit)]
        rows.sort(key=lambda x: (
            int(x.get("published_ts") or 0), int(x.get("first_seen_ts") or 0), int(x.get("id") or 0)
        ), reverse=True)
        if rows:
            by_stock.append((secid, rows))

    def _sort_key(x: dict[str, Any]) -> tuple[int, int, int]:
        return (
            int(x.get("published_ts") or 0), int(x.get("first_seen_ts") or 0), int(x.get("id") or 0)
        )

    # 先保证每只自选至少露出最新几条（避免资讯多的股票把其他自选挤掉），再按时间补齐
    guard = max(1, min(3, limit // max(1, len(by_stock)))) if by_stock else 1
    selected: list[dict[str, Any]] = []
    seen_ids: set[int] = set()
    for _secid, rows in by_stock:
        for row in rows[:guard]:
            rid = int(row.get("id") or 0)
            if rid in seen_ids:
                continue
            seen_ids.add(rid)
            selected.append(row)
    rest = [row for _secid, rows in by_stock for row in rows if int(row.get("id") or 0) not in seen_ids]
    rest.sort(key=_sort_key, reverse=True)
    for row in rest:
        if len(selected) >= limit:
            break
        selected.append(row)
    selected.sort(key=_sort_key, reverse=True)
    items = selected[:limit]
    day = beijing_now(now).strftime("%Y-%m-%d")
    triggers_today = 0
    for stock in stocks:
        try:
            triggers_today += int(ctx.db.meta_get(f"news_trigger_count:{stock['secid']}:{day}", "0") or 0)
        except (TypeError, ValueError):
            pass
    updated_at = max((int(x.get("first_seen_ts") or 0) for x in items), default=0) or None
    return {
        "enabled": bool(ncfg.get("enabled", True)),
        "items": items,
        "updated_at": updated_at,
        "triggers_today": triggers_today,
        "source": "公司公告 + 财经资讯（仅 A 股自选）",
        "rules": {
            "poll_minutes": int(ncfg.get("poll_minutes") or 15),
            "ai_review_on_material": bool(ncfg.get("ai_review_on_material", True)),
            "trigger_max_age_hours": int(ncfg.get("trigger_max_age_hours") or 24),
            "trigger_cooldown_minutes": int(ncfg.get("trigger_cooldown_minutes") or 60),
            "max_ai_triggers_per_day": int(ncfg.get("max_ai_triggers_per_day") or 3),
        },
    }


def build_overview(ctx: AppContext) -> dict[str, Any]:
    now = time.time()
    cfg = ctx.config_store.get()
    statuses = market.all_market_status(now)
    fresh_seconds = int((cfg.get("signals") or {}).get("quote_fresh_seconds") or 180)
    watchlist: list[dict[str, Any]] = []
    for stock in ctx.db.list_watchlist():
        secid = stock["secid"]
        status = _status_for(stock, statuses, now)
        quote = market.apply_staleness(ctx.store.get_quote(secid), status, fresh_seconds, now)
        kline = ctx.store.get_kline(secid)
        latest_ai = ctx.db.latest_report(secid, source="deepseek")
        if quote is not None and kline:
            quote = _enrich_quote(quote, engine.effective_daily(kline, quote))
            result = engine.analyze(kline, quote, stock, cfg, latest_ai, now)
            analysis = result["analysis"]
            spark = [round(float(b["c"]), 2) for b in result["bars"][-20:] if b.get("c") is not None]
        else:
            analysis = engine._neutral_analysis(int(now))  # noqa: SLF001
            spark = []
        watchlist.append({
            **stock_public(stock),
            "quote": quote,
            "spark": spark,
            "analysis": analysis_public(analysis),
            "latest_report": report_summary(ctx.db.latest_report(secid)),
            "ai_job": ctx.worker.job_status(secid),
            "market_status": status,
        })
    signals = [signal_public(row) for row in ctx.db.recent_signals(limit=40)]
    return {
        "ok": True,
        "app": {
            "name": APP_NAME, "version": __version__,
            "now": int(now), "now_text": beijing_now(now).strftime("%Y-%m-%d %H:%M:%S"),
            "timezone": "Asia/Shanghai",
        },
        "market": statuses,
        "worker": ctx.worker.runtime_snapshot(),
        "config": public_config(cfg),
        "watchlist": watchlist,
        "signals": signals,
        "usage": usage_public(ctx.db, cfg, now),
        "radar": ctx.worker.radar.snapshot(),
        "news": build_news_feed(ctx, now, cfg),
    }


def build_detail(ctx: AppContext, secid: str) -> dict[str, Any]:
    stock = ctx.db.get_stock(secid)
    if not stock:
        raise ApiError(404, "未找到该股票")
    # 若服务刚启动，稍等行情预热完成，避免首屏偶发 502
    ctx.worker.wait_ready(6.0)
    now = time.time()
    cfg = ctx.config_store.get()
    status = market.market_status(stock.get("market") or "OTHER", now)
    fresh_seconds = int((cfg.get("signals") or {}).get("quote_fresh_seconds") or 180)
    quote = ctx.store.get_quote(secid)
    kline = ctx.store.get_kline(secid)
    if quote is None or kline is None:
        ctx.worker.ensure_stock_data(stock, force=False)
        quote = ctx.store.get_quote(secid)
        kline = ctx.store.get_kline(secid)
    if quote is None:
        raise ApiError(502, "暂时无法获取该股票的行情数据，请稍后重试")
    quote = market.apply_staleness(quote, status, fresh_seconds, now)
    if quote is None:
        raise ApiError(502, "暂时无法获取该股票的行情数据，请稍后重试")
    if not kline:
        # 行情有但历史 K 线缺失：仍返回空图表，不让整个详情失败
        kline = []
    quote = _enrich_quote(quote, engine.effective_daily(kline, quote))
    latest_ai = ctx.db.latest_report(secid, source="deepseek")
    result = engine.analyze(kline, quote, stock, cfg, latest_ai, now)
    bars = result["bars"]
    indicators = result["indicators"]
    stats = result["stats"]
    analysis = result["analysis"]
    daily = bars[-180:]
    offset = max(0, len(bars) - len(daily))
    arrays = indicators.get("arrays") or {}
    ma: dict[str, list[float | None]] = {}
    for key in ("ma5", "ma10", "ma20"):
        arr = arrays.get(key) or []
        sliced = arr[offset:offset + len(daily)]
        if len(sliced) < len(daily):
            sliced = list(sliced) + [None] * (len(daily) - len(sliced))
        ma[key] = [rnd(v) for v in sliced]
    weekly = _bars_public(market.aggregate_weekly(bars)[-60:])
    # 分时：缓存优先；过期则拉取一次
    intraday = ctx.store.get_intraday(secid, max_age=(20.0 if status.get("is_open") else 300.0), now=now)
    if intraday:
        intraday_data = intraday["data"]
    else:
        try:
            intraday_data = market.fetch_intraday(secid)
            ctx.store.set_intraday(secid, intraday_data, now)
        except Exception as exc:  # noqa: BLE001
            logger.debug("详情分时获取失败 %s: %s", secid, compact_error(exc))
            intraday_data = {"date": None, "prev_close": None, "points": []}
    if not isinstance(intraday_data, dict) or not intraday_data.get("points"):
        intraday_data = {"date": None, "prev_close": None, "points": []}
    report = ctx.db.latest_report(secid)
    history = [report_summary(row) for row in ctx.db.reports_for_stock(secid, limit=12)]
    signals = [signal_public(row) for row in ctx.db.recent_signals(limit=12, secid=secid)]
    return {
        "ok": True,
        "stock": stock_public(stock),
        "quote": quote,
        "market_status": status,
        "chart": {
            "daily": _bars_public(daily),
            "weekly": weekly,
            "intraday": intraday_data,
            "ma": ma,
        },
        "indicators": _indicators_public(indicators, quote),
        "stats": stats,
        "analysis": analysis_public(analysis, full=True),
        "latest_report": report_full(report),
        "report_history": history,
        "signals": signals,
        "ai_job": ctx.worker.job_status(secid),
        "position": _position_public(stock, quote),
        "news": [
            _news_public(row, stock)
            for row in ctx.db.list_news(secid, limit=max(12, int((cfg.get("news") or {}).get("display_limit") or 12)))
        ],
    }


# ---------------------------------------------------------------------------
# 请求辅助
# ---------------------------------------------------------------------------


def _parse_position_value(value: Any, label: str, *, integer: bool = False) -> float | None:
    if value is None or value == "":
        return None
    if isinstance(value, bool):
        raise ApiError(400, f"{label}格式不正确")
    f = to_float(value)
    if f is None:
        raise ApiError(400, f"{label}必须是数字")
    if f < 0:
        raise ApiError(400, f"{label}不能为负数")
    if integer and abs(f - round(f)) > 1e-9:
        raise ApiError(400, f"{label}必须是整数")
    if f > 1e12:
        raise ApiError(400, f"{label}数值过大")
    return round(f, 2) if not integer else float(round(f))


class StockWatchHTTPServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True
    ctx: AppContext


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    server_version = "GuanlanStockWatch/1.0"
    server: StockWatchHTTPServer
    _raw_body: bytes = b""

    # 静默访问日志，错误写入应用日志即可
    def log_message(self, fmt: str, *args: Any) -> None:  # noqa: A003
        logger.debug("%s - %s", self.address_string(), fmt % args)

    # ------------------------- 基础响应 -------------------------
    def _send_bytes(self, status: int, body: bytes, content_type: str, extra: dict[str, str] | None = None) -> None:
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("X-Frame-Options", "DENY")
        self.send_header("Referrer-Policy", "same-origin")
        if getattr(self, "close_connection", False):
            self.send_header("Connection", "close")
        for k, v in (extra or {}).items():
            self.send_header(k, v)
        self.end_headers()
        if self.command != "HEAD" and body:
            try:
                self.wfile.write(body)
            except (BrokenPipeError, ConnectionResetError):
                pass

    def _send_json(self, status: int, obj: dict[str, Any]) -> None:
        body = json.dumps(obj, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        self._send_bytes(status, body, "application/json; charset=utf-8")

    def _read_raw_body(self) -> bytes:
        """在进入业务处理前一次性读取完整请求体，避免 keep-alive 下残留字节污染下一个请求。"""
        try:
            length = int(self.headers.get("Content-Length") or 0)
        except ValueError:
            length = 0
        if length > MAX_BODY_BYTES:
            self.close_connection = True
            raise ApiError(413, "请求内容过大")
        if length <= 0:
            return b""
        return self.rfile.read(length)

    def _read_json(self) -> Any:
        raw = getattr(self, "_raw_body", b"")
        if not raw:
            return {}
        try:
            return json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            raise ApiError(400, "请求内容不是有效的 JSON")

    def _run(self, handler: Any) -> None:
        try:
            self._raw_body = b""
            if self.command in ("POST", "PUT", "PATCH", "DELETE"):
                self._raw_body = self._read_raw_body()
            # 远程访问保护：仅在配置访问令牌后启用；应用外壳/静态资源/PWA 清单保持公开，所有 /api/ 需 Bearer。
            request_path = urllib.parse.unquote(urllib.parse.urlparse(self.path).path)
            if self.server.ctx.access_token and request_path.startswith("/api/") and not self._authorized():
                self._send_json(401, {"ok": False, "error": "需要访问令牌", "auth_required": True})
                return
            handler()
        except ApiError as exc:
            self._send_json(exc.status, {"ok": False, "error": exc.message})
        except ConfigError as exc:
            self._send_json(400, {"ok": False, "error": str(exc)})
        except market.MarketDataError as exc:
            self._send_json(502, {"ok": False, "error": compact_error(exc)})
        except (BrokenPipeError, ConnectionResetError):
            pass
        except Exception as exc:  # noqa: BLE001
            logger.exception("请求处理失败 %s %s: %s", self.command, self.path, exc)
            try:
                self._send_json(500, {"ok": False, "error": "服务内部错误，请查看 data/logs/app.log"})
            except Exception:  # noqa: BLE001
                pass

    def _authorized(self) -> bool:
        token = self.server.ctx.access_token
        if not token:
            return True
        raw = self.headers.get("Authorization") or ""
        scheme, _, supplied = raw.partition(" ")
        if scheme.lower() != "bearer":
            return False
        supplied = supplied.strip()
        if not supplied:
            return False
        return hmac.compare_digest(supplied.encode("utf-8"), token.encode("utf-8"))

    # ------------------------- 方法入口 -------------------------
    def do_GET(self) -> None:  # noqa: N802
        self._run(self._get)

    def do_HEAD(self) -> None:  # noqa: N802
        self._run(self._get)

    def do_POST(self) -> None:  # noqa: N802
        self._run(self._post)

    def do_PUT(self) -> None:  # noqa: N802
        self._run(self._put)

    def do_DELETE(self) -> None:  # noqa: N802
        self._run(self._delete)

    # ------------------------- 路由 -------------------------
    def _get(self) -> None:
        parsed = urllib.parse.urlparse(self.path)
        path = urllib.parse.unquote(parsed.path)
        ctx = self.server.ctx
        if path in ("/", "/index.html"):
            self._serve_file("index.html", "text/html; charset=utf-8")
            return
        if path.startswith("/static/"):
            name = path[len("/static/"):]
            self._serve_file(name)
            return
        if path in ("/favicon.ico", "/favicon.svg"):
            self._serve_file("favicon.svg")
            return
        if path == "/healthz":
            self._send_json(200, {"ok": True, "app": APP_NAME, "version": __version__})
            return
        pwa_assets = {
            "/manifest.webmanifest": ("manifest.webmanifest", "application/manifest+json; charset=utf-8"),
            "/sw.js": ("sw.js", "application/javascript; charset=utf-8"),
            "/icon-192.png": ("icon-192.png", "image/png"),
            "/icon-512.png": ("icon-512.png", "image/png"),
            "/apple-touch-icon.png": ("apple-touch-icon.png", "image/png"),
        }
        if path in pwa_assets:
            name, ctype = pwa_assets[path]
            self._serve_file(name, ctype)
            return
        if path == "/api/health":
            self._send_json(200, {
                "ok": True, "app": APP_NAME, "version": __version__,
                "pid": os.getpid(), "ts": int(time.time()),
                "data_dir": str(ctx.config_store.data_dir),
            })
            return
        if path == "/api/overview":
            self._send_json(200, build_overview(ctx))
            return
        if path == "/api/search":
            q = urllib.parse.parse_qs(parsed.query).get("q", [""])[0]
            q = q.strip()[:40]
            if not q:
                self._send_json(200, {"ok": True, "results": []})
                return
            results = market.search_stocks(q, limit=10)
            self._send_json(200, {"ok": True, "results": results})
            return
        m = re.fullmatch(r"/api/stocks/([^/]+)", path)
        if m:
            secid = m.group(1)
            self._send_json(200, build_detail(ctx, secid))
            return
        self._send_json(404, {"ok": False, "error": "接口不存在"})

    def _post(self) -> None:
        parsed = urllib.parse.urlparse(self.path)
        path = urllib.parse.unquote(parsed.path)
        ctx = self.server.ctx
        if path == "/api/watchlist":
            self._add_watchlist()
            return
        m = re.fullmatch(r"/api/stocks/([^/]+)/review", path)
        if m:
            secid = m.group(1)
            if not ctx.db.get_stock(secid):
                raise ApiError(404, "未找到该股票")
            result = ctx.worker.request_review(secid, "manual")
            if result == "not_found":
                raise ApiError(404, "未找到该股票")
            if result == "busy":
                self._send_json(200, {"ok": True, "queued": False, "message": "该股票正在复盘中"})
            else:
                self._send_json(202, {"ok": True, "queued": True, "message": "已加入复盘队列"})
            return
        if path == "/api/review-all":
            count = ctx.worker.request_review_all("manual")
            self._send_json(202, {
                "ok": True, "queued": count,
                "message": f"已提交 {count} 只股票的复盘" if count else "没有新增复盘任务（可能都在复盘中）",
            })
            return
        if path == "/api/settings":
            patch = self._read_json()
            ctx.config_store.apply_patch(patch)
            self._send_json(200, {"ok": True, "config": ctx.config_store.public(), "message": "设置已保存"})
            return
        if path == "/api/radar/scan":
            self._read_json()
            cfg = ctx.config_store.get()
            if not (cfg.get("radar") or {}).get("enabled", True):
                raise ApiError(400, "机会雷达已关闭，请先在设置中启用")
            result = ctx.worker.radar.request_scan()
            if result == "disabled":
                raise ApiError(400, "机会雷达已关闭，请先在设置中启用")
            if result == "busy":
                self._send_json(200, {"ok": True, "queued": False, "message": "机会雷达正在扫描中"})
            else:
                self._send_json(202, {"ok": True, "queued": True, "message": "已提交机会雷达扫描"})
            return
        if path == "/api/notifications/test":
            self._test_notification()
            return
        if path == "/api/shutdown":
            self._read_json()
            ctx.shutdown_requested = True
            self._send_json(200, {"ok": True, "message": "服务正在停止"})
            timer = threading.Timer(0.35, self.server.shutdown)
            timer.daemon = True
            timer.start()
            return
        self._send_json(404, {"ok": False, "error": "接口不存在"})

    def _put(self) -> None:
        parsed = urllib.parse.urlparse(self.path)
        path = urllib.parse.unquote(parsed.path)
        ctx = self.server.ctx
        m = re.fullmatch(r"/api/watchlist/([^/]+)", path)
        if m:
            secid = m.group(1)
            if not ctx.db.get_stock(secid):
                raise ApiError(404, "未找到该股票")
            body = self._read_json()
            if not isinstance(body, dict):
                raise ApiError(400, "请求内容格式不正确")
            cost = _parse_position_value(body.get("cost_price"), "持仓成本")
            shares = _parse_position_value(body.get("shares"), "持股数量", integer=False)
            stock = ctx.db.update_stock(secid, cost, shares)
            self._send_json(200, {"ok": True, "stock": stock_public(stock or {})})
            return
        self._send_json(404, {"ok": False, "error": "接口不存在"})

    def _delete(self) -> None:
        parsed = urllib.parse.urlparse(self.path)
        path = urllib.parse.unquote(parsed.path)
        ctx = self.server.ctx
        m = re.fullmatch(r"/api/watchlist/([^/]+)", path)
        if m:
            secid = m.group(1)
            if not ctx.db.remove_stock(secid):
                raise ApiError(404, "未找到该股票")
            ctx.store.remove(secid)
            ctx.worker.forget_stock(secid)
            self._send_json(200, {"ok": True})
            return
        self._send_json(404, {"ok": False, "error": "接口不存在"})

    # ------------------------- 业务处理 -------------------------
    def _add_watchlist(self) -> None:
        ctx = self.server.ctx
        body = self._read_json()
        if not isinstance(body, dict):
            raise ApiError(400, "请求内容格式不正确")
        secid = str(body.get("secid") or "").strip()
        if not SECID_RE.fullmatch(secid):
            raise ApiError(400, "股票代码格式不正确")
        if ctx.db.get_stock(secid):
            raise ApiError(409, "该股票已在自选中")
        code = str(body.get("code") or secid.split(".", 1)[1]).strip()
        name = str(body.get("name") or "").strip()
        market_name = str(body.get("market") or "").strip().upper()
        classify = str(body.get("classify") or "").strip()
        if market_name == "OTHER" or not market_name or not name:
            try:
                found = market.search_stocks(code, limit=10)
            except Exception:  # noqa: BLE001
                found = []
            match = next((r for r in found if r.get("secid") == secid), None)
            if match:
                name = name or match.get("name") or code
                market_name = market_name or match.get("market") or ""
                classify = classify or match.get("classify") or ""
        if not market_name:
            market_name = market.infer_market(secid, classify)
        if market_name not in ("A", "HK", "US", "OTHER"):
            raise ApiError(400, "不支持的市场类型")
        if not name:
            name = code
        cost = _parse_position_value(body.get("cost_price"), "持仓成本")
        shares = _parse_position_value(body.get("shares"), "持股数量")
        meta = {
            "secid": secid, "code": code, "name": name, "market": market_name,
            "classify": classify, "cost_price": cost, "shares": shares,
        }
        quotes = market.fetch_quotes([secid], {secid: meta})
        quote = quotes.get(secid)
        if not quote or quote.get("price") is None:
            raise ApiError(502, "未获取到该股票的有效行情，请检查代码后重试")
        name = name or quote.get("name") or code
        now = time.time()
        try:
            bars = market.fetch_kline(secid, limit=250)
            if bars:
                ctx.store.set_kline(secid, bars, now)
        except Exception as exc:  # noqa: BLE001
            logger.warning("新增自选时 K 线获取失败 %s: %s", secid, compact_error(exc))
        ctx.store.set_quotes({secid: quote})
        stock = ctx.db.add_stock(secid, code, name, market_name, classify, cost, shares)
        try:
            ctx.db.delete_radar_candidate(secid)
        except Exception:  # noqa: BLE001
            pass
        # 新加入的股票立即做一次初始复盘（无 Key 则本地规则复盘）。
        # 但若该市场已经收盘且已过“收盘+延迟”，交给调度器的收盘复盘处理，避免同一只股票连续调用两次 AI。
        should_request = True
        if market_name in ("A", "HK", "US"):
            cfg = ctx.config_store.get()
            delay = int((cfg.get("ai") or {}).get("deep_review_delay_minutes") or 10)
            trade_date = str(quote.get("trade_date") or today_beijing(now))[:10]
            status = market.market_status(market_name, now)
            if not status.get("is_open") and market.is_after_close_for(market_name, trade_date, delay, now):
                should_request = False
        if should_request:
            ctx.worker.request_review(secid, "initial")
        self._send_json(201, {"ok": True, "stock": stock_public(stock)})

    def _test_notification(self) -> None:
        ctx = self.server.ctx
        try:
            from .notifier import Notifier
        except Exception as exc:  # noqa: BLE001
            raise ApiError(500, f"通知模块不可用：{compact_error(exc)}")
        cfg = ctx.config_store.get()
        notifier = Notifier(ctx.config_store.get)
        body = (
            "通知通道自检\n"
            f"时间：{fmt_full()}（北京时间）\n"
            "如果你收到这条消息，说明该渠道已配置成功。\n"
            "这是来自「观澜 · 股市观察台」的测试通知，不构成任何投资建议。"
        )
        results = notifier.send("观澜 · 通知测试", body, {"test": True})
        if not isinstance(results, list):
            results = []
        clean = [
            {"channel": str(r.get("channel") or "unknown"), "ok": bool(r.get("ok")),
             "error": str(r.get("error"))[:300] if r.get("error") else None}
            for r in results if isinstance(r, dict)
        ]
        if not clean:
            raise ApiError(400, "尚未启用任何通知渠道（或通知模块没有可用渠道）")
        ok_count = sum(1 for r in clean if r["ok"])
        self._send_json(200, {
            "ok": True, "results": clean,
            "message": f"已发送 {len(clean)} 个渠道，成功 {ok_count} 个",
        })

    def _serve_file(self, name: str, content_type: str | None = None) -> None:
        web_dir = self.server.ctx.web_dir
        if not name or "/" in name or "\\" in name or name.startswith(".") or ".." in name:
            self._send_json(404, {"ok": False, "error": "资源不存在"})
            return
        path = (web_dir / name).resolve()
        try:
            path.relative_to(web_dir.resolve())
        except ValueError:
            self._send_json(404, {"ok": False, "error": "资源不存在"})
            return
        if not path.is_file():
            self._send_json(404, {"ok": False, "error": "资源不存在"})
            return
        data = path.read_bytes()
        if content_type is None:
            if name.endswith(".svg"):
                content_type = "image/svg+xml; charset=utf-8"
            elif name.endswith(".css"):
                content_type = "text/css; charset=utf-8"
            elif name.endswith(".js"):
                content_type = "application/javascript; charset=utf-8"
            elif name.endswith(".html"):
                content_type = "text/html; charset=utf-8"
            else:
                content_type = mimetypes.guess_type(name)[0] or "application/octet-stream"
        self._send_bytes(200, data, content_type)


def create_server(ctx: AppContext, host: str, port: int) -> StockWatchHTTPServer:
    httpd = StockWatchHTTPServer((host, int(port)), Handler)
    httpd.ctx = ctx
    return httpd
