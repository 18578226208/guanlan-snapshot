"""机会雷达：扫描高流动性 A 股（默认仅沪深主板），寻找其他股票的买入机会并提醒。

设计要点：
- 机会池：按成交额排序的沪深 A 股；默认仅主板（600/601/603/605、000/001/002/003），
  排除创业板 300/301、科创板 688/689、北交所、B 股、ST/退市、新股与极端波动；
  只有关闭 `radar.main_board_only` 才恢复全 A 股；不额外占用用户自选。
- 盘中每 scan_interval_seconds 秒扫描一次；规则评分达到 rule_threshold 后，按配置调用 DeepSeek 做“买点筛查”。
- 只有 AI（或本地规则）给出 BUY、信心达阈值、且现价处于参考买入区（含上沿容忍度）时才生成机会提醒；
  现价高于买入区则进入“等待回踩”，价格回落到区间后自动提醒；给出参考买入价（买入区中点）、买入区、止损、目标。
- 休市/盘后只做“下一交易日研究”，不会把休市价当成可立即成交价；每交易日自动研究一次，也可手动扫描。
- 所有 AI 调用受雷达每日次数、全局每日次数/Tokens 预算限制；同一股票同一轮机会只提醒一次，并有冷却时间。
"""

from __future__ import annotations

import json
import logging
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta
from typing import Any, Callable

from . import ai, engine, market
from .config import ConfigStore, effective_api_key
from .db import Database
from .util import BEIJING_TZ, beijing_now, compact_error, fmt_ts, rnd, to_float, today_beijing, truncate_text

logger = logging.getLogger("stockwatch.radar")

STATUS_RANK = {"ready": 0, "wait": 1, "pending": 2, "error": 3, "watch": 4, "neutral": 5}

# 沪深主板（可买范围）：沪市 600/601/603/605，深市 000/001/002/003。
# 排除：创业板 300/301、科创板 688/689、北交所 4/8/920、B 股 200/900、基金/债券等。
MAIN_BOARD_PREFIXES = ("600", "601", "603", "605", "000", "001", "002", "003")


def is_main_board(secid_or_code: str) -> bool:
    """是否为沪深主板 A 股（按 6 位代码前缀判断，secid 形如 0.002050 / 1.600519）。"""
    raw = str(secid_or_code or "").strip()
    code = raw.split(".", 1)[-1] if "." in raw else raw
    code = code.strip()
    return len(code) == 6 and code.isdigit() and code[:3] in MAIN_BOARD_PREFIXES
EPHEMERAL_AI_FIELDS = (
    "ai_action", "ai_confidence", "ai_report_id", "ai_ts", "source", "model",
    "best_buy_price", "buy_low", "buy_high", "stop_loss", "take_profit",
    "trigger_text", "summary",
)

# 行情榜单接口不可用时的兜底机会池（沪深高流动性代表股；名称仅用于兜底，实际名称/行情以接口为准）
FALLBACK_UNIVERSE: list[tuple[str, str, str]] = [
    ("1.600519", "600519", "贵州茅台"), ("0.300750", "300750", "宁德时代"),
    ("0.002594", "002594", "比亚迪"), ("1.601318", "601318", "中国平安"),
    ("1.600036", "600036", "招商银行"), ("0.000858", "000858", "五粮液"),
    ("1.600900", "600900", "长江电力"), ("1.601899", "601899", "紫金矿业"),
    ("1.600030", "600030", "中信证券"), ("0.000333", "000333", "美的集团"),
    ("0.000651", "000651", "格力电器"), ("0.002415", "002415", "海康威视"),
    ("1.600276", "600276", "恒瑞医药"), ("0.300760", "300760", "迈瑞医疗"),
    ("1.601012", "601012", "隆基绿能"), ("0.300059", "300059", "东方财富"),
    ("0.002475", "002475", "立讯精密"), ("1.600887", "600887", "伊利股份"),
    ("1.601166", "601166", "兴业银行"), ("1.600309", "600309", "万华化学"),
    ("1.601888", "601888", "中国中免"), ("1.603259", "603259", "药明康德"),
    ("0.002230", "002230", "科大讯飞"), ("0.000725", "000725", "京东方A"),
    ("1.601668", "601668", "中国建筑"), ("1.601857", "601857", "中国石油"),
    ("1.600028", "600028", "中国石化"), ("1.601398", "601398", "工商银行"),
    ("1.601288", "601288", "农业银行"), ("0.000001", "000001", "平安银行"),
    ("0.000063", "000063", "中兴通讯"), ("0.002371", "002371", "北方华创"),
    ("1.603501", "603501", "韦尔股份"), ("1.688981", "688981", "中芯国际"),
    ("1.688111", "688111", "金山办公"), ("0.300124", "300124", "汇川技术"),
    ("0.002352", "002352", "顺丰控股"), ("1.600690", "600690", "海尔智家"),
    ("1.601088", "601088", "中国神华"), ("1.600406", "600406", "国电南瑞"),
    ("0.000568", "000568", "泸州老窖"), ("1.600809", "600809", "山西汾酒"),
    ("1.601919", "601919", "中远海控"), ("1.600031", "600031", "三一重工"),
    ("1.601633", "601633", "长城汽车"), ("0.000338", "000338", "潍柴动力"),
]


def entry_decision(
    ai_action: str | None,
    confidence: float | None,
    price: float | None,
    buy_low: float | None,
    buy_high: float | None,
    *,
    min_confidence: float,
    tolerance_pct: float,
) -> dict[str, Any]:
    """纯函数：判断是否满足“可关注买入”的价格/信心条件，并计算参考买入价。

    - AI/本地规则必须为 BUY 且信心 ≥ min_confidence；
    - 现价位于 [buy_low*(1-0.5%), buy_high*(1+tolerance_pct%)] 内才视为“买点已到”；
    - 参考买入价 = 买入区中点（更优回踩价），并按 2 位小数取整。
    """
    action = str(ai_action or "").upper()
    low = to_float(buy_low)
    high = to_float(buy_high)
    p = to_float(price)
    conf = to_float(confidence)
    if low is not None and high is not None and low > high:
        low, high = high, low
    best = rnd((low + high) / 2.0, 2) if low is not None and high is not None else (rnd(low or high, 2) if (low or high) else None)
    is_buy = action == "BUY" and conf is not None and conf >= float(min_confidence)
    position = "unknown"
    in_zone = False
    if p is not None and low is not None and high is not None and low > 0 and high > 0:
        tol = max(0.0, float(tolerance_pct)) / 100.0
        lower_bound = low * (1.0 - 0.005)
        upper_bound = high * (1.0 + tol)
        if p < lower_bound:
            position = "below"
        elif p > upper_bound:
            position = "above"
        else:
            position = "in_zone"
            in_zone = True
    return {"is_buy": bool(is_buy), "in_zone": bool(in_zone), "best_buy_price": best, "position": position}


def make_status_text(status: str, mode: str | None, ai_action: str | None = None,
                     ai_confidence: float | None = None, min_confidence: float = 65) -> str:
    if status == "ready":
        return "可立即关注买入" if mode == "live" else "下一交易日关注"
    if status == "wait":
        return "等待回踩"
    if status == "pending":
        return "待 AI 评估"
    if status == "error":
        return "AI 评估失败"
    if status == "watch":
        action = str(ai_action or "").upper()
        if action == "SELL":
            return "AI 看空"
        if action == "BUY" and ai_confidence is not None and float(ai_confidence) < float(min_confidence):
            return "信心不足"
        return "观察"
    return "暂无信号"


def _parse_json_list(value: Any) -> list[str]:
    if isinstance(value, list):
        return [str(v) for v in value]
    if isinstance(value, str) and value.strip():
        try:
            parsed = json.loads(value)
            if isinstance(parsed, list):
                return [str(v) for v in parsed]
        except (json.JSONDecodeError, TypeError):
            pass
    return []


def _state_from_row(row: dict[str, Any]) -> dict[str, Any]:
    data = dict(row)
    data["reasons"] = _parse_json_list(row.get("reasons"))
    data["risks"] = _parse_json_list(row.get("risks"))
    return data


def _new_candidate(secid: str, code: str, name: str, now: int) -> dict[str, Any]:
    return {
        "secid": secid, "code": code, "name": name, "market": "A",
        "price": None, "pct": None, "score": None,
        "status": "neutral", "status_text": "暂无信号", "rule_zone": "NEUTRAL", "mode": None,
        "episode_started_ts": None,
        "ai_action": None, "ai_confidence": None, "ai_report_id": None, "ai_ts": None,
        "source": None, "model": None,
        "best_buy_price": None, "buy_low": None, "buy_high": None, "stop_loss": None, "take_profit": None,
        "trigger_text": None, "summary": None, "reasons": [], "risks": [],
        "notified_ts": None, "notified_kind": None, "signal_id": None,
        "last_notified_ts": None,
        "last_ai_attempt_ts": None, "error": None,
        "updated_at": now, "created_at": now,
    }


class RadarEngine:
    def __init__(self, config_store: ConfigStore, db: Database, notify_callback: Callable[[int, str, str], None]):
        self.config_store = config_store
        self.db = db
        self.notify_callback = notify_callback
        self._thread: threading.Thread | None = None
        self._stop = threading.Event()
        self._lock = threading.RLock()
        self._scan_lock = threading.Lock()
        self._scanning = False
        self._manual_requested = False
        self._last_scan_ts: float | None = None
        self._last_scan_mode: str | None = None
        self._last_scan_error: str | None = None
        self._scanned_count = 0
        self._universe: list[dict[str, Any]] = []
        self._universe_ts = 0.0
        self._universe_error: str | None = None
        self._klines: dict[str, list[dict[str, Any]]] = {}
        self._kline_ts: dict[str, float] = {}
        self._kline_attempt: dict[str, float] = {}
        self._intraday_cache: dict[str, dict[str, Any]] = {}
        self._ann_cache: dict[str, list[dict[str, str]]] = {}
        self._last_ai_errors: dict[str, str] = {}
        self._last_research_check = 0.0
        self._last_auto_research_attempt = 0.0
        self._research_running = False

    # ------------------------------------------------------------------
    # 生命周期 / 外部接口
    # ------------------------------------------------------------------
    def start(self) -> None:
        if self._thread and self._thread.is_alive():
            return
        self._stop.clear()
        self._thread = threading.Thread(target=self._run, name="stockwatch-radar", daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        if self._thread and self._thread.is_alive():
            self._thread.join(timeout=2.0)

    def request_scan(self) -> str:
        cfg = self.config_store.get()
        if not (cfg.get("radar") or {}).get("enabled", True):
            return "disabled"
        with self._lock:
            if self._scanning:
                return "busy"
            self._manual_requested = True
        return "queued"

    def is_scanning(self) -> bool:
        with self._lock:
            return self._scanning

    def _day_bounds(self, now: float) -> tuple[int, int]:
        local = beijing_now(now).replace(hour=0, minute=0, second=0, microsecond=0)
        start = int(local.timestamp())
        end = int((local + timedelta(days=1)).timestamp())
        return start, end

    def _radar_ai_calls_today(self, now: float) -> int:
        start, end = self._day_bounds(now)
        return self.db.count_reports(source="deepseek", trigger="radar", since_ts=start, until_ts=end)

    # ------------------------------------------------------------------
    # 对外快照（overview.radar）
    # ------------------------------------------------------------------
    def snapshot(self, now: float | None = None) -> dict[str, Any]:
        now = time.time() if now is None else float(now)
        cfg = self.config_store.get()
        rad = cfg.get("radar") or {}
        main_board_only = bool(rad.get("main_board_only", True))
        status = market.market_status("A", now)
        with self._lock:
            scanning = self._scanning
            last_ts = self._last_scan_ts
            last_mode = self._last_scan_mode
            last_error = self._last_scan_error
            scanned_count = self._scanned_count
            universe_count = len(self._universe)
        enabled = bool(rad.get("enabled", True))
        ai_calls_today = self._radar_ai_calls_today(now)
        daily_ai_limit = int(rad.get("daily_ai_limit") or 12)
        display_limit = int(rad.get("display_limit") or 6)
        market_label = status.get("status_text") or "—"
        next_scan = None
        if not enabled:
            mode_text = "已关闭"
        elif scanning:
            mode_text = "扫描中…"
        elif status.get("is_open"):
            interval = max(20, int(rad.get("scan_interval_seconds") or 45))
            if last_ts:
                next_scan = max(0, int(round(interval - (now - last_ts))))
            else:
                next_scan = 0
            mode_text = f"交易时段实时扫描 · 每 {interval} 秒"
        else:
            mode_text = f"{market_label} · 盘后研究模式，可手动扫描"
        if not enabled:
            candidates_all, total_valid = [], 0
        else:
            candidates_all, total_valid = self._public_candidates(cfg, now, display_limit, main_board_only)
        size = int(rad.get("universe_size") or 60)
        if main_board_only:
            universe_label = f"A股主板成交额前 {size}（剔除创业板/科创板/北交所/ST/自选/极端波动）"
        else:
            universe_label = f"A股成交额前 {size}（剔除自选/ST/极端波动）"
        return {
            "enabled": enabled,
            "main_board_only": main_board_only,
            "scanning": bool(scanning),
            "market_open": bool(status.get("is_open")),
            "mode_text": mode_text,
            "last_scan_ts": int(last_ts) if last_ts else None,
            "last_scan_text": fmt_ts(last_ts, fmt="%H:%M:%S") if last_ts else None,
            "last_scan_mode": last_mode,
            "last_scan_error": last_error,
            "universe_size": universe_count or int(rad.get("universe_size") or 60),
            "scanned_count": int(scanned_count),
            "candidate_count": int(total_valid),
            "next_scan_seconds": next_scan,
            "universe_label": universe_label,
            "ai_calls_today": int(ai_calls_today),
            "daily_ai_limit": daily_ai_limit,
            "rules": {
                "rule_threshold": float(rad.get("rule_threshold") or 38),
                "ai_confirm": bool(rad.get("ai_confirm", True)),
                "ai_min_confidence": int(rad.get("ai_min_confidence") or 65),
                "ai_max_per_scan": int(rad.get("ai_max_per_scan") or 1),
                "daily_ai_limit": daily_ai_limit,
            },
            "candidates": candidates_all,
        }

    def _public_candidates(self, cfg: dict[str, Any], now: float, display_limit: int,
                           main_board_only: bool = True) -> tuple[list[dict[str, Any]], int]:
        rows = self.db.list_radar_candidates(limit=150, since_ts=int(now - 2 * 86400))
        watch = {s["secid"] for s in self.db.list_watchlist()}
        valid: list[dict[str, Any]] = []
        for row in rows:
            if row.get("secid") in watch:
                continue
            if main_board_only and not is_main_board(str(row.get("secid") or row.get("code") or "")):
                continue
            if row.get("status") == "neutral" and float(row.get("score") or 0) < 20:
                continue
            valid.append(row)
        valid.sort(key=lambda r: (
            STATUS_RANK.get(str(r.get("status") or "neutral"), 9),
            -float(r.get("score") or 0),
            -int(r.get("updated_at") or 0),
        ))
        total = len(valid)
        public = [self._candidate_public(r) for r in valid[:max(1, display_limit)]]
        return public, total

    def _candidate_public(self, row: dict[str, Any]) -> dict[str, Any]:
        notified_ts = row.get("notified_ts")
        notified_kind = row.get("notified_kind")
        notified_text = None
        if notified_ts:
            notified_text = f"{'盘中' if notified_kind == 'live' else '盘后研究'} {fmt_ts(notified_ts)}"
        return {
            "secid": row.get("secid"), "code": row.get("code") or "", "name": row.get("name") or "",
            "market": row.get("market") or "A",
            "price": rnd(row.get("price"), 2), "pct": rnd(row.get("pct"), 2), "score": rnd(row.get("score"), 1),
            "rule_zone": row.get("rule_zone") or "NEUTRAL",
            "status": row.get("status") or "neutral",
            "status_text": row.get("status_text") or make_status_text(str(row.get("status") or "neutral"), row.get("mode")),
            "mode": row.get("mode"),
            "best_buy_price": rnd(row.get("best_buy_price"), 2),
            "buy_low": rnd(row.get("buy_low"), 2),
            "buy_high": rnd(row.get("buy_high"), 2),
            "stop_loss": rnd(row.get("stop_loss"), 2),
            "take_profit": rnd(row.get("take_profit"), 2),
            "trigger_text": row.get("trigger_text") or "",
            "ai_action": row.get("ai_action"),
            "ai_confidence": int(row["ai_confidence"]) if row.get("ai_confidence") is not None else None,
            "ai_report_id": row.get("ai_report_id"),
            "ai_ts": row.get("ai_ts"),
            "ai_ts_text": fmt_ts(row.get("ai_ts")) if row.get("ai_ts") else None,
            "source": row.get("source"),
            "model": row.get("model"),
            "summary": row.get("summary") or "",
            "reasons": _parse_json_list(row.get("reasons")),
            "risks": _parse_json_list(row.get("risks")),
            "notified_ts": notified_ts,
            "notified_text": notified_text,
            "notified_kind": notified_kind,
            "signal_id": row.get("signal_id"),
            "error": row.get("error"),
            "updated_at": row.get("updated_at"),
            "updated_text": fmt_ts(row.get("updated_at")),
            "in_watchlist": False,
        }

    # ------------------------------------------------------------------
    # 主循环
    # ------------------------------------------------------------------
    def _run(self) -> None:
        while not self._stop.is_set():
            try:
                cfg = self.config_store.get()
                rad = cfg.get("radar") or {}
                if not rad.get("enabled", True):
                    with self._lock:
                        self._manual_requested = False
                    self._stop.wait(0.8)
                    continue
                now = time.time()
                status = market.market_status("A", now)
                with self._lock:
                    manual = self._manual_requested
                    if manual:
                        self._manual_requested = False
                if manual:
                    mode = "live" if status.get("is_open") else "research"
                    self._scan(now, mode=mode, manual=True)
                    continue
                if status.get("is_open"):
                    interval = max(20, int(rad.get("scan_interval_seconds") or 45))
                    with self._lock:
                        due = self._last_scan_ts is None or (now - self._last_scan_ts) >= interval
                    if due:
                        self._scan(now, mode="live", manual=False)
                    self._stop.wait(0.5)
                else:
                    self._maybe_auto_research(now, cfg, rad)
                    self._stop.wait(1.0)
            except Exception as exc:  # noqa: BLE001
                logger.exception("机会雷达主循环异常: %s", compact_error(exc))
                self._last_scan_error = compact_error(exc)
                self._stop.wait(2.0)

    def _maybe_auto_research(self, now: float, cfg: dict[str, Any], rad: dict[str, Any]) -> None:
        if not rad.get("auto_closed_research", True):
            return
        if self._stop.is_set():
            return
        if now - self._last_research_check < 15.0:
            return
        self._last_research_check = now
        with self._lock:
            if self._scanning:
                return
        universe = self._get_universe(cfg, rad, now)
        if not universe:
            return
        dates = [str(q.get("trade_date") or "")[:10] for q in universe if q.get("trade_date")]
        if not dates:
            return
        trade_date = max(dates)
        delay = int(rad.get("closed_research_delay_minutes") or 20)
        if not market.is_after_close_for("A", trade_date, delay, now):
            return
        if self.db.meta_get("radar_research_date") == trade_date:
            return
        if now - self._last_auto_research_attempt < 120.0:
            return
        self._last_auto_research_attempt = now
        ok = self._scan(now, mode="research", manual=False)
        if ok:
            self.db.meta_set("radar_research_date", trade_date)

    # ------------------------------------------------------------------
    # 数据获取
    # ------------------------------------------------------------------
    def _get_universe(self, cfg: dict[str, Any], rad: dict[str, Any], now: float, force: bool = False) -> list[dict[str, Any]]:
        if not force and self._universe and (now - self._universe_ts) < 300.0:
            return list(self._universe)
        size = max(20, min(120, int(rad.get("universe_size") or 60)))
        main_board_only = bool(rad.get("main_board_only", True))
        try:
            items = market.fetch_a_share_ranked(size, main_board_only=main_board_only)
            if main_board_only:
                items = [q for q in items if is_main_board(str(q.get("secid") or q.get("code") or ""))][:size]
            if items:
                self._universe = items
                self._universe_ts = now
                self._universe_error = None
                return list(items)
        except Exception as exc:  # noqa: BLE001
            self._universe_error = compact_error(exc)
            logger.warning("机会雷达榜单获取失败: %s", self._universe_error)
        # 兜底：静态高流动性池 + 实时行情（仅当缓存为空时）
        if self._universe and (now - self._universe_ts) < 3600.0:
            return list(self._universe)
        try:
            if self._universe and (now - self._universe_ts) < 3600.0:
                return list(self._universe)
            fallback = [
                (sid, code, name) for sid, code, name in FALLBACK_UNIVERSE
                if (not main_board_only) or is_main_board(code)
            ]
            meta = {sid: {"market": "A", "classify": "AStock"} for sid, _, _ in fallback}
            quotes = market.fetch_quotes([sid for sid, _, _ in fallback], meta)
            items = []
            for sid, _, fallback_name in fallback:
                q = quotes.get(sid)
                if q and q.get("price"):
                    if not q.get("name"):
                        q["name"] = fallback_name
                    items.append(q)
            if items:
                self._universe = items
                self._universe_ts = now
                return list(items)
        except Exception as exc:  # noqa: BLE001
            self._universe_error = compact_error(exc)
            logger.warning("机会雷达兜底池获取失败: %s", self._universe_error)
        return list(self._universe)

    def _fetch_kline_one(self, secid: str, now: float) -> bool:
        self._kline_attempt[secid] = now
        try:
            bars = market.fetch_kline(secid, limit=250)
            if bars:
                self._klines[secid] = bars
                self._kline_ts[secid] = now
                return True
        except Exception as exc:  # noqa: BLE001
            logger.debug("机会雷达 K 线获取失败 %s: %s", secid, compact_error(exc))
        return False

    def _ensure_klines(self, secids: list[str], cfg: dict[str, Any], rad: dict[str, Any], now: float,
                       max_new: int | None = None) -> None:
        refresh = max(3, int(rad.get("kline_refresh_minutes") or 10)) * 60
        need: list[str] = []
        for secid in secids:
            age = now - self._kline_ts.get(secid, 0.0) if secid in self._klines else None
            if age is None or age >= refresh:
                last_try = self._kline_attempt.get(secid, 0.0)
                # 自动盘中扫描时对失败过的股票留 60 秒重试间隔；手动/研究模式不受限
                if self._manual_requested or max_new is None or (now - last_try) >= 60.0:
                    need.append(secid)
        if max_new is not None:
            need = need[:max(0, max_new)]
        if not need:
            return
        # 先顺序拉一只，触发东财 K 线熔断后其余走备用源，减少并发无效请求
        first = need[0]
        self._fetch_kline_one(first, now)
        rest = need[1:]
        if not rest:
            return
        with ThreadPoolExecutor(max_workers=3, thread_name_prefix="radar-kline") as pool:
            futures = [pool.submit(self._fetch_kline_one, secid, now) for secid in rest]
            for fut in as_completed(futures):
                try:
                    fut.result()
                except Exception:  # noqa: BLE001
                    pass

    def _get_intraday(self, secid: str, now: float) -> dict[str, Any]:
        cached = self._intraday_cache.get(secid)
        if cached and now - cached.get("ts", 0.0) < 90.0:
            return cached.get("data") or {"date": None, "prev_close": None, "points": []}
        try:
            data = market.fetch_intraday(secid)
        except Exception as exc:  # noqa: BLE001
            logger.debug("机会雷达分时获取失败 %s: %s", secid, compact_error(exc))
            data = {"date": None, "prev_close": None, "points": []}
        self._intraday_cache[secid] = {"ts": now, "data": data}
        return data

    def _get_announcements(self, stock: dict[str, Any], now: float) -> list[dict[str, str]]:
        secid = stock["secid"]
        cached = self._ann_cache.get(secid)
        if cached and now - cached.get("ts", 0.0) < 1800.0:
            return cached.get("data") or []
        try:
            items = market.fetch_announcements(stock.get("code") or "", "A", limit=5)
        except Exception as exc:  # noqa: BLE001
            logger.debug("机会雷达公告获取失败 %s: %s", secid, compact_error(exc))
            items = []
        self._ann_cache[secid] = {"ts": now, "data": items}
        return items

    # ------------------------------------------------------------------
    # 扫描与决策
    # ------------------------------------------------------------------
    def _scan(self, now: float, mode: str, manual: bool) -> bool:
        if not self._scan_lock.acquire(blocking=False):
            return False
        started = time.time()
        try:
            with self._lock:
                self._scanning = True
            cfg = self.config_store.get()
            rad = cfg.get("radar") or {}
            main_board_only = bool(rad.get("main_board_only", True))
            status = market.market_status("A", now)
            live_mode = mode == "live" and bool(status.get("is_open"))
            if not live_mode:
                mode = "research"
            universe = self._get_universe(cfg, rad, now, force=manual)
            if not universe:
                self._last_scan_error = self._universe_error or "机会池为空，无法扫描"
                logger.warning("机会雷达扫描中止: %s", self._last_scan_error)
                return False
            watch = {s["secid"] for s in self.db.list_watchlist()}
            scan_limit = max(10, min(60, int(rad.get("scan_limit") or 30)))
            candidates: list[dict[str, Any]] = []
            for q in universe:
                secid = q.get("secid")
                name = str(q.get("name") or "")
                if not secid or secid in watch:
                    continue
                if main_board_only and not is_main_board(str(secid)):
                    continue
                price = to_float(q.get("price"))
                pct = to_float(q.get("pct"))
                if price is None or price <= 0 or pct is None:
                    continue
                if pct < -8.0 or pct > 8.0:
                    continue
                if "ST" in name.upper() or "退" in name:
                    continue
                if len(name) > 1 and name[0] in ("N", "C") and any("\u4e00" <= ch <= "\u9fff" for ch in name[1:]):
                    continue  # 新股/次新股
                turnover = to_float(q.get("turnover"))
                if turnover is not None and turnover > 18.0:
                    continue
                candidates.append(q)
                if len(candidates) >= scan_limit:
                    break
            if not candidates:
                self._last_scan_error = "机会池中没有符合条件的股票"
                self._scanned_count = 0
                self._last_scan_ts = time.time()
                self._last_scan_mode = mode
                for row in self.db.list_radar_candidates(limit=200):
                    if int(row.get("updated_at") or 0) < int(now):
                        self.db.delete_radar_candidate(str(row["secid"]))
                logger.info("机会雷达扫描完成：无候选（机会池 %d）", len(universe))
                return True
            secids = [q["secid"] for q in candidates]
            # 盘中自动扫描每轮最多补 10 只 K 线；手动/研究模式全部补齐，便于立即研究
            self._ensure_klines(secids, cfg, rad, now, max_new=None if (manual or mode == "research") else 10)
            fresh_seconds = int((cfg.get("signals") or {}).get("quote_fresh_seconds") or 180)
            evaluated: list[dict[str, Any]] = []
            for q in candidates:
                secid = q["secid"]
                bars = self._klines.get(secid)
                if not bars:
                    continue
                quote = market.apply_staleness(q, status, fresh_seconds, now)
                if quote is None or quote.get("price") is None:
                    continue
                if live_mode and quote.get("stale"):
                    continue
                stock = {
                    "secid": secid, "code": q.get("code") or secid.split(".", 1)[-1],
                    "name": q.get("name") or "", "market": "A", "classify": "AStock",
                    "cost_price": None, "shares": None, "added_at": 0,
                }
                result = engine.analyze(bars, quote, stock, cfg, None, now)
                evaluated.append({"quote": quote, "stock": stock, "result": result})
            evaluated.sort(key=lambda e: float(e["result"]["analysis"].get("score") or 0.0), reverse=True)
            if not evaluated:
                # 行情/日K 暂时都拿不到（例如备用源限流）：不能把上一轮候选清空，
                # 保留旧候选与 AI 观点，记录错误并等待下一次重试；自动研究会稍后重试。
                self._last_scan_error = (
                    "候选行情或日 K 线暂时不可用（数据源限流/接口异常），本轮未更新；"
                    "已保留上次候选，稍后自动重试"
                )
                self._last_scan_mode = mode
                self._scanned_count = 0
                self._last_scan_ts = time.time()
                logger.warning(
                    "机会雷达扫描未取得可评估数据：候选=%d 机会池=%d，保留上次候选并稍后重试",
                    len(candidates), len(universe),
                )
                return False

            rule_threshold = float(rad.get("rule_threshold") or 38)
            ai_min_conf = float(rad.get("ai_min_confidence") or 65)
            tol_pct = float(rad.get("entry_tolerance_pct") or 0.5)
            ttl_sec = max(30, int(rad.get("ai_ttl_minutes") or 240)) * 60
            retry_sec = max(3, int(rad.get("ai_retry_minutes") or 10)) * 60
            cooldown_sec = max(0, int(rad.get("cooldown_minutes") or 180)) * 60
            ai_max_scan = max(1, int(rad.get("ai_max_per_scan") or 1))
            daily_ai_limit = max(1, int(rad.get("daily_ai_limit") or 12))
            key, _key_source = effective_api_key(cfg)
            use_ai = bool((cfg.get("ai") or {}).get("enabled", True)) and bool(key) and bool(rad.get("ai_confirm", True))
            radar_ai_today = self._radar_ai_calls_today(now)
            ai_attempts_this_scan = 0
            ready_count = 0
            wait_count = 0
            ai_calls_made = 0
            alerts = 0

            for item in evaluated:
                quote = item["quote"]
                stock = item["stock"]
                result = item["result"]
                analysis = result["analysis"]
                secid = stock["secid"]
                code = stock["code"]
                name = stock["name"]
                price = to_float(quote.get("price"))
                score = float(analysis.get("score") or 0.0)
                prev_raw = self.db.get_radar_candidate(secid)
                prev = _state_from_row(prev_raw) if prev_raw else None
                cand = prev if prev else _new_candidate(secid, code, name, int(now))
                cand.update({
                    "code": code, "name": name, "market": "A", "price": price,
                    "pct": to_float(quote.get("pct")), "score": round(score, 1),
                    "mode": mode, "reasons": list(analysis.get("reasons") or [])[:4],
                    "updated_at": int(now),
                })
                prev_notified_last = cand.get("last_notified_ts")
                prev_notified_ts = cand.get("notified_ts")
                prev_notified_kind = cand.get("notified_kind")
                prev_signal_id = cand.get("signal_id")
                prev_episode = cand.get("episode_started_ts")

                rule_buy = score >= rule_threshold
                if not rule_buy:
                    cand["rule_zone"] = "NEUTRAL"
                    cand["status"] = "neutral"
                    cand["status_text"] = "暂无信号"
                    cand["episode_started_ts"] = None
                    for f in EPHEMERAL_AI_FIELDS:
                        cand[f] = None
                    cand["reasons"] = list(analysis.get("reasons") or [])[:4]
                    cand["risks"] = []
                    cand["error"] = None
                    cand["last_ai_attempt_ts"] = None
                    cand["notified_ts"] = None
                    cand["notified_kind"] = None
                    cand["signal_id"] = None
                    # 保留 last_notified_ts 用于冷却
                    cand["last_notified_ts"] = prev_notified_last
                    self.db.upsert_radar_candidate(cand)
                    continue

                new_episode = (prev is None) or (str(prev.get("rule_zone") or "NEUTRAL") != "BUY")
                if new_episode:
                    cand["rule_zone"] = "BUY"
                    cand["episode_started_ts"] = int(now)
                    for f in EPHEMERAL_AI_FIELDS:
                        cand[f] = None
                    cand["risks"] = []
                    cand["error"] = None
                    cand["last_ai_attempt_ts"] = None
                    cand["notified_ts"] = None
                    cand["notified_kind"] = None
                    cand["signal_id"] = None
                    cand["last_notified_ts"] = prev_notified_last
                else:
                    cand["rule_zone"] = "BUY"
                episode_started = int(cand.get("episode_started_ts") or now)

                def _fresh_ai() -> bool:
                    if not cand.get("ai_action") or not cand.get("ai_ts"):
                        return False
                    try:
                        ts = int(cand["ai_ts"])
                    except (TypeError, ValueError):
                        return False
                    if ts < episode_started or (now - ts) > ttl_sec:
                        return False
                    if cand.get("source") == "local":
                        return True
                    return cand.get("source") == "deepseek" and cand.get("ai_report_id") is not None

                ai_status_note: str | None = None
                if not _fresh_ai():
                    # 清空旧观点，准备重新评估
                    for f in EPHEMERAL_AI_FIELDS:
                        cand[f] = None
                    if not use_ai:
                        payload = engine.build_local_report(
                            stock, quote, result["indicators"], result["stats"], analysis, now
                        )
                        self._apply_payload(cand, payload, source="local", model=engine.RULE_VERSION,
                                            report_id=None, ai_ts=int(now))
                        cand["error"] = None
                    else:
                        # 逐股失败退避：失败后 ai_retry_minutes 内不再重试
                        last_attempt = cand.get("last_ai_attempt_ts")
                        if last_attempt and (now - int(last_attempt)) < retry_sec and prev_raw and prev_raw.get("status") == "error":
                            cand["status"] = "error"
                            cand["status_text"] = "AI 评估失败"
                            cand["error"] = (prev_raw.get("error") or "上次 AI 评估失败，稍后自动重试")
                            self.db.upsert_radar_candidate(cand)
                            continue
                        # 预算/频率检查
                        block_reason = None
                        if ai_attempts_this_scan >= ai_max_scan:
                            block_reason = f"本轮扫描 AI 评估名额已用完（{ai_max_scan} 只），下一轮继续"
                        elif radar_ai_today + ai_calls_made >= daily_ai_limit:
                            block_reason = f"今日机会雷达 AI 评估次数已达上限（{daily_ai_limit} 次），明日或调高上限后继续"
                        else:
                            ok_budget, budget_reason = self._global_budget_ok(cfg, now)
                            if not ok_budget:
                                block_reason = budget_reason
                        if block_reason:
                            cand["status"] = "pending"
                            cand["status_text"] = "待 AI 评估"
                            cand["error"] = block_reason
                            self.db.upsert_radar_candidate(cand)
                            continue
                        ai_attempts_this_scan += 1
                        ai_calls_made += 1
                        payload = self._ai_review_candidate(stock, quote, result, status, cfg, now, secid)
                        if payload is None:
                            # _ai_review_candidate 返回 None 时错误写入 _last_ai_error[secid]
                            err = self._last_ai_errors.get(secid, "AI 评估失败，稍后自动重试")
                            cand["status"] = "error"
                            cand["status_text"] = "AI 评估失败"
                            cand["error"] = err
                            cand["last_ai_attempt_ts"] = int(now)
                            self.db.upsert_radar_candidate(cand)
                            continue
                        payload_obj, report_id, model = payload
                        self._apply_payload(cand, payload_obj, source="deepseek", model=model,
                                            report_id=report_id, ai_ts=int(now))
                        cand["error"] = None
                        cand["last_ai_attempt_ts"] = int(now)
                        cand["source"] = "deepseek"
                        cand["model"] = model

                # 现有 AI / 本地观点（新算出的或本轮之前仍有效的）→ 判断买点
                decision = entry_decision(
                    cand.get("ai_action"), cand.get("ai_confidence"), price,
                    cand.get("buy_low"), cand.get("buy_high"),
                    min_confidence=ai_min_conf, tolerance_pct=tol_pct,
                )
                best = decision["best_buy_price"]
                cand["best_buy_price"] = best
                confidence = to_float(cand.get("ai_confidence"))
                action = str(cand.get("ai_action") or "").upper()
                if decision["is_buy"] and decision["in_zone"]:
                    cand["status"] = "ready"
                    cand["status_text"] = make_status_text("ready", mode, action, confidence, ai_min_conf)
                    ready_count += 1
                    already_notified = bool(prev_notified_ts and prev_episode is not None and int(prev_notified_ts) >= int(prev_episode) and not new_episode)
                    last_notified = cand.get("last_notified_ts")
                    cooldown_ok = (not last_notified) or ((now - int(last_notified)) >= cooldown_sec)
                    allow_channel = bool(live_mode or rad.get("notify_closed", True))
                    if (not already_notified) and cooldown_ok and allow_channel:
                        title, message = self._format_opportunity_message(cand, live_mode=live_mode, rule_threshold=rule_threshold)
                        ai_conf = int(round(confidence or 0))
                        strength = "strong" if ai_conf >= max(75, int(ai_min_conf) + 10) else "normal"
                        source = "rule+ai" if cand.get("source") == "deepseek" else "rule"
                        reasons = [
                            f"规则评分 {score:+.1f} 达到机会阈值 {rule_threshold:g}",
                            (f"AI 结论 BUY，信心 {ai_conf}/100" if cand.get("source") == "deepseek"
                             else f"本地规则结论 BUY，信心 {ai_conf}/100（未调用 AI）"),
                            f"现价 {price:.2f} 处于参考买入区 {to_float(cand.get('buy_low')) or 0:.2f}–{to_float(cand.get('buy_high')) or 0:.2f}",
                            f"参考买入价 {best:.2f} 元" if best is not None else "参考买入价见买入区",
                        ]
                        sig_id = self.db.add_signal(
                            ts=int(now), secid=secid, code=code, name=name, kind="opportunity",
                            action="BUY", strength=strength, price=price, pct=to_float(quote.get("pct")),
                            score=round(score, 1), source=source, title=title, message=message,
                            reasons=reasons, report_id=cand.get("ai_report_id") if cand.get("source") == "deepseek" else None,
                        )
                        try:
                            self.notify_callback(sig_id, title, message)
                        except Exception as exc:  # noqa: BLE001
                            logger.warning("机会提醒入队失败 #%s: %s", sig_id, compact_error(exc))
                        cand["notified_ts"] = int(now)
                        cand["last_notified_ts"] = int(now)
                        cand["notified_kind"] = "live" if live_mode else "research"
                        cand["signal_id"] = sig_id
                        alerts += 1
                        logger.info("机会雷达提醒 #%s %s（%s）参考买入价 %s", sig_id, name, code, best)
                    else:
                        cand["last_notified_ts"] = last_notified
                elif decision["is_buy"]:
                    cand["status"] = "wait"
                    cand["status_text"] = "等待回踩"
                    wait_count += 1
                else:
                    cand["status"] = "watch"
                    cand["status_text"] = make_status_text("watch", mode, action, confidence, ai_min_conf)
                cand["error"] = None
                self.db.upsert_radar_candidate(cand)

            # 清理本轮未再被评估的旧候选，保证雷达卡片只反映最近一轮扫描结果
            keep_ids = {e["stock"]["secid"] for e in evaluated}
            for row in self.db.list_radar_candidates(limit=200):
                if row.get("secid") not in keep_ids and int(row.get("updated_at") or 0) < int(now):
                    self.db.delete_radar_candidate(str(row["secid"]))
            self.db.prune_radar_candidates(int(now - 7 * 86400))
            self._last_scan_ts = time.time()
            self._last_scan_mode = mode
            self._last_scan_error = None
            self._scanned_count = len(evaluated)
            logger.info(
                "机会雷达扫描完成 mode=%s 扫描=%d 可关注=%d 等回踩=%d AI调用=%d 提醒=%d 用时=%.1fs",
                mode, len(evaluated), ready_count, wait_count, ai_calls_made, alerts, time.time() - started,
            )
            return True
        except Exception as exc:  # noqa: BLE001
            self._last_scan_error = compact_error(exc)
            logger.exception("机会雷达扫描异常: %s", exc)
            return False
        finally:
            with self._lock:
                self._scanning = False
            self._scan_lock.release()

    def _global_budget_ok(self, cfg: dict[str, Any], now: float) -> tuple[bool, str]:
        day = today_beijing(now)
        usage = self.db.usage_get(day)
        ai_cfg = cfg.get("ai") or {}
        call_limit = int(ai_cfg.get("daily_call_limit") or 50)
        token_budget = int(ai_cfg.get("daily_token_budget") or 600000)
        if int(usage.get("calls") or 0) >= call_limit:
            return False, f"今日 AI 调用次数已达上限（{call_limit} 次），机会雷达暂停 AI 评估"
        if int(usage.get("total_tokens") or 0) >= token_budget:
            return False, f"今日 AI Token 用量已达预算上限（{token_budget:,}），机会雷达暂停 AI 评估"
        return True, ""

    def _apply_payload(self, cand: dict[str, Any], payload: dict[str, Any], *, source: str, model: str,
                       report_id: int | None, ai_ts: int) -> None:
        buy = payload.get("buy_plan") if isinstance(payload.get("buy_plan"), dict) else {}
        low = to_float(buy.get("zone_low"))
        high = to_float(buy.get("zone_high"))
        if low is not None and high is not None and low > high:
            low, high = high, low
        cand["ai_action"] = str(payload.get("action") or "WATCH").upper()
        cand["ai_confidence"] = int(payload.get("confidence") or 0)
        cand["ai_report_id"] = report_id
        cand["ai_ts"] = int(ai_ts)
        cand["source"] = source
        cand["model"] = model
        cand["buy_low"] = rnd(low, 2)
        cand["buy_high"] = rnd(high, 2)
        cand["best_buy_price"] = rnd((low + high) / 2.0, 2) if low is not None and high is not None else (rnd(low or high, 2) if (low or high) else None)
        cand["stop_loss"] = rnd(buy.get("stop_loss"), 2)
        cand["take_profit"] = rnd(buy.get("take_profit"), 2)
        cand["trigger_text"] = str(buy.get("trigger") or "")
        cand["summary"] = str(payload.get("summary") or "")
        cand["risks"] = [str(x) for x in (payload.get("risks") or [])][:5]

    def _ai_review_candidate(self, stock: dict[str, Any], quote: dict[str, Any], result: dict[str, Any],
                             status: dict[str, Any], cfg: dict[str, Any], now: float, secid: str) -> tuple[dict[str, Any], int, str] | None:
        try:
            analysis = result["analysis"]
            local_payload = engine.build_local_report(
                stock, quote, result["indicators"], result["stats"], analysis, now
            )
            intraday = self._get_intraday(secid, now)
            announcements = self._get_announcements(stock, now)
            system, user = engine.build_ai_prompt(
                stock, quote, result["indicators"], result["stats"], analysis, result["bars"],
                announcements, intraday, now, market_status=status, radar_mode=True,
            )
            client = ai.DeepSeekClient(cfg)
            obj, meta = client.chat_json(system, user)
            payload = engine.normalize_ai_report(obj, local_payload)
            finished = float(now)
            report_id = self.db.save_report(
                secid=secid, ts=int(finished), trade_date=str(quote.get("trade_date") or (result["bars"][-1].get("t") if result["bars"] else "")),
                source="deepseek", trigger="radar", model=str(meta.get("model") or "deepseek-chat"),
                action=payload["action"], confidence=payload["confidence"], summary=payload["summary"],
                price_at_review=to_float(quote.get("price")), payload=payload,
                prompt_tokens=int((meta.get("usage") or {}).get("prompt_tokens") or 0),
                completion_tokens=int((meta.get("usage") or {}).get("completion_tokens") or 0),
                total_tokens=int((meta.get("usage") or {}).get("total_tokens") or 0),
                cost=float(meta.get("cost") or 0.0), duration_ms=int(meta.get("duration_ms") or 0), error=None,
            )
            usage = meta.get("usage") or {}
            self.db.usage_add(
                today_beijing(finished), prompt_tokens=int(usage.get("prompt_tokens") or 0),
                completion_tokens=int(usage.get("completion_tokens") or 0),
                total_tokens=int(usage.get("total_tokens") or 0), cost=float(meta.get("cost") or 0.0), calls=1,
            )
            self._last_ai_errors.pop(secid, None)
            return payload, report_id, str(meta.get("model") or "deepseek-chat")
        except Exception as exc:  # noqa: BLE001
            err = compact_error(exc)
            self._last_ai_errors[secid] = err
            logger.warning("机会雷达 AI 评估失败 %s: %s", secid, err)
            return None

    # ------------------------------------------------------------------
    # 提醒文案
    # ------------------------------------------------------------------
    def _format_opportunity_message(self, cand: dict[str, Any], *, live_mode: bool, rule_threshold: float) -> tuple[str, str]:
        name = cand.get("name") or ""
        code = cand.get("code") or ""
        price = to_float(cand.get("price")) or 0.0
        pct = to_float(cand.get("pct")) or 0.0
        score = float(cand.get("score") or 0.0)
        best = to_float(cand.get("best_buy_price"))
        low = to_float(cand.get("buy_low"))
        high = to_float(cand.get("buy_high"))
        stop = to_float(cand.get("stop_loss"))
        target = to_float(cand.get("take_profit"))
        conf = int(cand.get("ai_confidence") or 0)
        action = str(cand.get("ai_action") or "BUY").upper()
        source = cand.get("source")
        mode = "live" if live_mode else "research"
        main_board_only = bool((self.config_store.get().get("radar") or {}).get("main_board_only", True))
        scope_label = "主板机会" if main_board_only else "全市场机会"
        if live_mode:
            title = f"{scope_label} · 立即关注买入 · {name}"
        else:
            title = f"下一交易日机会 · 关注买入 · {name}"
        lines: list[str] = []
        if not live_mode:
            lines.append("当前 A 股休市，以下为下一交易日参考；开盘可能跳空，请以实时价格为准。")
        lines.append(f"{scope_label}雷达 · {name}（{code}）")
        lines.append(f"现价 {price:.2f}（{pct:+.2f}%）｜规则评分 {score:+.1f}（机会阈值 {rule_threshold:g}）")
        if source == "deepseek":
            lines.append(f"AI 结论：{action}，信心 {conf}/100（{cand.get('model') or 'DeepSeek'}）")
        else:
            lines.append(f"本地规则结论：BUY，信心 {conf}/100（未调用 AI）")
        if best is not None and low is not None and high is not None:
            if live_mode:
                lines.append(f"最合适参考买入价：{best:.2f} 元（买入区 {low:.2f}–{high:.2f}）")
                if price > high:
                    lines.append(f"现价高于买入区上沿 {high:.2f}，可等回踩 {best:.2f} 附近或分批小仓，不追高。")
                elif price < low:
                    lines.append(f"现价低于买入区下沿 {low:.2f}，注意下跌惯性，等待企稳。")
                else:
                    lines.append(f"现价处于买入区内，可围绕 {best:.2f} 分批关注；更优回踩价参考买入区下沿。")
            else:
                lines.append(f"最合适参考买入价：{best:.2f} 元（买入区 {low:.2f}–{high:.2f}）")
                lines.append("下一交易日仅在回踩买入区企稳或满足触发条件时考虑；若高开过多不追。")
        else:
            lines.append("参考买入价：以买入区与触发条件为准（当前数据不足，未给出具体价位）")
        extra: list[str] = []
        if stop is not None:
            extra.append(f"止损 {stop:.2f}")
        if target is not None:
            extra.append(f"目标 {target:.2f}")
        if extra:
            lines.append("；".join(extra))
        trigger = str(cand.get("trigger_text") or "").strip()
        if trigger:
            lines.append(f"触发条件：{truncate_text(trigger, 180)}")
        summary = str(cand.get("summary") or "").strip()
        if summary:
            lines.append(f"核心逻辑：{truncate_text(summary, 220)}")
        risks = cand.get("risks") or []
        if risks:
            lines.append(f"风险提示：{truncate_text(str(risks[0]), 120)}")
        lines.append(f"时间：{fmt_ts(time.time())}（北京时间）")
        lines.append("以上为量化与 AI 辅助参考，不构成投资建议；不保证收益，请独立决策、控制仓位。市场有风险。")
        return title, "\n".join(lines)
