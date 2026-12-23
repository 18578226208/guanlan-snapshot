"""后台工作线程：行情轮询、K 线刷新、AI 复盘调度、信号生成、通知发送。"""

from __future__ import annotations

import json
import logging
import queue
import threading
import time
from typing import Any

from . import ai, engine, market
from .config import ConfigStore, effective_api_key
from .db import Database
from .radar import RadarEngine
from .store import MarketStore
from .util import beijing_now, compact_error, fmt_ts, to_float, truncate_text, tz_for_market

logger = logging.getLogger("stockwatch.worker")

KLINE_REFRESH_OPEN_SECONDS = 600
KLINE_REFRESH_CLOSED_SECONDS = 1800
KLINE_RETRY_SECONDS = 60
AI_RETRY_SECONDS = 180
AI_FAIL_LIMIT_PER_DAY = 2
SCHEDULER_INTERVAL = 5.0


class _FallbackNotifier:
    def send(self, title: str, body: str, meta: dict[str, Any] | None = None) -> list[dict[str, Any]]:
        return []


class Worker:
    def __init__(self, config_store: ConfigStore, db: Database, store: MarketStore):
        self.config_store = config_store
        self.db = db
        self.store = store
        self.stop_event = threading.Event()
        self._ready = threading.Event()
        self._started = False
        self._lock = threading.RLock()
        self._signal_lock = threading.RLock()
        self._jobs: dict[str, dict[str, Any]] = {}
        self._pending: set[str] = set()
        self._ai_queue: queue.Queue[dict[str, Any] | None] = queue.Queue()
        self._notify_queue: queue.Queue[dict[str, Any] | None] = queue.Queue()
        self._ai_running = False
        self._ai_retry_after: dict[str, float] = {}
        self._ai_fail_day: dict[str, str] = {}
        self._ai_fail_count: dict[str, int] = {}
        self._last_kline_attempt: dict[str, float] = {}
        self._last_poll_ts = 0.0
        self._last_poll_error: str | None = None
        self._last_kline_ts: int | None = None
        self._last_schedule_ts = 0.0
        self._no_key_notice_logged = False
        self._threads: list[threading.Thread] = []
        self._news_lock = threading.RLock()
        self._news_fetched: dict[str, float] = {}
        self.notifier: Any
        try:
            from .notifier import Notifier  # 延迟导入，允许通知模块稍后接入
            self.notifier = Notifier(config_store.get)
        except Exception as exc:  # noqa: BLE001
            logger.warning("通知模块不可用，将仅保留站内信号: %s", exc)
            self.notifier = _FallbackNotifier()
        self.radar = RadarEngine(config_store, db, self._enqueue_radar_notification)

    # ------------------------------------------------------------------
    # 生命周期
    # ------------------------------------------------------------------
    def start(self) -> None:
        if self._started:
            return
        self._started = True
        for name, target in (
            ("stockwatch-notify", self._notify_loop),
            ("stockwatch-ai", self._ai_loop),
            ("stockwatch-news", self._news_loop),
            ("stockwatch-poller", self._run),
        ):
            thread = threading.Thread(target=target, name=name, daemon=True)
            thread.start()
            self._threads.append(thread)
        self.radar.start()
        logger.info("后台工作线程已启动")

    def stop(self) -> None:
        self.stop_event.set()
        try:
            self.radar.stop()
        except Exception as exc:  # noqa: BLE001
            logger.warning("停止机会雷达异常: %s", compact_error(exc))
        for q in (self._ai_queue, self._notify_queue):
            try:
                q.put_nowait(None)
            except Exception:  # noqa: BLE001
                pass
        for thread in self._threads:
            thread.join(timeout=1.5)

    def _enqueue_radar_notification(self, signal_id: int, title: str, body: str) -> None:
        """机会雷达把提醒放入现有通知队列，复用所有通知渠道与送达记录。"""
        if self.stop_event.is_set():
            return
        self._notify_queue.put({"signal_id": int(signal_id), "title": title, "body": body})

    def alive(self) -> bool:
        if not self._started:
            return False
        main = next((t for t in self._threads if t.name == "stockwatch-poller"), None)
        return bool(main and main.is_alive()) or not self.stop_event.is_set()

    def wait_ready(self, timeout: float = 6.0) -> bool:
        """等待启动预热完成；用于详情请求，避免首屏与预热竞态。"""
        return self._ready.wait(timeout=max(0.0, timeout))

    # ------------------------------------------------------------------
    # 启动预热
    # ------------------------------------------------------------------
    def _bootstrap(self) -> None:
        now = time.time()
        stocks = self.db.list_watchlist()
        for stock in stocks:
            self._ensure_job(stock["secid"])
        if not stocks:
            self._last_poll_ts = now
            return
        secids = [s["secid"] for s in stocks]
        meta = {s["secid"]: s for s in stocks}
        try:
            quotes = market.fetch_quotes(secids, meta)
            self.store.set_quotes(quotes)
            self._last_poll_ts = now
            self._last_poll_error = None if quotes else "行情数据源未返回数据"
            logger.info("启动行情预热完成：%d/%d 只", len(quotes), len(stocks))
        except Exception as exc:  # noqa: BLE001
            self._last_poll_ts = now
            self._last_poll_error = compact_error(exc)
            logger.warning("启动行情预热失败（稍后自动重试）: %s", self._last_poll_error)
        for stock in stocks:
            self._fetch_and_store_kline(stock["secid"], now, log_errors=True)
        self._last_kline_ts = int(now) if any(self.store.get_kline(s["secid"]) for s in stocks) else None
        self._last_schedule_ts = 0.0

    def _ensure_job(self, secid: str) -> None:
        with self._lock:
            if secid not in self._jobs:
                self._jobs[secid] = {"status": "idle", "trigger": None, "error": None, "updated_at": int(time.time())}

    def _job_set(self, secid: str, status: str, trigger: str | None = None, error: str | None = None) -> None:
        with self._lock:
            self._jobs[secid] = {
                "status": status,
                "trigger": trigger,
                "error": error,
                "updated_at": int(time.time()),
            }

    def job_status(self, secid: str) -> dict[str, Any]:
        with self._lock:
            job = self._jobs.get(secid)
            if job is None:
                return {"status": "idle", "trigger": None, "error": None, "updated_at": None}
            return dict(job)

    def runtime_snapshot(self) -> dict[str, Any]:
        cfg = self.config_store.get()
        with self._lock:
            queued = sum(1 for j in self._jobs.values() if j.get("status") == "queued")
            running = self._ai_running or any(j.get("status") == "running" for j in self._jobs.values())
        return {
            "alive": self.alive(),
            "paused": False,
            "poll_seconds": cfg.get("poll_seconds", 15),
            "last_poll_ts": int(self._last_poll_ts) if self._last_poll_ts else None,
            "last_poll_text": fmt_ts(self._last_poll_ts, fmt="%H:%M:%S") if self._last_poll_ts else None,
            "last_poll_error": self._last_poll_error,
            "last_kline_ts": self._last_kline_ts,
            "ai_queue": max(queued, self._ai_queue.qsize()),
            "ai_running": bool(running),
        }

    def forget_stock(self, secid: str) -> None:
        with self._lock:
            self._jobs.pop(secid, None)
            self._pending.discard(secid)
            self._ai_retry_after.pop(secid, None)
            self._ai_fail_day.pop(secid, None)
            self._ai_fail_count.pop(secid, None)
            self._last_kline_attempt.pop(secid, None)

    # ------------------------------------------------------------------
    # 主循环
    # ------------------------------------------------------------------
    def _run(self) -> None:
        # 预热放在后台线程里，保证 HTTP 服务尽快可用（行情源慢/不可用时也不阻塞启动）
        try:
            self._bootstrap()
        except Exception as exc:  # noqa: BLE001
            logger.exception("启动预热异常: %s", compact_error(exc))
        finally:
            self._ready.set()
        while not self.stop_event.is_set():
            try:
                now = time.time()
                cfg = self.config_store.get()
                stocks = self.db.list_watchlist()
                live_secids = {s["secid"] for s in stocks}
                with self._lock:
                    for stale_id in list(self._jobs):
                        if stale_id not in live_secids:
                            self._jobs.pop(stale_id, None)
                poll_seconds = max(5, int(cfg.get("poll_seconds", 15)))
                if now - self._last_poll_ts >= poll_seconds:
                    self._poll_once(now, stocks, cfg)
                self._refresh_klines_if_due(now, stocks)
                if now - self._last_schedule_ts >= SCHEDULER_INTERVAL:
                    self._last_schedule_ts = now
                    self._schedule_ai(now, stocks, cfg)
            except Exception as exc:  # noqa: BLE001
                logger.exception("后台主循环异常: %s", compact_error(exc))
            self.stop_event.wait(0.6)

    def _poll_once(self, now: float, stocks: list[dict[str, Any]], cfg: dict[str, Any]) -> None:
        self._last_poll_ts = now
        if not stocks:
            self._last_poll_error = None
            return
        meta = {s["secid"]: s for s in stocks}
        try:
            quotes = market.fetch_quotes([s["secid"] for s in stocks], meta)
            self.store.set_quotes(quotes)
            self._last_poll_error = None if quotes else "行情数据源未返回数据"
        except Exception as exc:  # noqa: BLE001
            self._last_poll_error = compact_error(exc)
            logger.warning("行情轮询失败（保留上一笔缓存）: %s", self._last_poll_error)
            return
        for stock in stocks:
            try:
                self._evaluate_realtime(stock, now, cfg)
            except Exception as exc:  # noqa: BLE001
                logger.exception("实时评估 %s 失败: %s", stock["secid"], compact_error(exc))

    def _fetch_and_store_kline(self, secid: str, now: float | None = None, *, log_errors: bool = False) -> bool:
        ts_now = time.time() if now is None else now
        self._last_kline_attempt[secid] = ts_now
        try:
            bars = market.fetch_kline(secid, limit=250)
            if bars:
                self.store.set_kline(secid, bars, ts_now)
                self._last_kline_ts = int(ts_now)
                return True
            if log_errors:
                logger.warning("K 线为空 %s", secid)
        except Exception as exc:  # noqa: BLE001
            if log_errors:
                logger.warning("K 线获取失败 %s: %s", secid, compact_error(exc))
        return False

    def _refresh_klines_if_due(self, now: float, stocks: list[dict[str, Any]]) -> None:
        if not stocks:
            return
        any_open = any(market.market_status(s.get("market") or "OTHER", now).get("is_open") for s in stocks)
        interval = KLINE_REFRESH_OPEN_SECONDS if any_open else KLINE_REFRESH_CLOSED_SECONDS
        for stock in stocks:
            secid = stock["secid"]
            age = self.store.kline_age(secid, now)
            if age is None:
                last_try = self._last_kline_attempt.get(secid, 0.0)
                if now - last_try >= KLINE_RETRY_SECONDS or last_try == 0.0:
                    self._fetch_and_store_kline(secid, now, log_errors=False)
            elif age >= interval:
                self._fetch_and_store_kline(secid, now, log_errors=False)

    def ensure_stock_data(self, stock: dict[str, Any], *, force: bool = False) -> None:
        """供 API 层按需补齐缓存（细节页/手动复盘）。不抛异常。"""
        secid = stock["secid"]
        now = time.time()
        if force or self.store.get_quote(secid) is None:
            try:
                quotes = market.fetch_quotes([secid], {secid: stock})
                if quotes:
                    self.store.set_quotes(quotes)
            except Exception as exc:  # noqa: BLE001
                logger.debug("按需行情失败 %s: %s", secid, compact_error(exc))
        if force or self.store.get_kline(secid) is None:
            self._fetch_and_store_kline(secid, now, log_errors=False)

    # ------------------------------------------------------------------
    # 复盘调度
    # ------------------------------------------------------------------
    def _schedule_ai(self, now: float, stocks: list[dict[str, Any]], cfg: dict[str, Any]) -> None:
        if not stocks:
            return
        use_ai = bool((cfg.get("ai") or {}).get("enabled", True)) and bool(effective_api_key(cfg)[0])
        if use_ai:
            ok, _reason = self._budget_ok(cfg, now)
            if not ok:
                return
        day = beijing_now(now).strftime("%Y-%m-%d")
        ai_cfg = cfg.get("ai") or {}
        interval = max(60, int(ai_cfg.get("review_interval_minutes") or 120) * 60)
        delay = int(ai_cfg.get("deep_review_delay_minutes") or 10)
        deep_enabled = bool(ai_cfg.get("deep_review_enabled", True))
        source_filter = "deepseek" if use_ai else None
        for stock in stocks:
            secid = stock["secid"]
            market_name = stock.get("market") or "OTHER"
            if market_name not in ("A", "HK", "US"):
                continue
            if self._is_ai_busy(secid):
                continue
            if use_ai:
                if now < self._ai_retry_after.get(secid, 0.0):
                    continue
                if self._ai_fail_day.get(secid) == day and self._ai_fail_count.get(secid, 0) >= AI_FAIL_LIMIT_PER_DAY:
                    continue
            kline = self.store.get_kline(secid)
            quote = self.store.get_quote(secid)
            if not kline or not quote or quote.get("price") is None:
                continue
            trade_date = max(str(kline[-1].get("t") or "")[:10], str(quote.get("trade_date") or "")[:10])
            if not trade_date:
                continue
            # 1) 收盘深度复盘
            if deep_enabled and market.is_after_close_for(market_name, trade_date, delay, now):
                if not self.db.has_report(secid, source=source_filter, trigger="close", trade_date=trade_date):
                    self.request_review(secid, "close")
                    continue
            # 2) 盘中定时复盘
            status = market.market_status(market_name, now)
            if status.get("is_open"):
                fresh_seconds = int((cfg.get("signals") or {}).get("quote_fresh_seconds") or 180)
                fresh_quote = market.apply_staleness(quote, status, fresh_seconds, now)
                if not fresh_quote or fresh_quote.get("stale"):
                    continue
                minutes_left = market.minutes_to_close(market_name, now)
                if minutes_left is not None and minutes_left <= 12:
                    continue
                latest = self.db.latest_report(secid, source=source_filter)
                if latest is None or now - float(latest.get("ts") or 0) >= interval:
                    self.request_review(secid, "initial" if latest is None else "interval")

    def _is_ai_busy(self, secid: str) -> bool:
        with self._lock:
            job = self._jobs.get(secid)
            return bool(job and job.get("status") in ("queued", "running"))

    def _budget_ok(self, cfg: dict[str, Any], now: float | None = None) -> tuple[bool, str]:
        day = beijing_now(now).strftime("%Y-%m-%d")
        usage = self.db.usage_get(day)
        ai_cfg = cfg.get("ai") or {}
        call_limit = int(ai_cfg.get("daily_call_limit") or 50)
        token_budget = int(ai_cfg.get("daily_token_budget") or 600000)
        if int(usage.get("calls") or 0) >= call_limit:
            return False, f"今日 AI 调用次数已达上限（{call_limit} 次），可在设置中调高上限或明日再试"
        if int(usage.get("total_tokens") or 0) >= token_budget:
            return False, f"今日 AI Token 用量已达预算上限（{token_budget:,}），可在设置中调高预算或明日再试"
        return True, ""

    def request_review(self, secid: str, trigger: str = "manual") -> str:
        """返回 queued / busy / not_found。"""
        if not self.db.get_stock(secid):
            return "not_found"
        with self._lock:
            job = self._jobs.get(secid)
            if job and job.get("status") in ("queued", "running"):
                return "busy"
            self._jobs[secid] = {"status": "queued", "trigger": trigger, "error": None, "updated_at": int(time.time())}
            self._pending.add(secid)
            self._ai_queue.put({"secid": secid, "trigger": trigger})
        return "queued"

    def request_review_all(self, trigger: str = "manual") -> int:
        count = 0
        for stock in self.db.list_watchlist():
            if self.request_review(stock["secid"], trigger) == "queued":
                count += 1
        return count

    # ------------------------------------------------------------------
    # AI 线程
    # ------------------------------------------------------------------
    def _ai_loop(self) -> None:
        while not self.stop_event.is_set():
            try:
                job = self._ai_queue.get(timeout=0.5)
            except queue.Empty:
                continue
            if job is None:
                break
            secid = str(job.get("secid") or "")
            trigger = str(job.get("trigger") or "manual")
            stock = self.db.get_stock(secid)
            if not stock:
                with self._lock:
                    self._jobs.pop(secid, None)
                    self._pending.discard(secid)
                continue
            self._job_set(secid, "running", trigger, None)
            with self._lock:
                self._pending.discard(secid)
                self._ai_running = True
            try:
                self._run_ai_job(stock, trigger)
            except Exception as exc:  # noqa: BLE001
                err = compact_error(exc)
                logger.exception("AI 复盘任务异常 %s: %s", secid, err)
                self._job_set(secid, "error", trigger, err)
            finally:
                with self._lock:
                    self._ai_running = False

    def _build_review_context(self, stock: dict[str, Any], now: float, cfg: dict[str, Any]) -> dict[str, Any] | None:
        secid = stock["secid"]
        # 尽量刷新一次最新报价（失败则使用缓存）
        try:
            quotes = market.fetch_quotes([secid], {secid: stock})
            if quotes:
                self.store.set_quotes(quotes)
        except Exception as exc:  # noqa: BLE001
            logger.debug("复盘前刷新行情失败 %s: %s", secid, compact_error(exc))
        quote = self.store.get_quote(secid)
        kline = self.store.get_kline(secid)
        if not kline or len(kline) < 10:
            if self._fetch_and_store_kline(secid, now, log_errors=True):
                kline = self.store.get_kline(secid)
        if not quote or quote.get("price") is None:
            return None
        if not kline or len(kline) < 10:
            return None
        market_name = stock.get("market") or "OTHER"
        status = market.market_status(market_name, now)
        fresh_seconds = int((cfg.get("signals") or {}).get("quote_fresh_seconds") or 180)
        quote = market.apply_staleness(quote, status, fresh_seconds, now) or quote
        self.store.set_quotes({secid: quote})
        latest_ai = self.db.latest_report(secid, source="deepseek")
        analysis_pure = engine.analyze(kline, quote, stock, cfg, None, now)
        intraday = self._get_intraday(secid, market_name, status, now)
        announcements = self._get_announcements(secid, stock, now)
        news_items = self._news_for_prompt(stock, now, cfg)
        local_payload = engine.build_local_report(
            stock, quote, analysis_pure["indicators"], analysis_pure["stats"], analysis_pure["analysis"], now
        )
        return {
            "secid": secid, "stock": stock, "quote": quote, "kline": kline, "status": status,
            "analysis_pure": analysis_pure, "latest_ai": latest_ai, "intraday": intraday,
            "announcements": announcements, "news": news_items, "local_payload": local_payload,
        }

    def _run_ai_job(self, stock: dict[str, Any], trigger: str) -> None:
        secid = stock["secid"]
        now = time.time()
        cfg = self.config_store.get()
        ctx = self._build_review_context(stock, now, cfg)
        if ctx is None:
            self._fail_ai(secid, trigger, "未获取到足够的历史行情或最新报价，暂时无法复盘", now)
            return
        quote = ctx["quote"]
        kline = ctx["kline"]
        bars = ctx["analysis_pure"]["bars"]
        trade_date = max(str(kline[-1].get("t") or "")[:10], str(quote.get("trade_date") or "")[:10])
        price = to_float(quote.get("price"))
        local_payload = ctx["local_payload"]
        use_ai = bool((cfg.get("ai") or {}).get("enabled", True)) and bool(effective_api_key(cfg)[0])
        if not use_ai:
            report_id = self.db.save_report(
                secid=secid, ts=int(now), trade_date=trade_date, source="local", trigger=trigger,
                model=engine.RULE_VERSION, action=local_payload["action"], confidence=local_payload["confidence"],
                summary=local_payload["summary"], price_at_review=price, payload=local_payload,
                prompt_tokens=0, completion_tokens=0, total_tokens=0, cost=0.0, duration_ms=0, error=None,
            )
            self._job_set(secid, "idle", trigger, None)
            logger.info("本地规则复盘完成 %s trigger=%s action=%s score=%.1f", secid, trigger, local_payload["action"], ctx["analysis_pure"]["analysis"]["score"])
            self._on_report_ready(stock, trigger, report_id, time.time())
            return

        ok, reason = self._budget_ok(cfg, now)
        if not ok:
            self._fail_ai(secid, trigger, reason, now, ctx=ctx, trade_date=trade_date)
            return
        system, user = engine.build_ai_prompt(
            stock, quote, ctx["analysis_pure"]["indicators"], ctx["analysis_pure"]["stats"],
            ctx["analysis_pure"]["analysis"], bars, ctx["announcements"], ctx["intraday"], now,
            market_status=ctx["status"], news_items=ctx.get("news"),
        )
        client = ai.DeepSeekClient(cfg)
        try:
            obj, meta = client.chat_json(system, user)
            payload = engine.normalize_ai_report(obj, local_payload)
        except Exception as exc:  # noqa: BLE001
            err = compact_error(exc)
            logger.warning("DeepSeek 复盘失败 %s: %s", secid, err)
            self._fail_ai(secid, trigger, err, now, ctx=ctx, trade_date=trade_date)
            return
        if not self.db.get_stock(secid):
            self._job_set(secid, "idle", trigger, None)
            return
        usage = meta.get("usage") or {}
        prompt_tokens = int(usage.get("prompt_tokens") or 0)
        completion_tokens = int(usage.get("completion_tokens") or 0)
        total_tokens = int(usage.get("total_tokens") or (prompt_tokens + completion_tokens))
        cost = float(meta.get("cost") or 0.0)
        duration_ms = int(meta.get("duration_ms") or 0)
        report_id = self.db.save_report(
            secid=secid, ts=int(time.time()), trade_date=trade_date, source="deepseek", trigger=trigger,
            model=str(meta.get("model") or "deepseek-chat"), action=payload["action"], confidence=payload["confidence"],
            summary=payload["summary"], price_at_review=price, payload=payload,
            prompt_tokens=prompt_tokens, completion_tokens=completion_tokens, total_tokens=total_tokens,
            cost=cost, duration_ms=duration_ms, error=None,
        )
        day = beijing_now(now).strftime("%Y-%m-%d")
        self.db.usage_add(day, prompt_tokens=prompt_tokens, completion_tokens=completion_tokens, total_tokens=total_tokens, cost=cost, calls=1)
        with self._lock:
            self._ai_retry_after.pop(secid, None)
            self._ai_fail_day.pop(secid, None)
            self._ai_fail_count.pop(secid, None)
        self._job_set(secid, "idle", trigger, None)
        logger.info(
            "DeepSeek 复盘完成 %s trigger=%s action=%s conf=%s tokens=%s cost=%.4f duration=%dms",
            secid, trigger, payload["action"], payload["confidence"], total_tokens, cost, duration_ms,
        )
        self._on_report_ready(stock, trigger, report_id, time.time())

    def _fail_ai(
        self, secid: str, trigger: str, error: str, now: float, *,
        ctx: dict[str, Any] | None = None, trade_date: str | None = None,
    ) -> None:
        day = beijing_now(now).strftime("%Y-%m-%d")
        with self._lock:
            self._ai_retry_after[secid] = now + AI_RETRY_SECONDS
            if self._ai_fail_day.get(secid) != day:
                self._ai_fail_day[secid] = day
                self._ai_fail_count[secid] = 0
            self._ai_fail_count[secid] = self._ai_fail_count.get(secid, 0) + 1
        # 若该股票尚无任何复盘，保存一份本地规则复盘兜底，保证界面有内容可看
        try:
            if ctx is not None and self.db.get_stock(secid) and self.db.latest_report(secid) is None:
                payload = dict(ctx["local_payload"])
                payload["data_notes"] = (payload.get("data_notes") or "") + f" AI 调用失败，已回退本地规则复盘：{error}"
                self.db.save_report(
                    secid=secid, ts=int(now), trade_date=trade_date, source="local", trigger="fallback",
                    model=engine.RULE_VERSION, action=payload["action"], confidence=payload["confidence"],
                    summary=payload["summary"], price_at_review=to_float(ctx["quote"].get("price")),
                    payload=payload, error=error,
                )
        except Exception as exc:  # noqa: BLE001
            logger.warning("保存本地兜底复盘失败 %s: %s", secid, compact_error(exc))
        self._job_set(secid, "error", trigger, error)
        logger.warning("AI 复盘失败 %s trigger=%s: %s", secid, trigger, error)

    def _get_intraday(self, secid: str, market_name: str, status: dict[str, Any], now: float) -> dict[str, Any]:
        max_age = 25.0 if status.get("is_open") else 600.0
        cached = self.store.get_intraday(secid, max_age=max_age, now=now)
        if cached:
            return cached["data"]
        try:
            data = market.fetch_intraday(secid)
            self.store.set_intraday(secid, data, now)
            return data
        except Exception as exc:  # noqa: BLE001
            logger.debug("分时获取失败 %s: %s", secid, compact_error(exc))
            return {"date": None, "prev_close": None, "points": []}

    def _get_announcements(self, secid: str, stock: dict[str, Any], now: float) -> list[dict[str, str]]:
        cached = self.store.get_announcements(secid, max_age=1800.0, now=now)
        if cached is not None:
            return cached
        try:
            items = market.fetch_announcements(stock.get("code") or "", stock.get("market") or "OTHER", limit=5)
        except Exception as exc:  # noqa: BLE001
            logger.debug("公告获取失败 %s: %s", secid, compact_error(exc))
            items = []
        self.store.set_announcements(secid, items, now)
        return items

    # ------------------------------------------------------------------
    # 自选股资讯监测
    # ------------------------------------------------------------------
    def _news_loop(self) -> None:
        while not self.stop_event.is_set():
            try:
                cfg = self.config_store.get()
                ncfg = cfg.get("news") or {}
                if ncfg.get("enabled", True):
                    now = time.time()
                    for stock in self.db.list_watchlist():
                        if self.stop_event.is_set():
                            break
                        if (stock.get("market") or "A") != "A":
                            continue
                        self._refresh_news(stock, now, cfg, allow_trigger=True)
                self.stop_event.wait(3.0)
            except Exception as exc:  # noqa: BLE001
                logger.exception("自选股资讯监测循环异常: %s", compact_error(exc))
                self.stop_event.wait(5.0)

    def _refresh_news(self, stock: dict[str, Any], now: float, cfg: dict[str, Any] | None = None,
                      *, allow_trigger: bool = False, force: bool = False) -> list[dict[str, Any]]:
        """刷新单只 A 股的公告+财经资讯并落库；按 poll_minutes 节流。

        有重要新资讯且开启 ai_review_on_material 时，按冷却/每日次数/预算限制触发一次
        trigger=news 的 AI 复评（真实交易时段由 _on_report_ready 走实时评估）。
        """
        secid = str(stock.get("secid") or "")
        market_name = stock.get("market") or "A"
        cfg = cfg or self.config_store.get()
        ncfg = cfg.get("news") or {}
        if not secid or market_name != "A":
            return []
        limit = max(5, min(30, int(ncfg.get("display_limit") or 12)))
        if not ncfg.get("enabled", True):
            return self.db.list_news(secid, limit=limit)
        interval = max(5, min(120, int(ncfg.get("poll_minutes") or 15))) * 60
        with self._news_lock:
            last = self._news_fetched.get(secid, 0.0)
            if not force and last and (now - last) < interval:
                return self.db.list_news(secid, limit=limit)
            code = str(stock.get("code") or "")
            name = str(stock.get("name") or "")
            fetch_limit = max(4, min(12, int(ncfg.get("fetch_limit") or 8)))
            try:
                items = market.fetch_stock_news(code, name, "A", limit=fetch_limit)
            except Exception as exc:  # noqa: BLE001
                logger.debug("自选股资讯获取失败 %s: %s", secid, compact_error(exc))
                items = []
            self._news_fetched[secid] = now
            if not items:
                return self.db.list_news(secid, limit=limit)
            try:
                new_items = self.db.upsert_news_items(secid, items, int(now))
            except Exception as exc:  # noqa: BLE001
                logger.warning("自选股资讯落库失败 %s: %s", secid, compact_error(exc))
                return self.db.list_news(secid, limit=limit)
            try:
                self.db.prune_news(int(now - 30 * 86400))
            except Exception:  # noqa: BLE001
                pass
            if allow_trigger and new_items:
                self._maybe_trigger_news_review(stock, new_items, cfg, now)
            return self.db.list_news(secid, limit=limit)

    def _maybe_trigger_news_review(self, stock: dict[str, Any], new_items: list[dict[str, Any]],
                                   cfg: dict[str, Any], now: float) -> bool:
        secid = str(stock.get("secid") or "")
        ncfg = cfg.get("news") or {}
        if not secid or not new_items:
            return False
        if not ncfg.get("ai_review_on_material", True):
            return False
        if not bool((cfg.get("ai") or {}).get("enabled", True)) or not effective_api_key(cfg)[0]:
            return False
        age_h = max(1, min(168, int(ncfg.get("trigger_max_age_hours") or 24)))
        cutoff = int(now - age_h * 3600)
        fresh = [
            it for it in new_items
            if it.get("material") and int(it.get("published_ts") or 0) >= cutoff
        ]
        if not fresh:
            return False
        if self._is_ai_busy(secid):
            logger.info("资讯触发复评跳过 %s：该股已有 AI 任务在队列/运行中", secid)
            return False
        if now < self._ai_retry_after.get(secid, 0.0):
            return False
        day = beijing_now(now).strftime("%Y-%m-%d")
        if self._ai_fail_day.get(secid) == day and self._ai_fail_count.get(secid, 0) >= AI_FAIL_LIMIT_PER_DAY:
            return False
        cooldown = max(5, min(720, int(ncfg.get("trigger_cooldown_minutes") or 60))) * 60
        try:
            last_ts = float(self.db.meta_get(f"news_trigger_ts:{secid}", "0") or 0)
        except (TypeError, ValueError):
            last_ts = 0.0
        if last_ts and (now - last_ts) < cooldown:
            logger.info("资讯触发复评冷却中 %s（距上次 %.0f 秒）", secid, now - last_ts)
            return False
        max_count = max(1, min(10, int(ncfg.get("max_ai_triggers_per_day") or 3)))
        count_key = f"news_trigger_count:{secid}:{day}"
        try:
            count = int(self.db.meta_get(count_key, "0") or 0)
        except (TypeError, ValueError):
            count = 0
        if count >= max_count:
            logger.info("资讯触发复评已达每日上限 %s（%d/%d）", secid, count, max_count)
            return False
        ok, reason = self._budget_ok(cfg, now)
        if not ok:
            logger.info("资讯触发复评跳过 %s：%s", secid, reason)
            return False
        result = self.request_review(secid, "news")
        if result != "queued":
            return False
        self.db.meta_set(f"news_trigger_ts:{secid}", str(int(now)))
        self.db.meta_set(count_key, str(count + 1))
        titles = "；".join(truncate_text(str(it.get("title") or ""), 44) for it in fresh[:2])
        logger.info("自选股资讯触发 AI 复评 %s：%s", secid, titles)
        return True

    def _news_for_prompt(self, stock: dict[str, Any], now: float, cfg: dict[str, Any]) -> list[dict[str, Any]]:
        """AI 复盘前确保资讯尽量新鲜（不触发额外 AI 复评），返回库中最近资讯。"""
        secid = str(stock.get("secid") or "")
        ncfg = cfg.get("news") or {}
        if (stock.get("market") or "A") == "A" and ncfg.get("enabled", True):
            try:
                self._refresh_news(stock, now, cfg, allow_trigger=False)
            except Exception as exc:  # noqa: BLE001
                logger.debug("复盘前刷新资讯失败 %s: %s", secid, compact_error(exc))
        if not secid:
            return []
        return self.db.list_news(secid, limit=30)

    # ------------------------------------------------------------------
    # 实时评估与信号
    # ------------------------------------------------------------------
    def _evaluate_realtime(self, stock: dict[str, Any], now: float, cfg: dict[str, Any] | None = None) -> None:
        secid = stock["secid"]
        market_name = stock.get("market") or "OTHER"
        if market_name not in ("A", "HK", "US"):
            return
        if not (cfg or self.config_store.get()).get("signals", {}).get("enabled", True):
            return
        quote = self.store.get_quote(secid)
        kline = self.store.get_kline(secid)
        if not quote or not kline:
            return
        status = market.market_status(market_name, now)
        if not status.get("is_open"):
            return
        cfg = cfg or self.config_store.get()
        fresh_seconds = int((cfg.get("signals") or {}).get("quote_fresh_seconds") or 180)
        quote = market.apply_staleness(quote, status, fresh_seconds, now)
        if quote is None or quote.get("stale") or quote.get("price") is None:
            if quote is not None:
                self.store.set_quotes({secid: quote})
            return
        self.store.set_quotes({secid: quote})
        latest_ai = self.db.latest_report(secid, source="deepseek")
        analysis = engine.analyze(kline, quote, stock, cfg, latest_ai, now)["analysis"]
        self._maybe_emit_signal(
            stock, quote, analysis, kind="realtime", report_id=analysis.get("ai_report_id"),
            now=now, notify=True,
        )

    def _on_report_ready(self, stock: dict[str, Any], trigger: str, report_id: int | None, now: float) -> None:
        """一份复盘落库后：盘中按实时逻辑评估；收盘后自动复盘可按收盘价评估并提示。"""
        secid = stock["secid"]
        if not self.db.get_stock(secid):
            return
        cfg = self.config_store.get()
        if not (cfg.get("signals") or {}).get("enabled", True):
            return
        market_name = stock.get("market") or "OTHER"
        if market_name not in ("A", "HK", "US"):
            return
        quote = self.store.get_quote(secid)
        kline = self.store.get_kline(secid)
        if not quote or not kline or quote.get("price") is None:
            return
        status = market.market_status(market_name, now)
        fresh_seconds = int((cfg.get("signals") or {}).get("quote_fresh_seconds") or 180)
        quote = market.apply_staleness(quote, status, fresh_seconds, now)
        if quote is None:
            return
        self.store.set_quotes({secid: quote})
        if status.get("is_open") and not quote.get("stale"):
            self._evaluate_realtime(stock, now, cfg)
            return
        if status.get("is_open"):
            # 盘中但行情已陈旧：不基于旧价发信号
            return
        # 非交易时段 / 行情 stale：只有自动复盘才触发“收盘复盘”提醒，手动点击不打扰
        if trigger not in ("close", "interval", "initial", "fallback", "news"):
            return
        if not (cfg.get("signals") or {}).get("notify_on_close", True):
            return
        latest_ai = self.db.latest_report(secid, source="deepseek")
        analysis = engine.analyze(kline, quote, stock, cfg, latest_ai, now)["analysis"]
        review_kind = "news" if trigger == "news" else "review"
        self._maybe_emit_signal(
            stock, quote, analysis, kind=review_kind, report_id=report_id, now=now, notify=True
        )

    def _maybe_emit_signal(
        self, stock: dict[str, Any], quote: dict[str, Any], analysis: dict[str, Any],
        *, kind: str, report_id: int | None, now: float, notify: bool,
    ) -> int | None:
        secid = stock["secid"]
        zone = analysis.get("zone")
        score = float(analysis.get("score") or 0.0)
        if zone not in ("BUY", "SELL"):
            with self._signal_lock:
                state = self.db.get_signal_state(secid)
                if state and state.get("zone") != "NEUTRAL":
                    self.db.set_signal_state(secid, "NEUTRAL", score, now=int(now))
            return None
        with self._signal_lock:
            state = self.db.get_signal_state(secid) or {
                "zone": "NEUTRAL", "last_score": None, "last_signal_ts": None, "last_direction": None,
            }
            if state.get("zone") == zone:
                self.db.set_signal_state(secid, zone, score, now=int(now))
                return None
            cfg = self.config_store.get()
            cooldown_sec = max(0, int((cfg.get("signals") or {}).get("cooldown_minutes") or 180)) * 60
            last_dir = state.get("last_direction")
            last_ts = state.get("last_signal_ts")
            if last_dir == zone and last_ts and (now - float(last_ts)) < cooldown_sec:
                # 同方向冷却中：更新区域但不再通知
                self.db.set_signal_state(secid, zone, score, now=int(now))
                logger.info("信号处于冷却期，跳过 %s %s", secid, zone)
                return None
            price = to_float(quote.get("price"))
            if price is None:
                return None
            strong = analysis.get("strength") == "strong"
            strength = "strong" if strong else "normal"
            title, message = self._format_signal(stock, quote, analysis, kind, strength, now)
            source = "rule+ai" if float(analysis.get("ai_bias") or 0.0) != 0 else "rule"
            reasons = list(analysis.get("reasons") or [])[:5]
            sig_id = self.db.add_signal(
                ts=int(now), secid=secid, code=str(stock.get("code") or ""), name=str(stock.get("name") or ""),
                kind=kind, action=zone, strength=strength, price=price, pct=to_float(quote.get("pct")),
                score=score, source=source, title=title, message=message, reasons=reasons, report_id=report_id,
            )
            self.db.set_signal_state(secid, zone, score, signal_ts=int(now), signal_direction=zone, now=int(now))
            logger.info("生成信号 #%s %s %s %s score=%.1f source=%s", sig_id, secid, zone, strength, score, source)
            if notify:
                self._notify_queue.put({"signal_id": sig_id, "title": title, "body": message})
            return sig_id

    def _format_signal(
        self, stock: dict[str, Any], quote: dict[str, Any], analysis: dict[str, Any],
        kind: str, strength: str, now: float,
    ) -> tuple[str, str]:
        name = str(stock.get("name") or quote.get("name") or "股票")
        code = str(stock.get("code") or quote.get("code") or "")
        action = analysis.get("zone") or "BUY"
        score = float(analysis.get("score") or 0.0)
        price = to_float(quote.get("price")) or 0.0
        pct = to_float(quote.get("pct")) or 0.0
        tz = tz_for_market(stock.get("market") or "A")
        tz_text = market.market_status(stock.get("market") or "OTHER", now).get("tz_label") or "北京时间"
        now_text = fmt_ts(now, tz=tz, fmt="%m-%d %H:%M")
        if kind == "realtime":
            label = "买入时机" if action == "BUY" else "卖出时机"
            if strength == "strong":
                label = "强" + label
            title = f"{label} · {name}"
        elif kind == "news":
            label = "关注买入" if action == "BUY" else "注意减仓"
            if strength == "strong":
                label = "强" + label
            title = f"资讯驱动 · {label} · {name}"
        else:
            label = "关注买入" if action == "BUY" else "注意减仓"
            if strength == "strong":
                label = "强" + label
            title = f"收盘复盘 · {label} · {name}"
        lines = [f"{name}（{code}）现价 {price:.2f}（{pct:+.2f}%）"]
        lines.append(f"综合评分 {score:+.1f}（{analysis.get('action_text') or ''}）｜{'强信号' if strength == 'strong' else '一般信号'}｜来源：{'规则+DeepSeek' if float(analysis.get('ai_bias') or 0) else '量化规则'}")
        reasons = list(analysis.get("reasons") or [])[:4]
        if reasons:
            lines.append("触发依据：")
            lines.extend(f"· {truncate_text(r, 110)}" for r in reasons)
        if kind == "news":
            try:
                news_rows = self.db.list_news(stock["secid"], limit=4)
                material = next((x for x in news_rows if x.get("material")), news_rows[0] if news_rows else None)
                if material:
                    lines.append(
                        f"相关资讯：{truncate_text(str(material.get('title') or ''), 86)}"
                        f"（{material.get('source') or '资讯'}）"
                    )
            except Exception:  # noqa: BLE001
                pass
            lines.append("触发背景：自选资讯监测发现重要新资讯后临时复评。")
            try:
                st = market.market_status(stock.get("market") or "OTHER", now)
                if not st.get("is_open"):
                    lines.append("当前非交易时段，以上为下一交易日参考。")
            except Exception:  # noqa: BLE001
                pass
        # AI 观点（若在有效期内且方向明确）
        ai_action = analysis.get("ai_action")
        if analysis.get("ai_report_id") and ai_action in ("BUY", "SELL", "HOLD", "WATCH"):
            rep = self.db.latest_report(stock["secid"], source="deepseek")
            if rep and rep.get("id") == analysis.get("ai_report_id"):
                action_cn = {"BUY": "偏多/买入", "SELL": "偏空/卖出", "HOLD": "持有观察", "WATCH": "观望"}.get(ai_action, ai_action)
                ai_line = f"AI 观点：{action_cn}，信心 {rep.get('confidence')}/100"
                if rep.get("summary"):
                    ai_line += f"；{truncate_text(str(rep['summary']), 150)}"
                lines.append(ai_line)
        # 参考价位：优先使用最新一份复盘（同交易日/最近）中的计划
        plan_lines = self._plan_lines_for_signal(stock, quote, action)
        lines.extend(plan_lines)
        lines.append(f"时间：{now_text}（{tz_text}）")
        lines.append("仅供参考，不构成投资建议。市场有风险，决策需谨慎。")
        return title, "\n".join(lines)

    def _plan_lines_for_signal(self, stock: dict[str, Any], quote: dict[str, Any], action: str) -> list[str]:
        """从最近复盘 payload 提取计划价位；若没有则按关键位与 ATR 粗略给出。"""
        secid = stock["secid"]
        rep = self.db.latest_report(secid)
        payload: dict[str, Any] = {}
        if rep:
            try:
                raw = json.loads(rep.get("payload") or "{}")
                if isinstance(raw, dict):
                    payload = raw
            except (json.JSONDecodeError, TypeError):
                payload = {}
        buy_plan = payload.get("buy_plan") if isinstance(payload.get("buy_plan"), dict) else {}
        sell_plan = payload.get("sell_plan") if isinstance(payload.get("sell_plan"), dict) else {}
        if not buy_plan or not sell_plan:
            # 以关键位与 ATR 兜底构造（仅用于通知中的参考）
            kline = self.store.get_kline(secid) or []
            price = to_float(quote.get("price")) or 0.0
            atr = price * 0.03
            levels = {"support": [], "resistance": []}
            if kline:
                try:
                    bars = engine.effective_daily(kline, quote)
                    ind = engine.compute_indicators(bars)
                    atr = float(ind.get("atr14") or atr)
                    levels = engine.compute_key_levels(bars, ind)
                except Exception:  # noqa: BLE001
                    pass
            s1 = (levels.get("support") or [max(price - 1.5 * atr, 0.01)])[0]
            r1 = (levels.get("resistance") or [price + 1.5 * atr])[0]
            if not buy_plan:
                buy_plan = {
                    "zone_low": round(s1, 2),
                    "zone_high": round(max(s1, min(price, s1 + 0.55 * atr)), 2),
                    "stop_loss": round(max(0.01, s1 - 0.8 * atr), 2),
                    "take_profit": round(max(r1, s1 + 1.5 * atr), 2),
                }
            if not sell_plan:
                sell_plan = {
                    "zone_low": round(r1, 2),
                    "zone_high": round(max(r1, r1 + 0.4 * atr), 2),
                }
        lines: list[str] = []
        if action == "BUY":
            bz_low, bz_high = to_float(buy_plan.get("zone_low")), to_float(buy_plan.get("zone_high"))
            if bz_low is not None and bz_high is not None:
                lines.append(f"参考买入区：{bz_low:.2f}–{bz_high:.2f}")
            stop, target = to_float(buy_plan.get("stop_loss")), to_float(buy_plan.get("take_profit"))
            extra: list[str] = []
            if stop is not None:
                extra.append(f"止损 {stop:.2f}")
            if target is not None:
                extra.append(f"目标 {target:.2f}")
            if extra:
                lines.append("；".join(extra))
            sz_low, sz_high = to_float(sell_plan.get("zone_low")), to_float(sell_plan.get("zone_high"))
            if sz_low is not None and sz_high is not None:
                lines.append(f"上方减仓参考：{sz_low:.2f}–{sz_high:.2f}")
        else:
            sz_low, sz_high = to_float(sell_plan.get("zone_low")), to_float(sell_plan.get("zone_high"))
            if sz_low is not None and sz_high is not None:
                lines.append(f"参考减仓区：{sz_low:.2f}–{sz_high:.2f}")
            bz_low = to_float(buy_plan.get("zone_low"))
            stop = to_float(buy_plan.get("stop_loss"))
            if bz_low is not None:
                lines.append(f"下方支撑参考：{bz_low:.2f}" + (f"；跌破 {stop:.2f} 需严格防守" if stop is not None else ""))
        return lines

    # ------------------------------------------------------------------
    # 通知线程
    # ------------------------------------------------------------------
    def _notify_loop(self) -> None:
        while not self.stop_event.is_set():
            try:
                job = self._notify_queue.get(timeout=0.5)
            except queue.Empty:
                continue
            if job is None:
                break
            sig_id = job.get("signal_id")
            try:
                results = self.notifier.send(str(job.get("title") or ""), str(job.get("body") or ""), {"signal_id": sig_id})
                if not isinstance(results, list):
                    results = []
                clean: list[dict[str, Any]] = []
                for item in results:
                    if isinstance(item, dict):
                        clean.append({
                            "channel": str(item.get("channel") or "unknown"),
                            "ok": bool(item.get("ok")),
                            "error": (str(item.get("error"))[:300] if item.get("error") else None),
                        })
                ok_any = any(item["ok"] for item in clean)
                if sig_id is not None:
                    self.db.update_signal_delivery(int(sig_id), clean, ok_any)
                logger.info("通知发送完成 signal=%s channels=%s", sig_id, [(c["channel"], c["ok"]) for c in clean])
            except Exception as exc:  # noqa: BLE001
                logger.exception("通知发送异常 signal=%s: %s", sig_id, compact_error(exc))
                if sig_id is not None:
                    try:
                        self.db.update_signal_delivery(
                            int(sig_id), [{"channel": "notifier", "ok": False, "error": compact_error(exc)}], False
                        )
                    except Exception:  # noqa: BLE001
                        pass
