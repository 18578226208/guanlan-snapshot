"""行情数据内存缓存（线程安全）。"""

from __future__ import annotations

import threading
import time
from typing import Any


class MarketStore:
    def __init__(self) -> None:
        self.lock = threading.RLock()
        self.quotes: dict[str, dict[str, Any]] = {}
        self.klines: dict[str, list[dict[str, Any]]] = {}
        self.intraday: dict[str, dict[str, Any]] = {}
        self.announcements: dict[str, list[dict[str, str]]] = {}
        self.kline_fetched_at: dict[str, float] = {}
        self.intraday_fetched_at: dict[str, float] = {}
        self.announcements_fetched_at: dict[str, float] = {}

    # quotes
    def get_quote(self, secid: str) -> dict[str, Any] | None:
        with self.lock:
            q = self.quotes.get(secid)
            return dict(q) if q else None

    def set_quotes(self, quotes: dict[str, dict[str, Any]]) -> None:
        with self.lock:
            for secid, quote in quotes.items():
                self.quotes[secid] = dict(quote)

    # klines
    def get_kline(self, secid: str) -> list[dict[str, Any]] | None:
        with self.lock:
            bars = self.klines.get(secid)
            return [dict(b) for b in bars] if bars else None

    def set_kline(self, secid: str, bars: list[dict[str, Any]], fetched_at: float | None = None) -> None:
        with self.lock:
            self.klines[secid] = [dict(b) for b in bars]
            self.kline_fetched_at[secid] = fetched_at if fetched_at is not None else time.time()

    def kline_age(self, secid: str, now: float | None = None) -> float | None:
        with self.lock:
            ts = self.kline_fetched_at.get(secid)
            return None if ts is None else (time.time() if now is None else now) - ts

    # intraday
    def get_intraday(self, secid: str, max_age: float = 20.0, now: float | None = None) -> dict[str, Any] | None:
        with self.lock:
            ts = self.intraday_fetched_at.get(secid)
            data = self.intraday.get(secid)
            if data is None or ts is None:
                return None
            if (time.time() if now is None else now) - ts > max_age:
                return None
            return {"data": data, "fetched_at": ts}

    def set_intraday(self, secid: str, data: dict[str, Any], fetched_at: float | None = None) -> None:
        with self.lock:
            self.intraday[secid] = data
            self.intraday_fetched_at[secid] = fetched_at if fetched_at is not None else time.time()

    # announcements
    def get_announcements(self, secid: str, max_age: float = 1800.0, now: float | None = None) -> list[dict[str, str]] | None:
        with self.lock:
            ts = self.announcements_fetched_at.get(secid)
            if ts is None or (time.time() if now is None else now) - ts > max_age:
                return None
            return [dict(a) for a in self.announcements.get(secid, [])]

    def set_announcements(self, secid: str, items: list[dict[str, str]], fetched_at: float | None = None) -> None:
        with self.lock:
            self.announcements[secid] = [dict(a) for a in items]
            self.announcements_fetched_at[secid] = fetched_at if fetched_at is not None else time.time()

    def remove(self, secid: str) -> None:
        with self.lock:
            for attr in ("quotes", "klines", "intraday", "announcements", "kline_fetched_at",
                         "intraday_fetched_at", "announcements_fetched_at"):
                getattr(self, attr).pop(secid, None)

    def clear(self) -> None:
        with self.lock:
            self.quotes.clear()
            self.klines.clear()
            self.intraday.clear()
            self.announcements.clear()
            self.kline_fetched_at.clear()
            self.intraday_fetched_at.clear()
            self.announcements_fetched_at.clear()

