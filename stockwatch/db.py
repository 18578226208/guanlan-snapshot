"""SQLite 持久化：自选、复盘报告、信号、每日用量、调度状态。"""

from __future__ import annotations

import json
import sqlite3
import time
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Iterator

SEED_STOCKS = [
    ("0.002050", "002050", "三花智控", "A", "AStock"),
    ("1.600519", "600519", "贵州茅台", "A", "AStock"),
    ("0.300750", "300750", "宁德时代", "A", "AStock"),
    ("116.00700", "00700", "腾讯控股", "HK", "HK"),
]

SCHEMA = """
CREATE TABLE IF NOT EXISTS meta (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS watchlist (
    secid TEXT PRIMARY KEY,
    code TEXT NOT NULL,
    name TEXT NOT NULL,
    market TEXT NOT NULL,
    classify TEXT NOT NULL DEFAULT '',
    cost_price REAL,
    shares REAL,
    added_at INTEGER NOT NULL,
    sort_order INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS reports (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    secid TEXT NOT NULL,
    ts INTEGER NOT NULL,
    trade_date TEXT,
    source TEXT NOT NULL,
    trigger TEXT NOT NULL,
    model TEXT,
    action TEXT,
    confidence INTEGER,
    summary TEXT,
    price_at_review REAL,
    payload TEXT NOT NULL,
    prompt_tokens INTEGER NOT NULL DEFAULT 0,
    completion_tokens INTEGER NOT NULL DEFAULT 0,
    total_tokens INTEGER NOT NULL DEFAULT 0,
    cost REAL NOT NULL DEFAULT 0,
    duration_ms INTEGER NOT NULL DEFAULT 0,
    error TEXT
);
CREATE INDEX IF NOT EXISTS idx_reports_secid_ts ON reports(secid, ts DESC, id DESC);
CREATE INDEX IF NOT EXISTS idx_reports_trigger ON reports(secid, trigger, trade_date, source);
CREATE TABLE IF NOT EXISTS signals (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    ts INTEGER NOT NULL,
    secid TEXT NOT NULL,
    code TEXT,
    name TEXT,
    kind TEXT NOT NULL,
    action TEXT NOT NULL,
    strength TEXT,
    price REAL,
    pct REAL,
    score REAL,
    source TEXT,
    title TEXT,
    message TEXT,
    reasons TEXT,
    report_id INTEGER,
    delivery TEXT,
    notified INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_signals_ts ON signals(ts DESC, id DESC);
CREATE INDEX IF NOT EXISTS idx_signals_secid_ts ON signals(secid, ts DESC, id DESC);
CREATE TABLE IF NOT EXISTS signal_state (
    secid TEXT PRIMARY KEY,
    zone TEXT NOT NULL DEFAULT 'NEUTRAL',
    last_score REAL,
    last_signal_ts INTEGER,
    last_direction TEXT,
    updated_at INTEGER
);
CREATE TABLE IF NOT EXISTS usage_daily (
    day TEXT PRIMARY KEY,
    calls INTEGER NOT NULL DEFAULT 0,
    prompt_tokens INTEGER NOT NULL DEFAULT 0,
    completion_tokens INTEGER NOT NULL DEFAULT 0,
    total_tokens INTEGER NOT NULL DEFAULT 0,
    cost REAL NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS radar_candidates (
    secid TEXT PRIMARY KEY,
    code TEXT NOT NULL,
    name TEXT NOT NULL,
    market TEXT NOT NULL DEFAULT 'A',
    price REAL,
    pct REAL,
    score REAL,
    status TEXT NOT NULL DEFAULT 'neutral',
    status_text TEXT,
    rule_zone TEXT NOT NULL DEFAULT 'NEUTRAL',
    mode TEXT,
    episode_started_ts INTEGER,
    ai_action TEXT,
    ai_confidence INTEGER,
    ai_report_id INTEGER,
    ai_ts INTEGER,
    source TEXT,
    model TEXT,
    best_buy_price REAL,
    buy_low REAL,
    buy_high REAL,
    stop_loss REAL,
    take_profit REAL,
    trigger_text TEXT,
    summary TEXT,
    reasons TEXT,
    risks TEXT,
    notified_ts INTEGER,
    notified_kind TEXT,
    signal_id INTEGER,
    last_ai_attempt_ts INTEGER,
    error TEXT,
    updated_at INTEGER NOT NULL,
    created_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_radar_updated ON radar_candidates(updated_at DESC);
CREATE TABLE IF NOT EXISTS stock_news (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    secid TEXT NOT NULL,
    news_id TEXT NOT NULL,
    kind TEXT NOT NULL DEFAULT 'news',
    title TEXT NOT NULL,
    summary TEXT,
    source TEXT,
    url TEXT,
    published_ts INTEGER NOT NULL DEFAULT 0,
    published_text TEXT,
    first_seen_ts INTEGER NOT NULL,
    material INTEGER NOT NULL DEFAULT 0,
    UNIQUE(secid, news_id)
);
CREATE INDEX IF NOT EXISTS idx_news_secid_pub ON stock_news(secid, published_ts DESC);
"""

RADAR_UPSERT_COLUMNS = [
    "secid", "code", "name", "market", "price", "pct", "score", "status", "status_text",
    "rule_zone", "mode", "episode_started_ts", "ai_action", "ai_confidence", "ai_report_id",
    "ai_ts", "source", "model", "best_buy_price", "buy_low", "buy_high", "stop_loss",
    "take_profit", "trigger_text", "summary", "reasons", "risks", "notified_ts",
    "notified_kind", "signal_id", "last_ai_attempt_ts", "error", "updated_at", "created_at",
]


class Database:
    def __init__(self, path: Path | str):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._init()

    @contextmanager
    def _connect(self) -> Iterator[sqlite3.Connection]:
        conn = sqlite3.connect(str(self.path), timeout=15.0)
        conn.row_factory = sqlite3.Row
        try:
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("PRAGMA synchronous=NORMAL")
            yield conn
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    def _init(self) -> None:
        with self._connect() as conn:
            conn.executescript(SCHEMA)
            seeded = conn.execute("SELECT value FROM meta WHERE key='seeded'").fetchone()
            if seeded is None:
                now = int(time.time())
                for i, (secid, code, name, market, classify) in enumerate(SEED_STOCKS):
                    conn.execute(
                        "INSERT OR IGNORE INTO watchlist(secid, code, name, market, classify, added_at, sort_order) "
                        "VALUES (?, ?, ?, ?, ?, ?, ?)",
                        (secid, code, name, market, classify, now + i, i),
                    )
                conn.execute("INSERT OR REPLACE INTO meta(key, value) VALUES ('seeded', '1')")

    # ---------- meta ----------
    def meta_get(self, key: str, default: str | None = None) -> str | None:
        with self._connect() as conn:
            row = conn.execute("SELECT value FROM meta WHERE key=?", (key,)).fetchone()
        return row["value"] if row else default

    def meta_set(self, key: str, value: str) -> None:
        with self._connect() as conn:
            conn.execute("INSERT OR REPLACE INTO meta(key, value) VALUES (?, ?)", (key, value))

    # ---------- watchlist ----------
    def list_watchlist(self) -> list[dict[str, Any]]:
        with self._connect() as conn:
            rows = conn.execute("SELECT * FROM watchlist ORDER BY sort_order ASC, added_at ASC").fetchall()
        return [dict(r) for r in rows]

    def get_stock(self, secid: str) -> dict[str, Any] | None:
        with self._connect() as conn:
            row = conn.execute("SELECT * FROM watchlist WHERE secid=?", (secid,)).fetchone()
        return dict(row) if row else None

    def add_stock(
        self,
        secid: str,
        code: str,
        name: str,
        market: str,
        classify: str = "",
        cost_price: float | None = None,
        shares: float | None = None,
        added_at: int | None = None,
    ) -> dict[str, Any]:
        now = int(added_at if added_at is not None else time.time())
        with self._connect() as conn:
            row = conn.execute("SELECT COALESCE(MAX(sort_order), -1) AS m FROM watchlist").fetchone()
            order = int(row["m"]) + 1
            conn.execute(
                "INSERT INTO watchlist(secid, code, name, market, classify, cost_price, shares, added_at, sort_order) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (secid, code, name, market, classify, cost_price, shares, now, order),
            )
        return self.get_stock(secid) or {}

    def update_stock(self, secid: str, cost_price: float | None, shares: float | None) -> dict[str, Any] | None:
        with self._connect() as conn:
            conn.execute(
                "UPDATE watchlist SET cost_price=?, shares=? WHERE secid=?",
                (cost_price, shares, secid),
            )
        return self.get_stock(secid)

    def remove_stock(self, secid: str) -> bool:
        with self._connect() as conn:
            cur = conn.execute("DELETE FROM watchlist WHERE secid=?", (secid,))
            conn.execute("DELETE FROM signal_state WHERE secid=?", (secid,))
            conn.execute("DELETE FROM signals WHERE secid=?", (secid,))
            conn.execute("DELETE FROM reports WHERE secid=?", (secid,))
            conn.execute("DELETE FROM stock_news WHERE secid=?", (secid,))
        return cur.rowcount > 0

    # ---------- radar ----------
    def upsert_radar_candidate(self, data: dict[str, Any]) -> None:
        now = int(data.get("updated_at") or time.time())
        row: dict[str, Any] = {}
        for col in RADAR_UPSERT_COLUMNS:
            val = data.get(col)
            if col in ("reasons", "risks") and isinstance(val, (list, tuple)):
                val = json.dumps(list(val), ensure_ascii=False)
            row[col] = val
        row["updated_at"] = now
        if row.get("created_at") is None:
            existing = self.get_radar_candidate(str(data.get("secid") or ""))
            row["created_at"] = existing["created_at"] if existing else now
        if not row.get("market"):
            row["market"] = "A"
        if not row.get("status"):
            row["status"] = "neutral"
        if not row.get("rule_zone"):
            row["rule_zone"] = "NEUTRAL"
        cols = ", ".join(RADAR_UPSERT_COLUMNS)
        placeholders = ", ".join("?" for _ in RADAR_UPSERT_COLUMNS)
        updates = ", ".join(f"{col}=excluded.{col}" for col in RADAR_UPSERT_COLUMNS if col not in ("secid", "created_at"))
        with self._connect() as conn:
            conn.execute(
                f"INSERT INTO radar_candidates({cols}) VALUES ({placeholders}) "
                f"ON CONFLICT(secid) DO UPDATE SET {updates}",
                [row[c] for c in RADAR_UPSERT_COLUMNS],
            )

    def get_radar_candidate(self, secid: str) -> dict[str, Any] | None:
        with self._connect() as conn:
            row = conn.execute("SELECT * FROM radar_candidates WHERE secid=?", (secid,)).fetchone()
        return dict(row) if row else None

    def list_radar_candidates(self, limit: int = 100, since_ts: int | None = None) -> list[dict[str, Any]]:
        sql = "SELECT * FROM radar_candidates"
        params: list[Any] = []
        if since_ts is not None:
            sql += " WHERE updated_at >= ?"
            params.append(int(since_ts))
        sql += " ORDER BY updated_at DESC LIMIT ?"
        params.append(int(limit))
        with self._connect() as conn:
            rows = conn.execute(sql, params).fetchall()
        return [dict(r) for r in rows]

    def delete_radar_candidate(self, secid: str) -> None:
        with self._connect() as conn:
            conn.execute("DELETE FROM radar_candidates WHERE secid=?", (secid,))

    def prune_radar_candidates(self, older_than_ts: int) -> int:
        with self._connect() as conn:
            cur = conn.execute("DELETE FROM radar_candidates WHERE updated_at < ?", (int(older_than_ts),))
        return cur.rowcount

    def count_reports(
        self,
        *,
        source: str | None = None,
        trigger: str | None = None,
        since_ts: int | None = None,
        until_ts: int | None = None,
    ) -> int:
        sql = "SELECT COUNT(*) AS c FROM reports WHERE 1=1"
        params: list[Any] = []
        if source:
            sql += " AND source=?"
            params.append(source)
        if trigger:
            sql += " AND trigger=?"
            params.append(trigger)
        if since_ts is not None:
            sql += " AND ts >= ?"
            params.append(int(since_ts))
        if until_ts is not None:
            sql += " AND ts < ?"
            params.append(int(until_ts))
        with self._connect() as conn:
            row = conn.execute(sql, params).fetchone()
        return int(row["c"]) if row else 0

    # ---------- 自选股资讯 ----------
    def upsert_news_items(self, secid: str, items: list[dict[str, Any]], now: int) -> list[dict[str, Any]]:
        """写入/更新资讯，返回首次出现的新条目（first_seen_ts=now）。

        news_id 在同一 secid 下唯一；重复条目只更新标题/摘要/发布时间，不重复触发提醒。
        """
        new_items: list[dict[str, Any]] = []
        with self._connect() as conn:
            for item in items:
                news_id = str(item.get("news_id") or "").strip()
                title = str(item.get("title") or "").strip()
                if not news_id or not title:
                    continue
                values = (
                    str(item.get("kind") or "news"), title,
                    str(item.get("summary") or "")[:400],
                    str(item.get("source") or "")[:60],
                    str(item.get("url") or "")[:500],
                    int(item.get("published_ts") or 0),
                    str(item.get("published_text") or "")[:32],
                    int(now),
                    1 if item.get("material") else 0,
                )
                row = conn.execute(
                    "SELECT id FROM stock_news WHERE secid=? AND news_id=?", (secid, news_id)
                ).fetchone()
                if row is not None:
                    conn.execute(
                        "UPDATE stock_news SET kind=?, title=?, summary=?, source=?, url=?, "
                        "published_ts=?, published_text=?, material=? WHERE id=?",
                        (values[0], values[1], values[2], values[3], values[4], values[5], values[6], values[8], row["id"]),
                    )
                else:
                    cur = conn.execute(
                        "INSERT INTO stock_news(secid, news_id, kind, title, summary, source, url, "
                        "published_ts, published_text, first_seen_ts, material) VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                        (secid, news_id, *values),
                    )
                    new_items.append({**item, "id": int(cur.lastrowid), "first_seen_ts": int(now), "secid": secid})
        return new_items

    def list_news(self, secid: str, limit: int = 12) -> list[dict[str, Any]]:
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT * FROM stock_news WHERE secid=? ORDER BY published_ts DESC, id DESC LIMIT ?",
                (secid, max(1, int(limit))),
            ).fetchall()
        out: list[dict[str, Any]] = []
        for row in rows:
            item = dict(row)
            item["material"] = bool(item.get("material"))
            out.append(item)
        return out

    def prune_news(self, older_than_ts: int) -> int:
        with self._connect() as conn:
            cur = conn.execute("DELETE FROM stock_news WHERE published_ts < ?", (int(older_than_ts),))
        return cur.rowcount

    # ---------- reports ----------
    def save_report(
        self,
        *,
        secid: str,
        ts: int,
        trade_date: str | None,
        source: str,
        trigger: str,
        model: str | None,
        action: str | None,
        confidence: int | None,
        summary: str | None,
        price_at_review: float | None,
        payload: dict[str, Any] | str,
        prompt_tokens: int = 0,
        completion_tokens: int = 0,
        total_tokens: int = 0,
        cost: float = 0.0,
        duration_ms: int = 0,
        error: str | None = None,
    ) -> int:
        payload_text = payload if isinstance(payload, str) else json.dumps(payload, ensure_ascii=False)
        with self._connect() as conn:
            cur = conn.execute(
                """INSERT INTO reports(secid, ts, trade_date, source, trigger, model, action, confidence, summary,
                       price_at_review, payload, prompt_tokens, completion_tokens, total_tokens, cost, duration_ms, error)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (
                    secid, int(ts), trade_date, source, trigger, model, action, confidence, summary,
                    price_at_review, payload_text, int(prompt_tokens), int(completion_tokens),
                    int(total_tokens), float(cost), int(duration_ms), error,
                ),
            )
            return int(cur.lastrowid)

    def latest_report(
        self,
        secid: str,
        source: str | None = None,
        trigger: str | None = None,
        trade_date: str | None = None,
    ) -> dict[str, Any] | None:
        sql = "SELECT * FROM reports WHERE secid=?"
        params: list[Any] = [secid]
        if source:
            sql += " AND source=?"
            params.append(source)
        if trigger:
            sql += " AND trigger=?"
            params.append(trigger)
        if trade_date:
            sql += " AND trade_date=?"
            params.append(trade_date)
        sql += " ORDER BY ts DESC, id DESC LIMIT 1"
        with self._connect() as conn:
            row = conn.execute(sql, params).fetchone()
        return dict(row) if row else None

    def reports_for_stock(self, secid: str, limit: int = 12) -> list[dict[str, Any]]:
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT id, secid, ts, trade_date, source, trigger, model, action, confidence, summary, "
                "price_at_review, prompt_tokens, completion_tokens, total_tokens, cost, duration_ms, error "
                "FROM reports WHERE secid=? ORDER BY ts DESC, id DESC LIMIT ?",
                (secid, int(limit)),
            ).fetchall()
        return [dict(r) for r in rows]

    def has_report(
        self,
        secid: str,
        source: str | None = None,
        trigger: str | None = None,
        trade_date: str | None = None,
    ) -> bool:
        sql = "SELECT 1 FROM reports WHERE secid=?"
        params: list[Any] = [secid]
        if source:
            sql += " AND source=?"
            params.append(source)
        if trigger:
            sql += " AND trigger=?"
            params.append(trigger)
        if trade_date:
            sql += " AND trade_date=?"
            params.append(trade_date)
        sql += " LIMIT 1"
        with self._connect() as conn:
            return conn.execute(sql, params).fetchone() is not None

    # ---------- signals ----------
    def add_signal(
        self,
        *,
        ts: int,
        secid: str,
        code: str,
        name: str,
        kind: str,
        action: str,
        strength: str,
        price: float | None,
        pct: float | None,
        score: float | None,
        source: str,
        title: str,
        message: str,
        reasons: list[str],
        report_id: int | None = None,
    ) -> int:
        with self._connect() as conn:
            cur = conn.execute(
                """INSERT INTO signals(ts, secid, code, name, kind, action, strength, price, pct, score, source,
                       title, message, reasons, report_id, delivery, notified)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL, 0)""",
                (
                    int(ts), secid, code, name, kind, action, strength, price, pct, score, source,
                    title, message, json.dumps(reasons, ensure_ascii=False), report_id,
                ),
            )
            return int(cur.lastrowid)

    def update_signal_delivery(self, signal_id: int, delivery: list[dict[str, Any]], notified: bool) -> None:
        with self._connect() as conn:
            conn.execute(
                "UPDATE signals SET delivery=?, notified=? WHERE id=?",
                (json.dumps(delivery, ensure_ascii=False), 1 if notified else 0, int(signal_id)),
            )

    def recent_signals(self, limit: int = 40, secid: str | None = None) -> list[dict[str, Any]]:
        sql = "SELECT * FROM signals"
        params: list[Any] = []
        if secid:
            sql += " WHERE secid=?"
            params.append(secid)
        sql += " ORDER BY ts DESC, id DESC LIMIT ?"
        params.append(int(limit))
        with self._connect() as conn:
            rows = conn.execute(sql, params).fetchall()
        return [dict(r) for r in rows]

    def get_signal_state(self, secid: str) -> dict[str, Any] | None:
        with self._connect() as conn:
            row = conn.execute("SELECT * FROM signal_state WHERE secid=?", (secid,)).fetchone()
        return dict(row) if row else None

    def set_signal_state(
        self,
        secid: str,
        zone: str,
        last_score: float | None,
        *,
        signal_ts: int | None = None,
        signal_direction: str | None = None,
        now: int | None = None,
    ) -> None:
        """更新当前评分区域。若本次产生了信号，则同时更新 last_signal_ts / last_direction。"""
        ts = int(now if now is not None else time.time())
        with self._connect() as conn:
            existing = conn.execute("SELECT * FROM signal_state WHERE secid=?", (secid,)).fetchone()
            last_signal_ts = signal_ts if signal_ts is not None else (existing["last_signal_ts"] if existing else None)
            last_direction = (
                signal_direction if signal_direction is not None else (existing["last_direction"] if existing else None)
            )
            conn.execute(
                """INSERT INTO signal_state(secid, zone, last_score, last_signal_ts, last_direction, updated_at)
                   VALUES (?, ?, ?, ?, ?, ?)
                   ON CONFLICT(secid) DO UPDATE SET
                       zone=excluded.zone, last_score=excluded.last_score,
                       last_signal_ts=excluded.last_signal_ts, last_direction=excluded.last_direction,
                       updated_at=excluded.updated_at""",
                (secid, zone, last_score, last_signal_ts, last_direction, ts),
            )

    # ---------- usage ----------
    def usage_get(self, day: str) -> dict[str, Any]:
        with self._connect() as conn:
            row = conn.execute("SELECT * FROM usage_daily WHERE day=?", (day,)).fetchone()
        if not row:
            return {
                "day": day, "calls": 0, "prompt_tokens": 0, "completion_tokens": 0,
                "total_tokens": 0, "cost": 0.0,
            }
        return dict(row)

    def usage_add(
        self,
        day: str,
        *,
        prompt_tokens: int = 0,
        completion_tokens: int = 0,
        total_tokens: int | None = None,
        cost: float = 0.0,
        calls: int = 1,
    ) -> dict[str, Any]:
        total = int(total_tokens if total_tokens is not None else prompt_tokens + completion_tokens)
        with self._connect() as conn:
            conn.execute(
                """INSERT INTO usage_daily(day, calls, prompt_tokens, completion_tokens, total_tokens, cost)
                   VALUES (?, ?, ?, ?, ?, ?)
                   ON CONFLICT(day) DO UPDATE SET
                       calls = calls + excluded.calls,
                       prompt_tokens = prompt_tokens + excluded.prompt_tokens,
                       completion_tokens = completion_tokens + excluded.completion_tokens,
                       total_tokens = total_tokens + excluded.total_tokens,
                       cost = cost + excluded.cost""",
                (day, int(calls), int(prompt_tokens), int(completion_tokens), total, float(cost)),
            )
        return self.usage_get(day)
