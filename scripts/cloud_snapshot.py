#!/usr/bin/env python3
"""观澜 · 手机快照：不依赖本机服务，生成自包含 HTML 并可发布到 deed.page。

用途：
- 本机测试：python scripts/cloud_snapshot.py --out data/snapshot_preview.html
- 首次发布：python scripts/cloud_snapshot.py --publish            （无 token 时创建新站点并保存 token）
- GitHub Actions：DEEDPAGE_TOKEN=<secret> python scripts/cloud_snapshot.py --out dist/index.html --publish

只发布：自选股评分、机会雷达（默认仅沪深主板）、自选资讯、更新时间；不发布持仓/成本/设置/API Key。
不调用 DeepSeek（本地规则）；公开只读，非实时行情，不构成投资建议。
"""
from __future__ import annotations

import argparse
import copy
import html
import json
import os
import random
import string
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from stockwatch import engine, market  # noqa: E402
from stockwatch.config import DEFAULT_CONFIG  # noqa: E402
from stockwatch.radar import FALLBACK_UNIVERSE, entry_decision, is_main_board  # noqa: E402
from stockwatch.util import BEIJING_TZ, to_float  # noqa: E402

DEED_API = "https://deed.page/v1/sites"
DEFAULT_CONFIG_PATH = ROOT / "snapshot_config.json"
TOKEN_FILE = ROOT / "data" / "deed_token.txt"
URL_FILE = ROOT / "data" / "deed_url.txt"

DEFAULT_RADAR = {
    "main_board_only": True,
    "universe_size": 60,
    "scan_limit": 30,
    "rule_threshold": 38.0,
    "entry_tolerance_pct": 0.5,
    "ai_min_confidence": 65,
    "display_limit": 6,
}


def esc(value: object) -> str:
    return html.escape(str(value if value is not None else ""), quote=True)


def fmt_num(value: object, digits: int = 2, signed: bool = False) -> str:
    num = to_float(value)
    if num is None:
        return "—"
    return f"{num:+.{digits}f}" if signed else f"{num:.{digits}f}"


def fmt_int(value: object) -> str:
    num = to_float(value)
    return "—" if num is None else f"{int(round(num))}"


def load_snapshot_config(path: Path) -> dict:
    if not path.exists():
        raise SystemExit(f"缺少配置文件：{path}")
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except Exception as exc:  # noqa: BLE001
        raise SystemExit(f"配置文件解析失败：{exc}") from exc
    if not isinstance(data, dict):
        raise SystemExit("配置文件必须是 JSON 对象")
    return data


def make_rule_config(radar_cfg: dict) -> dict:
    cfg = copy.deepcopy(DEFAULT_CONFIG)
    cfg["signals"] = dict(cfg.get("signals") or {})
    cfg["radar"] = {**dict(cfg.get("radar") or {}), **{k: radar_cfg[k] for k in DEFAULT_RADAR if k in radar_cfg}}
    # 只做本地规则；不启用任何 AI。
    ai = dict(cfg.get("ai") or {})
    ai["enabled"] = False
    ai["api_key"] = ""
    cfg["ai"] = ai
    return cfg


def fetch_quotes_safe(secids: list[str]) -> dict[str, dict]:
    if not secids:
        return {}
    meta = {sid: {"market": "A", "classify": "AStock"} for sid in secids}
    try:
        return market.fetch_quotes(secids, meta) or {}
    except Exception as exc:  # noqa: BLE001
        print(f"[warn] fetch_quotes failed: {exc}", file=sys.stderr)
        return {}


def fetch_bars_safe(secid: str) -> list[dict]:
    try:
        return market.fetch_kline(secid, limit=250) or []
    except Exception as exc:  # noqa: BLE001
        print(f"[warn] fetch_kline {secid} failed: {exc}", file=sys.stderr)
        return []


def fetch_bars_many(secids: list[str], workers: int = 8) -> dict[str, list[dict]]:
    out: dict[str, list[dict]] = {}
    if not secids:
        return out
    with ThreadPoolExecutor(max_workers=max(1, min(workers, len(secids)))) as pool:
        futures = {pool.submit(fetch_bars_safe, sid): sid for sid in secids}
        for fut in as_completed(futures):
            sid = futures[fut]
            try:
                out[sid] = fut.result() or []
            except Exception:  # noqa: BLE001
                out[sid] = []
    return out


def stock_dict(item: dict, quote: dict | None = None) -> dict:
    quote = quote or {}
    return {
        "secid": str(item.get("secid") or quote.get("secid") or ""),
        "code": str(item.get("code") or quote.get("code") or ""),
        "name": str(quote.get("name") or item.get("name") or item.get("code") or ""),
        "market": "A",
        "classify": "AStock",
        "cost_price": None,
        "shares": None,
        "added_at": 0,
    }


def evaluate_local(item: dict, quote: dict | None, bars: list[dict], cfg: dict, now: float) -> dict:
    quote = quote or {}
    stock = stock_dict(item, quote)
    quote_for_engine = dict(quote) if quote else None
    if quote_for_engine is not None and not quote_for_engine.get("name"):
        quote_for_engine["name"] = stock["name"]
    res = engine.analyze(bars, quote_for_engine, stock, cfg, None, now)
    payload = engine.build_local_report(
        stock, quote_for_engine or {}, res.get("indicators") or {}, res.get("stats") or {}, res.get("analysis") or {}, now
    )
    analysis = res.get("analysis") or {}
    buy = payload.get("buy_plan") or {}
    return {
        "item": stock,
        "quote": quote,
        "analysis": analysis,
        "payload": payload,
        "bars": len(bars),
        "buy_low": to_float(buy.get("zone_low")),
        "buy_high": to_float(buy.get("zone_high")),
        "stop_loss": to_float(buy.get("stop_loss")),
        "take_profit": to_float(buy.get("take_profit")),
    }


def build_watchlist(watch_items: list[dict], quotes: dict[str, dict], bars_map: dict[str, list[dict]],
                    cfg: dict, now: float) -> list[dict]:
    rows: list[dict] = []
    for item in watch_items:
        sid = str(item.get("secid") or "")
        if not sid:
            continue
        q = quotes.get(sid) or {}
        if not q.get("name"):
            q = {**q, "name": item.get("name") or q.get("name") or item.get("code") or ""}
        ev = evaluate_local(item, q, bars_map.get(sid) or [], cfg, now)
        p = ev["payload"]
        rows.append({
            "secid": sid,
            "code": item.get("code") or q.get("code") or "",
            "name": q.get("name") or item.get("name") or "",
            "price": to_float(q.get("price")),
            "pct": to_float(q.get("pct")),
            "score": to_float(ev["analysis"].get("score")) or 0.0,
            "zone": str(ev["analysis"].get("zone") or "NEUTRAL"),
            "action": str(p.get("action") or "WATCH"),
            "confidence": int(p.get("confidence") or 0),
            "summary": str(p.get("summary") or ""),
            "reasons": [str(x) for x in (ev["analysis"].get("reasons") or [])][:4],
            "buy_low": ev["buy_low"], "buy_high": ev["buy_high"],
            "stop_loss": ev["stop_loss"], "take_profit": ev["take_profit"],
            "key_levels": p.get("key_levels") or {},
            "errors": [] if q.get("price") is not None else ["行情暂缺/获取失败"],
        })
    return rows


def build_radar(radar_cfg: dict, watch_secids: set[str], cfg: dict, now: float) -> tuple[list[dict], str]:
    main_board_only = bool(radar_cfg.get("main_board_only", True))
    universe_size = max(20, min(120, int(radar_cfg.get("universe_size") or 60)))
    scan_limit = max(10, min(60, int(radar_cfg.get("scan_limit") or 30)))
    rule_threshold = float(radar_cfg.get("rule_threshold") or 38.0)
    tolerance = float(radar_cfg.get("entry_tolerance_pct") or 0.5)
    min_conf = float(radar_cfg.get("ai_min_confidence") or 65)
    display_limit = max(3, min(12, int(radar_cfg.get("display_limit") or 6)))
    try:
        ranked = market.fetch_a_share_ranked(universe_size, main_board_only=main_board_only) or []
    except Exception as exc:  # noqa: BLE001
        print(f"[warn] fetch_a_share_ranked failed: {exc}", file=sys.stderr)
        ranked = []
    if not ranked:
        # 榜单接口不可用时，用内置高流动性兜底池（仍强制主板过滤）
        fallback = [
            (sid, code, name) for sid, code, name in FALLBACK_UNIVERSE
            if (not main_board_only) or is_main_board(code)
        ]
        meta = {sid: {"market": "A", "classify": "AStock"} for sid, _, _ in fallback}
        try:
            qs = market.fetch_quotes([sid for sid, _, _ in fallback], meta) or {}
            for sid, code, name in fallback:
                q = qs.get(sid)
                if q and q.get("price"):
                    if not q.get("name"):
                        q["name"] = name
                    ranked.append(q)
            ranked = ranked[:max(universe_size, scan_limit)]
        except Exception as exc:  # noqa: BLE001
            print(f"[warn] fallback universe failed: {exc}", file=sys.stderr)
            ranked = []
    pool: list[dict] = []
    for q in ranked:
        sid = str(q.get("secid") or "")
        code = str(q.get("code") or (sid.split(".", 1)[-1] if "." in sid else ""))
        if not sid or sid in watch_secids:
            continue
        if main_board_only and not is_main_board(sid or code):
            continue
        name = str(q.get("name") or code or "")
        if "ST" in name.upper() or "退" in name:
            continue
        if len(name) > 1 and name[0] in ("N", "C") and any("\u4e00" <= ch <= "\u9fff" for ch in name[1:]):
            continue
        price = to_float(q.get("price"))
        pct = to_float(q.get("pct"))
        if price is None or price <= 0 or pct is None:
            continue
        if pct < -8.0 or pct > 8.0:
            continue
        turnover = to_float(q.get("turnover"))
        if turnover is not None and turnover > 18.0:
            continue
        pool.append(q)
        if len(pool) >= scan_limit:
            break
    if not pool:
        return [], "机会池中没有符合条件的股票"
    bars_map = fetch_bars_many([str(q.get("secid") or "") for q in pool])
    rows: list[dict] = []
    for q in pool:
        sid = str(q.get("secid") or "")
        ev = evaluate_local({"secid": sid, "code": q.get("code"), "name": q.get("name")}, q, bars_map.get(sid) or [], cfg, now)
        p = ev["payload"]
        price = to_float(q.get("price"))
        low, high = ev["buy_low"], ev["buy_high"]
        d = entry_decision(
            str(p.get("action") or "WATCH"), p.get("confidence"), price, low, high,
            min_confidence=min_conf, tolerance_pct=tolerance,
        )
        if d.get("is_buy"):
            status = "ready" if d.get("in_zone") else "wait"
        else:
            status = "watch"
        rows.append({
            "secid": sid,
            "code": str(q.get("code") or sid.split(".", 1)[-1]),
            "name": str(q.get("name") or ""),
            "price": price,
            "pct": to_float(q.get("pct")),
            "score": to_float(ev["analysis"].get("score")) or 0.0,
            "zone": str(ev["analysis"].get("zone") or "NEUTRAL"),
            "action": str(p.get("action") or "WATCH"),
            "confidence": int(p.get("confidence") or 0),
            "status": status,
            "best_buy_price": d.get("best_buy_price"),
            "buy_low": low, "buy_high": high,
            "stop_loss": ev["stop_loss"], "take_profit": ev["take_profit"],
            "summary": str(p.get("summary") or ""),
            "reasons": [str(x) for x in (ev["analysis"].get("reasons") or [])][:3],
        })
    rank = {"ready": 0, "wait": 1, "watch": 2}
    rows.sort(key=lambda r: (rank.get(r["status"], 9), -float(r["score"] or 0.0)))
    # 与机会雷达一致：分数过低的不展示
    rows = [r for r in rows if float(r["score"] or 0.0) >= 20.0]
    return rows[:display_limit], ""


def fetch_news_for(watch_items: list[dict], limit_each: int = 4) -> list[dict]:
    def one(item: dict) -> list[dict]:
        code = str(item.get("code") or "")
        name = str(item.get("name") or "")
        if not code:
            return []
        try:
            items = market.fetch_stock_news(code, name, "A", limit=limit_each) or []
        except Exception:  # noqa: BLE001
            return []
        for it in items:
            it["stock_name"] = name
            it["stock_code"] = code
        return items

    all_items: list[dict] = []
    if not watch_items:
        return []
    with ThreadPoolExecutor(max_workers=min(4, len(watch_items))) as pool:
        futures = [pool.submit(one, it) for it in watch_items]
        for fut in as_completed(futures):
            try:
                all_items.extend(fut.result() or [])
            except Exception:  # noqa: BLE001
                continue
    by_id: dict[str, dict] = {}
    for it in all_items:
        nid = str(it.get("news_id") or "")
        if not nid:
            continue
        old = by_id.get(nid)
        if old is None or int(it.get("published_ts") or 0) >= int(old.get("published_ts") or 0):
            by_id[nid] = it
    merged = sorted(by_id.values(), key=lambda x: int(x.get("published_ts") or 0), reverse=True)
    return merged[:12]


def badge_for(action: str, zone: str) -> tuple[str, str]:
    action = str(action or "").upper()
    zone = str(zone or "").upper()
    if action == "BUY" or zone == "BUY":
        return "偏多", "is-buy"
    if action == "SELL" or zone == "SELL":
        return "偏空", "is-sell"
    return "中性", "is-neutral"


def safe_url(url: object) -> str:
    raw = str(url or "").strip()
    if raw.startswith("http://") or raw.startswith("https://"):
        return raw
    return ""


MANAGE_CSS = r"""
  .manage {{ background:linear-gradient(180deg,#171f2b,#111720); border:1px solid #2c3a50; border-radius:14px; padding:14px; margin:0 0 18px; }}
  .manage .msg {{ color:#f0c36b; font-size:12.5px; min-height:18px; margin:6px 0 0; }}
  .manage .msg.err {{ color:#ff8a8a; }}
  .manage .row {{ display:flex; gap:8px; align-items:center; flex-wrap:wrap; margin-top:8px; }}
  .manage input {{ background:#0c121b; border:1px solid #33435b; border-radius:8px; color:#e9eef7; padding:8px 10px; font-size:14px; min-width:0; }}
  .manage input.code {{ width:100px; }} .manage input.name {{ flex:1; min-width:100px; }}
  .manage input.cost, .manage input.shares {{ width:92px; }}
  .manage button {{ background:#27364c; color:#e9eef7; border:1px solid #3d5170; border-radius:8px; padding:8px 12px; font-size:13px; }}
  .manage button.primary {{ background:linear-gradient(135deg,#f0c36b,#c9913f); color:#211605; border:0; font-weight:700; }}
  .manage button.danger {{ color:#ffb3b3; border-color:#5a3030; background:#2a1717; }}
  .manage-row {{ display:flex; flex-wrap:wrap; align-items:center; gap:7px; padding:9px 0; border-top:1px solid #223044; }}
  .manage-row .who {{ min-width:120px; flex:1; font-size:13.5px; }}
  .manage-row .who small {{ color:#8c9ab0; margin-left:5px; }}
  .manage-hint {{ color:#8c9ab0; font-size:12px; margin:4px 0 0; }}
  .manage-list {{ margin-top:6px; }}
  .manage input.sell {{ width:88px; }}
  .manage input.price {{ width:92px; }}
  .manage input.key-input {{ flex:1; min-width:160px; }}
  .manage .check {{ display:flex; align-items:center; gap:4px; color:#c8d4e6; font-size:12.5px; }}
  .manage .check input {{ width:auto; padding:0; }}
  .manage .ai-card {{ border-top:1px solid #223044; padding:10px 0; }}
  .manage .ai-card:first-child {{ border-top:0; }}
  .manage .ai-head {{ display:flex; flex-wrap:wrap; gap:8px; align-items:center; justify-content:space-between; }}
  .manage .ai-title {{ font-size:14px; font-weight:700; }}
  .manage .ai-badge {{ border:1px solid #3d5170; border-radius:999px; padding:2px 8px; font-size:12px; }}
  .manage .ai-badge.buy {{ color:#7fe0a4; border-color:#2e6b49; background:#12251b; }}
  .manage .ai-badge.watch {{ color:#9fe0c0; border-color:#2e5c52; background:#12211f; }}
  .manage .ai-badge.sell {{ color:#ff9d9d; border-color:#6b3030; background:#251414; }}
  .manage .ai-meta {{ color:#8c9ab0; font-size:12px; margin:5px 0; }}
  .manage .ai-text {{ font-size:13px; line-height:1.55; color:#dbe4f2; margin:5px 0; }}
  .manage .ai-list {{ margin:4px 0 0 18px; padding:0; font-size:12.5px; color:#c8d4e6; }}
  .manage .ai-list li {{ margin:2px 0; }}
  .manage.alert {{ border-color:#5a4630; background:linear-gradient(180deg,#1d1a14,#12161d); }}
  .manage .alert-item {{ border-left:3px solid #3d5170; padding-left:10px; }}
  .manage .alert-item.sell {{ border-left-color:#c85858; }}
  .manage .alert-item.watch {{ border-left-color:#4b9b74; }}
  .manage a {{ color:#f0c36b; }}
"""

MANAGE_JS = r"""
<script>
(function () {
  var WORKER = (document.body && document.body.dataset.worker || '').replace(/\/+$/, '');
  var $ = function (id) { return document.getElementById(id); };
  var KEY_STORE = 'guanlan_deepseek_key';
  var FALLBACK = [];
  try { FALLBACK = JSON.parse(document.body.dataset.fallback || '[]'); } catch (e) {}
  var state = { watchlist: FALLBACK, portfolio: {} };
  function dsKey() { return (localStorage.getItem(KEY_STORE) || '').trim(); }
  function setText(id, text, isErr) { var e = $(id); if (!e) return; e.textContent = text || ''; e.className = 'msg' + (isErr ? ' err' : ''); }
  function msg(text, isErr) { setText('manageMsg', text, isErr); }
  function status(text, isErr) { setText('manageStatus', text, isErr); }
  function keyMsg(text, isErr) { setText('keyMsg', text, isErr); }
  function screenMsg(text, isErr) { setText('screenMsg', text, isErr); }
  function el(tag, cls, text) { var n = document.createElement(tag); if (cls) n.className = cls; if (text != null) n.textContent = text; return n; }
  function ensureKey() {
    if (dsKey()) return true;
    var inp = $('deepseekKey');
    var v = inp ? (inp.value || '').trim() : '';
    if (v) { localStorage.setItem(KEY_STORE, v); if (inp) inp.value = ''; keyMsg('已保存 API Key（仅本机浏览器）'); return true; }
    keyMsg('请先填写 DeepSeek API Key（仅保存在本机浏览器）', true);
    if (inp && inp.scrollIntoView) inp.scrollIntoView({ behavior: 'smooth', block: 'center' });
    return false;
  }
  async function api(path, method, body, timeoutMs, withKey) {
    var waitMs = timeoutMs || 12000;
    var ctrl = new AbortController(); var timer = setTimeout(function () { ctrl.abort(); }, waitMs);
    var headers = { 'Content-Type': 'application/json' };
    if (withKey) headers['X-DeepSeek-Key'] = dsKey();
    var r;
    try { r = await fetch(WORKER + path, { method: method || 'GET', headers: headers, body: body ? JSON.stringify(body) : undefined, signal: ctrl.signal }); }
    catch (e) { if (e && e.name === 'AbortError') throw new Error('请求超时（' + Math.round(waitMs / 1000) + ' 秒）'); throw e; }
    finally { clearTimeout(timer); }
    var j = null; try { j = await r.json(); } catch (e) {}
    if (!r.ok || !j || !j.ok) throw new Error((j && j.error) || ('HTTP ' + r.status));
    return j;
  }
  function actionLabel(a) { return ({ BUY: '适合买入', HOLD: '持有', SELL: '卖出', WAIT: '观望' }[a] || a || '—'); }
  function actionClass(a) { return a === 'BUY' ? 'buy' : (a === 'SELL' ? 'sell' : ''); }
  function appendList(parent, title, arr) {
    if (!Array.isArray(arr) || !arr.length) return;
    parent.appendChild(el('div', 'ai-text', title));
    var ul = el('ul', 'ai-list');
    arr.forEach(function (x) { ul.appendChild(el('li', '', String(x))); });
    parent.appendChild(ul);
  }
  function alertSignature() { try { return JSON.stringify(state.portfolio || {}); } catch (e) { return ''; } }
  function renderHoldingsAlert(res) {
    var body = $('alertBody'); var sum = $('alertSummary'); var st = $('alertStatus');
    if (!body) return;
    body.textContent = '';
    if (sum) sum.textContent = (res.summary || '') + (res.market_note ? ' ｜ ' + res.market_note : '');
    if (st) {
      var label = res.mode === 'ai' ? 'AI 持仓提醒' : (res.ai_error ? ('AI 失败，已用本地规则：' + res.ai_error) : '本地规则提醒（未填写 DeepSeek Key）');
      st.textContent = label; st.className = 'msg' + (res.ai_error ? ' err' : '');
    }
    var hs = res.holdings || [];
    if (!hs.length) { body.appendChild(el('p', 'manage-hint', '当前没有持仓，暂无提醒。')); return; }
    hs.forEach(function (h) {
      var card = el('div', 'ai-card alert-item ' + (h.decision === 'SELL' ? 'sell' : 'watch'));
      var head = el('div', 'ai-head');
      head.appendChild(el('div', 'ai-title', (h.name || '') + ' ' + (h.code || '') + ' · ' + (h.decision === 'SELL' ? '今天该卖' : '可以再观察')));
      head.appendChild(el('span', 'ai-badge ' + (h.decision === 'SELL' ? 'sell' : 'watch'), (h.label || '') + (h.confidence != null ? ' · ' + h.confidence + '/100' : '')));
      card.appendChild(head);
      card.appendChild(el('div', 'ai-meta', '现价 ' + (h.price != null ? h.price : '—') + ' 元 ｜ 成本 ' + (h.cost != null ? h.cost : '—') + ' 元 · ' + (h.shares != null ? h.shares : '—') + ' 股 · 盈亏 ' + (h.pnl != null ? h.pnl : '—') + ' 元（' + (h.pnl_pct != null ? h.pnl_pct : '—') + '%）'));
      if (h.reason) card.appendChild(el('div', 'ai-text', h.reason));
      if (h.trigger) card.appendChild(el('div', 'ai-text', '盯盘条件：' + h.trigger));
      body.appendChild(card);
    });
  }
  async function loadHoldingsAlert(force) {
    var st = $('alertStatus');
    var today = new Date().toISOString().slice(0, 10);
    var sig = alertSignature();
    var hasKey = !!dsKey();
    var cache = null;
    try { cache = JSON.parse(localStorage.getItem('guanlan_holdings_alert') || 'null'); } catch (e) {}
    if (!force && cache && cache.date === today && cache.sig === sig && cache.hasKey === hasKey && cache.data && (Date.now() - cache.ts) < 30 * 60 * 1000) {
      renderHoldingsAlert(cache.data); return;
    }
    if (st) { st.textContent = hasKey ? '正在用 DeepSeek 分析持仓…' : '正在用本地规则分析持仓…'; st.className = 'msg'; }
    try {
      var res = await api('/api/holdings-alert', 'POST', {}, 180000, true);
      renderHoldingsAlert(res);
      try { localStorage.setItem('guanlan_holdings_alert', JSON.stringify({ date: today, sig: sig, hasKey: hasKey, ts: Date.now(), data: res })); } catch (e) {}
    } catch (e) {
      if (st) { st.textContent = '持仓提醒失败：' + e.message; st.className = 'msg err'; }
    }
  }
  function render() {
    var list = $('manageList'); if (!list) return;
    list.textContent = '';
    if (!state || !Array.isArray(state.watchlist)) return;
    if (!state.watchlist.length) { list.appendChild(el('p', 'manage-hint', '还没有自选，先添加一只。')); return; }
    state.watchlist.forEach(function (w) {
      var row = el('div', 'manage-row');
      var who = el('div', 'who'); who.appendChild(el('span', '', w.name || w.code)); who.appendChild(el('small', '', w.code)); row.appendChild(who);
      var pf = (state.portfolio || {})[w.secid] || {};
      var hasPos = pf.cost != null || pf.shares != null;
      var cost = el('input', 'cost'); cost.type = 'number'; cost.step = '0.0001'; cost.placeholder = '成本'; cost.value = pf.cost == null ? '' : String(pf.cost);
      var shares = el('input', 'shares'); shares.type = 'number'; shares.step = '1'; shares.placeholder = '股数'; shares.value = pf.shares == null ? '' : String(pf.shares);
      var save = el('button', '', '保存成本');
      save.addEventListener('click', async function () {
        var costVal = cost.value === '' ? null : Number(cost.value);
        if (costVal != null && (!Number.isFinite(costVal) || costVal < 0)) { msg('成本价必须是非负数字', true); return; }
        var sharesVal = shares.value === '' ? null : Number(shares.value);
        if (costVal == null) {
          if (!confirm('清除 ' + (w.name || w.code) + ' 的成本/持仓，并保留在自选中？')) return;
          try { state = await api('/api/cost', 'POST', { secid: w.secid, cost: null, shares: null }); render(); loadHoldingsAlert(false); msg('已清除成本/持仓，保留为仅自选'); } catch (e) { msg('清除失败：' + e.message, true); }
          return;
        }
        if (sharesVal != null && (!Number.isFinite(sharesVal) || sharesVal < 0 || Math.floor(sharesVal) !== sharesVal)) { msg('股数必须是非负整数', true); return; }
        try {
          state = await api('/api/cost', 'POST', { secid: w.secid, cost: costVal, shares: sharesVal });
          render(); loadHoldingsAlert(false); msg('已保存 ' + (w.name || w.code) + ' 的成本/股数（存 Cloudflare KV）');
        } catch (e) { msg('保存失败：' + e.message, true); }
      });
      row.appendChild(cost); row.appendChild(shares); row.appendChild(save);
      if (hasPos) {
        var sell = el('input', 'sell'); sell.type = 'number'; sell.step = '1'; sell.min = '1'; sell.placeholder = '卖出股数';
        var sellBtn = el('button', '', '卖出');
        sellBtn.addEventListener('click', async function () {
          var sold = Number(sell.value);
          if (!Number.isFinite(sold) || sold <= 0 || Math.floor(sold) !== sold) { msg('请输入要卖出的正整数股数', true); return; }
          if (!confirm('确认卖出 ' + (w.name || w.code) + ' ' + sold + ' 股？')) return;
          try {
            var res = await api('/api/sell', 'POST', { secid: w.secid, shares: sold });
            state = res; render(); loadHoldingsAlert(false);
            msg(res.cleared ? ('已卖出 ' + sold + ' 股，剩余 0 股；已清除成本/持仓，保留为仅自选') : ('已卖出 ' + sold + ' 股，剩余 ' + res.remaining + ' 股；成本价保持不变'));
          } catch (e) { msg('卖出失败：' + e.message, true); }
        });
        var clear = el('button', 'danger', '清除成本');
        clear.addEventListener('click', async function () {
          if (!confirm('清除 ' + (w.name || w.code) + ' 的成本/持仓，并保留在自选中？')) return;
          try { state = await api('/api/clear', 'POST', { secid: w.secid }); render(); loadHoldingsAlert(false); msg('已清除成本/持仓，保留为仅自选'); } catch (e) { msg('清除失败：' + e.message, true); }
        });
        row.appendChild(sell); row.appendChild(sellBtn); row.appendChild(clear);
      }
      var aiBtn = el('button', '', 'AI分析');
      aiBtn.addEventListener('click', async function () {
        if (!ensureKey()) return;
        aiBtn.disabled = true; var old = aiBtn.textContent; aiBtn.textContent = '分析中…';
        try {
          var res = await api('/api/ai-analysis', 'POST', { secid: w.secid }, 120000, true);
          showAiAnalysis(res);
        } catch (e) { msg('AI 分析失败：' + e.message, true); }
        finally { aiBtn.disabled = false; aiBtn.textContent = old; }
      });
      row.appendChild(aiBtn);
      var del = el('button', 'danger', '删除');
      del.addEventListener('click', async function () {
        if (!confirm('从自选中删除 ' + (w.name || w.code) + '？（持仓成本也会一并删除）')) return;
        try { state = await api('/api/watchlist', 'POST', { action: 'remove', secid: w.secid }); render(); msg('已删除自选；下一次快照更新时生效（或点「立即刷新快照」）'); } catch (e) { msg('删除失败：' + e.message, true); }
      });
      row.appendChild(del);
      list.appendChild(row);
    });
  }
  function showAiAnalysis(res) {
    var box = $('aiResult'); if (!box) return;
    box.hidden = false; box.textContent = '';
    var title = el('div', 'ai-head');
    title.appendChild(el('div', 'ai-title', 'AI 分析 · ' + (res.name || '') + ' ' + (res.secid || '').split('.')[1]));
    var a = res.analysis || {};
    title.appendChild(el('span', 'ai-badge ' + actionClass(a.action), actionLabel(a.action) + ' · ' + (a.confidence || 0) + '/100'));
    box.appendChild(title);
    var pos = res.position;
    box.appendChild(el('div', 'ai-meta', res.price != null ? ('现价 ' + res.price + ' 元' + (pos ? (' ｜ 成本 ' + pos.cost + ' 元 · 持股 ' + pos.shares + ' 股 · 浮动盈亏 ' + pos.pnl + ' 元（' + pos.pnl_pct + '%）') : ' ｜ 当前未持仓（仅自选）')) : ''));
    if (res.holding_text) box.appendChild(el('div', 'ai-text', res.holding_text));
    if (a.summary) box.appendChild(el('div', 'ai-text', a.summary));
    appendList(box, '理由：', a.reasons);
    appendList(box, '风险：', a.risks);
    if (a.position_advice) box.appendChild(el('div', 'ai-text', '持仓建议：' + a.position_advice));
    box.appendChild(el('p', 'manage-hint', 'AI 分析由 DeepSeek 生成，仅供研究参考，不构成投资建议。Key 仅保存在本机浏览器。'));
    box.scrollIntoView({ behavior: 'smooth', block: 'nearest' });
  }
  function showAiPortfolio(res) {
    var box = $('aiResult'); if (!box) return;
    box.hidden = false; box.textContent = '';
    var a = res.analysis || {};
    box.appendChild(el('div', 'ai-title', 'AI 持仓诊断'));
    if (a.summary) box.appendChild(el('div', 'ai-text', a.summary));
    if (a.overall_risk) box.appendChild(el('div', 'ai-text', '主要风险：' + a.overall_risk));
    appendList(box, '组合操作建议：', a.actions);
    (a.positions || []).forEach(function (p) {
      var card = el('div', 'ai-card');
      var head = el('div', 'ai-head');
      head.appendChild(el('div', 'ai-title', (p.name || '') + ' ' + (p.secid || '').split('.')[1]));
      head.appendChild(el('span', 'ai-badge ' + actionClass(p.action), actionLabel(p.action) + ' · ' + (p.confidence || 0) + '/100'));
      card.appendChild(head);
      if (p.position) card.appendChild(el('div', 'ai-meta', '成本 ' + p.position.cost + ' · 持股 ' + p.position.shares + ' 股 · 市值 ' + p.position.market_value + ' · 盈亏 ' + p.position.pnl + '（' + p.position.pnl_pct + '%）'));
      if (p.summary) card.appendChild(el('div', 'ai-text', p.summary));
      if (p.suggestion) card.appendChild(el('div', 'ai-text', '建议：' + p.suggestion));
      box.appendChild(card);
    });
    box.appendChild(el('p', 'manage-hint', 'AI 持仓诊断由 DeepSeek 生成，仅供研究参考，不构成投资建议。'));
    box.scrollIntoView({ behavior: 'smooth', block: 'nearest' });
  }
  function readNum(id) {
    var v = ($(id) && $(id).value || '').trim();
    if (v === '') return null;
    var n = Number(v); return Number.isFinite(n) ? n : NaN;
  }
  function renderScreen(res) {
    var wrap = $('screenResults'); if (!wrap) return;
    wrap.textContent = '';
    wrap.appendChild(el('p', 'manage-hint', '扫描 ' + res.scanned + ' 只 A 股；目标价格区间 ' + res.in_price_range + ' 只；满足条件 ' + res.filtered + ' 只；AI 分析 ' + res.analyzed + ' 只。' + (res.truncated ? '（价格区间过大，本次只处理了部分结果，请缩小价格范围）' : '')));
    (res.candidates || []).forEach(function (c) {
      var card = el('div', 'ai-card');
      var head = el('div', 'ai-head');
      var name = el('div', 'ai-title', c.name + ' ' + c.code);
      head.appendChild(name);
      if (c.analysis) head.appendChild(el('span', 'ai-badge ' + actionClass(c.analysis.action), actionLabel(c.analysis.action) + ' · ' + c.analysis.confidence + '/100'));
      else head.appendChild(el('span', 'ai-badge', c.local_score + ' 分'));
      card.appendChild(head);
      var pct = c.pct == null ? '—' : ((c.pct > 0 ? '+' : '') + c.pct + '%');
      card.appendChild(el('div', 'ai-meta', '现价 ' + c.price + ' 元 · 今日 ' + pct + ' · PE ' + (c.pe == null ? '—' : c.pe) + ' · 市值 ' + (c.mv == null ? '—' : c.mv + ' 亿') + ' · 换手 ' + (c.turnover == null ? '—' : c.turnover + '%')));
      if (c.analysis) {
        if (c.analysis.summary) card.appendChild(el('div', 'ai-text', c.analysis.summary));
        appendList(card, '理由：', c.analysis.reasons);
        appendList(card, '风险：', c.analysis.risks);
        if (c.analysis.position_advice) card.appendChild(el('div', 'ai-text', '持仓建议：' + c.analysis.position_advice));
      }
      var add = el('button', 'primary', '加入自选');
      add.addEventListener('click', async function () {
        add.disabled = true;
        try { state = await api('/api/watchlist', 'POST', { action: 'add', code: c.code, name: c.name }); render(); add.textContent = '已加入'; msg('已加入自选：' + c.name); } catch (e) { add.disabled = false; screenMsg('加入自选失败：' + e.message, true); }
      });
      card.appendChild(add);
      wrap.appendChild(card);
    });
    if (!(res.candidates || []).length) wrap.appendChild(el('p', 'ai-text', res.note || '当前没有符合条件的股票'));
  }
  async function loadState() {
    if (!WORKER) { msg('未配置 Worker 地址', true); return; }
    try {
      state = await api('/api/state', 'GET');
      var mp = $('managePanel'); if (mp) mp.hidden = false;
      render(); status('Worker 已连接（修改会立即写入 Cloudflare KV）');
      loadHoldingsAlert(false);
    } catch (e) { status('Worker 连接失败：' + e.message + '；请用 4G/5G 打开本页，或稍后刷新重试', true); var ast = $('alertStatus'); if (ast) { ast.textContent = 'Worker 未连接，暂时无法加载持仓提醒'; ast.className = 'msg err'; } }
  }
  function initKey() {
    var input = $('deepseekKey'); var btn = $('saveKeyBtn'); if (!input || !btn) return;
    if (dsKey()) { input.placeholder = '已保存（本机），输入新 Key 可替换'; keyMsg('已保存 API Key（仅本机浏览器）'); }
    btn.addEventListener('click', function () {
      var v = (input.value || '').trim();
      if (!v) { localStorage.removeItem(KEY_STORE); input.placeholder = 'sk-...'; keyMsg('已清除本机 API Key'); return; }
      localStorage.setItem(KEY_STORE, v); input.value = ''; input.placeholder = '已保存（本机），输入新 Key 可替换'; keyMsg('已保存 API Key（仅本机浏览器，不会写入页面/KV/仓库）');
      loadHoldingsAlert(true);
    });
  }
  function bind() {
    var ab = $('alertRefreshBtn');
    if (ab) {
      ab.addEventListener('click', async function () {
        ab.disabled = true;
        try { await loadHoldingsAlert(true); } finally { ab.disabled = false; }
      });
    }
    var rb = $('refreshSnapBtn');
    if (rb) {
      rb.addEventListener('click', async function () {
        var st = $('refreshSnapMsg'); if (st) st.textContent = '正在触发…'; rb.disabled = true;
        try {
          var j = await api('/api/refresh', 'POST', {}, 20000);
          if (st) st.textContent = j.message || '已触发';
          if (j.ok) setTimeout(function () { location.replace(location.pathname + '?t=' + Date.now()); }, 75000); else rb.disabled = false;
        } catch (e) { if (st) st.textContent = '触发失败：' + e.message; rb.disabled = false; }
      });
    }
    var add = $('addBtn');
    if (add) {
      add.addEventListener('click', async function () {
        var code = ($('addCode').value || '').trim(); var name = ($('addName').value || '').trim();
        if (!/^\d{6}$/.test(code)) { msg('请输入 6 位 A 股代码', true); return; }
        try { state = await api('/api/watchlist', 'POST', { action: 'add', code: code, name: name }); $('addCode').value = ''; $('addName').value = ''; render(); msg('已添加自选；下一次快照更新时生效（或点「立即刷新快照」）'); } catch (e) { msg('添加失败：' + e.message, true); }
      });
    }
    var ap = $('aiPortfolioBtn');
    if (ap) {
      ap.addEventListener('click', async function () {
        if (!ensureKey()) return;
        ap.disabled = true; var old = ap.textContent; ap.textContent = '诊断中…';
        try { var res = await api('/api/ai-portfolio', 'POST', {}, 180000, true); showAiPortfolio(res); } catch (e) { msg('AI 持仓诊断失败：' + e.message, true); }
        finally { ap.disabled = false; ap.textContent = old; }
      });
    }
    var sb = $('screenBtn');
    if (sb) {
      sb.addEventListener('click', async function () {
        var pmin = readNum('screenMin'), pmax = readNum('screenMax');
        if (pmin == null || pmax == null || !Number.isFinite(pmin) || !Number.isFinite(pmax) || pmin <= 0 || pmax < pmin) { screenMsg('请输入有效的目标价格区间，例如 5 到 6 元', true); return; }
        var fields = [['screenPeMin', '市盈率'], ['screenPeMax', '市盈率'], ['screenMvMin', '总市值'], ['screenMvMax', '总市值'], ['screenTurnMin', '换手率'], ['screenTurnMax', '换手率'], ['screenPctMin', '今日涨跌幅'], ['screenPctMax', '今日涨跌幅']];
        var vals = {}; for (var i = 0; i < fields.length; i++) { var v = readNum(fields[i][0]); if (Number.isNaN(v)) { screenMsg(fields[i][1] + '需要填写数字或留空', true); return; } vals[fields[i][0]] = v; }
        var aiOnly = $('screenAiOnly') ? $('screenAiOnly').checked : true;
        if (aiOnly && !ensureKey()) { screenMsg('请先填写 DeepSeek API Key，或取消“只展示适合买入”', true); return; }
        sb.disabled = true; screenMsg('正在扫描 A 股并调用 DeepSeek 分析，可能需要 20–60 秒…');
        try {
          var res = await api('/api/screen', 'POST', {
            price_min: pmin, price_max: pmax, ai_only: aiOnly,
            main_board_only: $('screenMain') ? $('screenMain').checked : false,
            exclude_st: $('screenExSt') ? $('screenExSt').checked : true,
            pe_min: vals.screenPeMin, pe_max: vals.screenPeMax,
            mv_min: vals.screenMvMin, mv_max: vals.screenMvMax,
            turnover_min: vals.screenTurnMin, turnover_max: vals.screenTurnMax,
            change_min: vals.screenPctMin, change_max: vals.screenPctMax
          }, 240000, true);
          screenMsg(res.note || '筛选完成'); renderScreen(res);
        } catch (e) { screenMsg('筛选失败：' + e.message, true); }
        finally { sb.disabled = false; }
      });
    }
  }
  bind(); initKey(); var mp0 = $('managePanel'); if (mp0) mp0.hidden = false; render(); loadState();
})();
</script>
"""


def render_html(data: dict) -> str:
    now_text = esc(data.get("updated_text") or "")
    market_text = esc(data.get("market_text") or "")
    watch = data.get("watchlist") or []
    radar = data.get("radar") or []
    news = data.get("news") or []
    radar_note = esc(data.get("radar_note") or "")

    def watch_card(r: dict) -> str:
        label, cls = badge_for(r.get("action") or "", r.get("zone") or "")
        pct = to_float(r.get("pct"))
        pct_cls = "up" if pct is not None and pct > 0 else ("down" if pct is not None and pct < 0 else "flat")
        reasons = "".join(f"<li>{esc(x)}</li>" for x in (r.get("reasons") or []))
        return f"""
        <article class="card stock-card">
          <div class="card-top">
            <div><span class="name">{esc(r.get('name'))}</span><span class="code">{esc(r.get('code'))}</span></div>
            <span class="pill {cls}">{esc(label)} {esc(r.get('action'))}</span>
          </div>
          <div class="price-row">
            <span class="price">{fmt_num(r.get('price'))}</span>
            <span class="pct {pct_cls}">{fmt_num(r.get('pct'), 2, True)}%</span>
            <span class="score">评分 {fmt_num(r.get('score'), 1, True)}</span>
          </div>
          <div class="kv">
            <span>买入区 <b>{fmt_num(r.get('buy_low'))}–{fmt_num(r.get('buy_high'))}</b></span>
            <span>止损 <b>{fmt_num(r.get('stop_loss'))}</b></span>
            <span>目标 <b>{fmt_num(r.get('take_profit'))}</b></span>
            <span>规则信心 <b>{fmt_int(r.get('confidence'))}</b></span>
          </div>
          <p class="summary">{esc(r.get('summary'))}</p>
          {f'<ul class="reasons">{reasons}</ul>' if reasons else ''}
          <p class="meta">本地规则 · 未调用 DeepSeek</p>
        </article>"""

    def radar_card(r: dict) -> str:
        st = str(r.get("status") or "watch")
        st_text = {"ready": "规则偏多 · 现价在买入区", "wait": "规则偏多 · 等待回踩", "watch": "观察"}.get(st, "观察")
        pct = to_float(r.get("pct"))
        pct_cls = "up" if pct is not None and pct > 0 else ("down" if pct is not None and pct < 0 else "flat")
        reasons = "".join(f"<li>{esc(x)}</li>" for x in (r.get("reasons") or []))
        return f"""
        <article class="card radar-item">
          <div class="card-top">
            <div><span class="name">{esc(r.get('name'))}</span><span class="code">{esc(r.get('code'))}</span></div>
            <span class="pill st-{esc(st)}">{esc(st_text)}</span>
          </div>
          <div class="price-row">
            <span class="price">{fmt_num(r.get('price'))}</span>
            <span class="pct {pct_cls}">{fmt_num(r.get('pct'), 2, True)}%</span>
            <span class="score">评分 {fmt_num(r.get('score'), 1, True)}</span>
          </div>
          <div class="kv">
            <span>参考买入价 <b>{fmt_num(r.get('best_buy_price'))}</b></span>
            <span>买入区 <b>{fmt_num(r.get('buy_low'))}–{fmt_num(r.get('buy_high'))}</b></span>
            <span>止损 <b>{fmt_num(r.get('stop_loss'))}</b></span>
            <span>目标 <b>{fmt_num(r.get('take_profit'))}</b></span>
          </div>
          <p class="summary">{esc(r.get('summary'))}</p>
          {f'<ul class="reasons">{reasons}</ul>' if reasons else ''}
          <p class="meta">本地规则 · 未调用 DeepSeek</p>
        </article>"""

    def news_item(n: dict) -> str:
        title = esc(n.get("title") or "")
        url = safe_url(n.get("url"))
        title_html = f'<a href="{esc(url)}" target="_blank" rel="noopener noreferrer">{title}</a>' if url else title
        material = ' <span class="material">重要</span>' if n.get("material") else ""
        kind = "公告" if str(n.get("kind") or "") == "announcement" else "资讯"
        return f"""
        <li class="news-item">
          <div class="news-head"><span class="stock-tag">{esc(n.get('stock_name'))}</span><span class="news-kind">{esc(kind)}</span>{material}</div>
          <div class="news-title">{title_html}</div>
          <div class="news-meta">{esc(n.get('source') or '')} · {esc(n.get('published_text') or '')}</div>
        </li>"""

    watch_html = "".join(watch_card(r) for r in watch) or '<p class="empty">暂无自选数据（行情接口暂不可用，稍后自动重试）。</p>'
    radar_html = "".join(radar_card(r) for r in radar) or f'<p class="empty">{esc(radar_note or "暂未发现符合条件的主板候选。")}</p>'
    news_html = "".join(news_item(n) for n in news) or '<li class="empty">暂无资讯（接口暂不可用或今日暂无直接相关资讯）。</li>'
    radar_title = "机会雷达（仅沪深主板）" if data.get("main_board_only", True) else "机会雷达（全 A 股）"

    return f"""<!doctype html>
<html lang="zh-CN">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1, viewport-fit=cover">
<meta name="color-scheme" content="dark">
<title>观澜 · 股市观察台（手机快照）</title>
<style>
  :root {{ --bg:#0c0f16; --panel:#141a24; --panel2:#1a2230; --line:#263145; --text:#e9eef7; --muted:#8c9ab0; --gold:#e8b85c; --red:#ff6b6b; --green:#4bcf9a; --blue:#66aaff; }}
  * {{ box-sizing:border-box; }}
  body {{ margin:0; background:radial-gradient(1200px 500px at 50% -80px, #1b2433 0%, var(--bg) 55%); color:var(--text); font-family:-apple-system,BlinkMacSystemFont,"Segoe UI","PingFang SC","Microsoft YaHei",sans-serif; line-height:1.5; }}
  .wrap {{ max-width:860px; margin:0 auto; padding:20px 14px 40px; }}
  header {{ display:flex; flex-wrap:wrap; gap:10px; align-items:flex-start; justify-content:space-between; margin-bottom:10px; }}
  h1 {{ font-size:20px; margin:0; letter-spacing:.5px; }}
  h1 small {{ display:block; color:var(--muted); font-size:12px; font-weight:400; margin-top:4px; }}
  .refresh {{ background:linear-gradient(135deg,#f0c36b,#c9913f); color:#211605; border:0; border-radius:999px; padding:9px 18px; font-size:14px; font-weight:700; cursor:pointer; box-shadow:0 4px 14px rgba(232,184,92,.22); }}
  .refresh:active {{ transform:translateY(1px); }}
  .topline {{ color:var(--muted); font-size:12.5px; margin:0 0 14px; }}
  .topline b {{ color:var(--text); font-weight:600; }}
  .notice {{ background:#1a1e2a; border:1px solid var(--line); border-left:3px solid var(--gold); border-radius:10px; padding:9px 12px; color:#b7c3d6; font-size:12.5px; margin:0 0 18px; }}
  h2 {{ font-size:15px; margin:24px 0 10px; color:#f2d391; letter-spacing:.5px; }}
  h2 span {{ display:inline-block; font-size:11px; color:var(--muted); font-weight:400; margin-left:6px; }}
  .card {{ background:linear-gradient(180deg, var(--panel2), var(--panel)); border:1px solid var(--line); border-radius:14px; padding:13px 14px; margin:0 0 11px; box-shadow:0 6px 18px rgba(0,0,0,.16); }}
  .card-top {{ display:flex; align-items:center; justify-content:space-between; gap:8px; }}
  .name {{ font-size:16px; font-weight:700; margin-right:7px; }}
  .code {{ color:var(--muted); font-size:12px; font-variant-numeric:tabular-nums; }}
  .pill {{ display:inline-block; font-size:11.5px; padding:2px 8px; border-radius:999px; border:1px solid var(--line); white-space:nowrap; }}
  .pill.is-buy, .pill.st-ready {{ color:#ffd58a; border-color:#6d5327; background:#2a2114; }}
  .pill.is-sell {{ color:#8de0be; border-color:#285b48; background:#13261f; }}
  .pill.is-neutral, .pill.st-watch {{ color:#aab7ca; }}
  .pill.st-wait {{ color:#f0c36b; border-color:#5c4a2a; }}
  .price-row {{ display:flex; align-items:baseline; gap:9px; margin-top:7px; flex-wrap:wrap; }}
  .price {{ font-size:21px; font-weight:700; font-variant-numeric:tabular-nums; }}
  .pct {{ font-size:13px; font-variant-numeric:tabular-nums; }}
  .pct.up {{ color:var(--red); }} .pct.down {{ color:var(--green); }} .pct.flat {{ color:var(--muted); }}
  .score {{ color:#f0c36b; font-size:12.5px; margin-left:auto; }}
  .kv {{ display:flex; flex-wrap:wrap; gap:5px 14px; color:var(--muted); font-size:12.5px; margin-top:8px; }}
  .kv b {{ color:#dbe5f3; font-weight:600; font-variant-numeric:tabular-nums; }}
  .summary {{ color:#c3cfe0; font-size:13px; margin:8px 0 0; }}
  .reasons {{ color:#9eacbf; font-size:12.5px; margin:6px 0 0; padding-left:18px; }}
  .meta {{ color:#68778c; font-size:11.5px; margin:7px 0 0; }}
  .news-list {{ list-style:none; margin:0; padding:0; }}
  .news-item {{ border-bottom:1px solid #1f2a3a; padding:10px 2px; }}
  .news-item:last-child {{ border-bottom:0; }}
  .news-head {{ display:flex; align-items:center; gap:6px; font-size:11.5px; }}
  .stock-tag {{ color:#f0c36b; }}
  .news-kind {{ color:#7e8da4; border:1px solid #2a3548; border-radius:4px; padding:0 4px; }}
  .material {{ color:#ffb28a; border:1px solid #6d3a24; border-radius:4px; padding:0 4px; }}
  .news-title {{ font-size:13.5px; margin-top:4px; }}
  .news-title a {{ color:#dfe8f6; text-decoration:none; }}
  .news-title a:hover {{ text-decoration:underline; }}
  .news-meta {{ color:#69788d; font-size:11.5px; margin-top:3px; }}
  .empty {{ color:var(--muted); font-size:13px; padding:8px 2px; }}
{MANAGE_CSS}
  footer {{ color:#66758a; font-size:11.5px; border-top:1px solid #1e2838; margin-top:26px; padding-top:12px; }}
</style>
</head>
<body data-worker="{esc(data.get('worker_url') or '')}" data-fallback="{esc(json.dumps([{'secid': w.get('secid'), 'code': w.get('code'), 'name': w.get('name')} for w in (data.get('watchlist') or [])], ensure_ascii=False))}">
<div class="wrap">
  <header>
    <h1>观澜 · 股市观察台<small>手机互动快照 · 不依赖电脑</small></h1>
    <button class="refresh" type="button" onclick="location.replace(location.pathname + '?t=' + Date.now())">刷新</button>
  </header>
  <p class="topline">最后更新：<b>{now_text}</b> ｜ 市场状态：{market_text}</p>
  <p class="notice">非实时快照：本页由 GitHub Actions 生成并发布；自动更新在 A 股交易日 09:35–15:05（北京时间）每 12 分钟一次（deed.page 免费版每站点每小时最多 6 次）；其他时间不自动更新。点「立即刷新快照」可手动触发（约 1 分钟）。点右上角「刷新」只会加载最新已发布版本。快照卡片由本地量化规则生成；AI 分析与目标价选股需你在手机输入 DeepSeek API Key 后调用 DeepSeek，Key 仅保存在本机浏览器，不写入页面/KV/仓库。</p>

  <section class="manage alert" id="holdingsAlert">
    <h2 style="margin-top:0">今日持仓提醒 <span>今天该卖 / 可以再观察</span></h2>
    <p class="manage-hint">根据你的持仓成本、股数、现价、均线/RSI 与仓位集中度，把持仓分为「今天该卖」和「可以再观察」。填写 DeepSeek API Key 后使用 AI 判断；未填写或 AI 失败时自动用本地止损/趋势规则提醒。仅研究参考，不自动下单。</p>
    <div class="row">
      <button class="primary" id="alertRefreshBtn" type="button">刷新提醒</button>
      <span class="msg" id="alertStatus">加载中…</span>
    </div>
    <p class="manage-hint" id="alertSummary"></p>
    <div id="alertBody"></div>
  </section>

  <section class="manage" id="manage">
    <h2 style="margin-top:0">手机添加自选 / 成本 <span>无口令 · 成本存 KV</span></h2>
    <p class="manage-hint">任何拿到本页链接的人都能查看/修改自选和成本；成本不在公开快照卡片中显示，但保存在 Worker /api/state 中。添加/删除的自选会在下一次快照更新时生效（A 股交易日 09:35–15:05 每 12 分钟自动更新（deed.page 免费版每站点每小时最多 6 次），或点「立即刷新快照」）。若一直显示“连接中/连接失败”，请用 4G/5G 打开本页，并直接测试 <a href="https://api.guanlan-snapshot-5tzmri.workers.dev/api/state" target="_blank" rel="noopener" style="color:#f0c36b">Worker /api/state</a>。</p>
    <div class="row" style="margin-top:8px">
      <button class="primary" id="refreshSnapBtn" type="button">立即刷新快照</button>
      <button id="aiPortfolioBtn" type="button">AI 持仓诊断</button>
      <span class="manage-hint" id="refreshSnapMsg"></span>
    </div>
    <div id="managePanel">
      <p class="msg" id="manageStatus">Worker 连接中…</p>
      <div class="manage-list" id="manageList"></div>
      <div class="row" style="margin-top:10px">
        <input class="code" id="addCode" type="text" inputmode="numeric" maxlength="6" placeholder="6 位代码" />
        <input class="name" id="addName" type="text" maxlength="20" placeholder="名称（可选）" />
        <button class="primary" id="addBtn" type="button">添加自选</button>
      </div>
      <p class="manage-hint">示例：002050 三花智控；支持沪深 A 股（6 开头自动识别沪市，其余深市）。</p>
    </div>
    <p class="msg" id="manageMsg"></p>
  </section>

  <section class="manage" id="aiKeyBox">
    <h2 style="margin-top:0">DeepSeek API Key <span>手机端输入 · 仅保存在本机</span></h2>
    <p class="manage-hint">用于单股 AI 分析、AI 持仓诊断和目标价选股。Key 只保存在本机浏览器 localStorage，调用时通过 HTTPS 发给 Worker 转发 DeepSeek；不写入页面、KV 或 GitHub，也不会出现在快照卡片里。请使用你自己的 DeepSeek API Key。</p>
    <div class="row">
      <input class="key-input" id="deepseekKey" type="password" placeholder="sk-..." autocomplete="off" spellcheck="false" />
      <button class="primary" id="saveKeyBtn" type="button">保存 Key</button>
      <span class="msg" id="keyMsg"></span>
    </div>
  </section>

  <div class="manage" id="aiResult" hidden></div>

  <section class="manage" id="screener">
    <h2 style="margin-top:0">目标价选股 <span>价格 + 多条件 + DeepSeek 仅买入</span></h2>
    <p class="manage-hint">输入目标价格区间，再按市盈率、市值、换手率、今日涨跌幅等条件筛选；AI 会结合你的持仓逐只分析，<b>只展示 AI 判定适合买入的股票</b>。需要先在上方填写 DeepSeek API Key；AI 分析可能耗时 20–60 秒。</p>
    <div class="row">
      <span class="manage-hint">价格区间</span>
      <input class="price" id="screenMin" type="number" step="0.01" min="0" placeholder="最低 如 5" />
      <span>-</span>
      <input class="price" id="screenMax" type="number" step="0.01" min="0" placeholder="最高 如 6" />
      <span class="manage-hint">元</span>
    </div>
    <div class="row">
      <span class="manage-hint">市盈率 PE</span>
      <input class="price" id="screenPeMin" type="number" step="0.1" placeholder="最低" />
      <span>-</span>
      <input class="price" id="screenPeMax" type="number" step="0.1" placeholder="最高" />
      <span class="manage-hint">总市值(亿)</span>
      <input class="price" id="screenMvMin" type="number" step="1" placeholder="最低" />
      <span>-</span>
      <input class="price" id="screenMvMax" type="number" step="1" placeholder="最高" />
    </div>
    <div class="row">
      <span class="manage-hint">换手率 %</span>
      <input class="price" id="screenTurnMin" type="number" step="0.1" placeholder="最低" />
      <span>-</span>
      <input class="price" id="screenTurnMax" type="number" step="0.1" placeholder="最高" />
      <span class="manage-hint">今日涨跌 %</span>
      <input class="price" id="screenPctMin" type="number" step="0.1" placeholder="最低" />
      <span>-</span>
      <input class="price" id="screenPctMax" type="number" step="0.1" placeholder="最高" />
    </div>
    <div class="row">
      <label class="check"><input type="checkbox" id="screenMain" />仅沪深主板</label>
      <label class="check"><input type="checkbox" id="screenExSt" checked />排除 ST</label>
      <label class="check"><input type="checkbox" id="screenAiOnly" checked />只展示适合买入(AI)</label>
      <button class="primary" id="screenBtn" type="button">筛选并分析</button>
    </div>
    <p class="msg" id="screenMsg"></p>
    <div id="screenResults"></div>
  </section>

  <h2>自选股 <span>本地规则 · 非实时</span></h2>
  {watch_html}

  <h2>{esc(radar_title)} <span>默认排除创业板/科创板/北交所/ST/新股</span></h2>
  {radar_html}

  <h2>自选资讯 <span>公告 + 直接相关资讯 · 最多 12 条</span></h2>
  <ul class="news-list">{news_html}</ul>

  <footer>
    本页面为手机互动快照（公开页面），数据来自公开行情接口，可能延迟、缺失或与交易软件不一致；评分/买入区/止损/目标仅为量化规则研究，不构成投资建议，不自动下单。AI 分析与目标价选股由你在本机输入 DeepSeek API Key 后调用 DeepSeek 生成，仅供研究参考。<br>
    生成脚本：cloud_snapshot.py ｜ 自动更新：A 股交易日 09:35–15:05（北京时间）每 12 分钟一次（deed.page 免费版每站点每小时最多 6 次）；其他时间不自动更新。也可点「立即刷新快照」。
  </footer>
</div>
{MANAGE_JS}
</body>
</html>
"""


def publish_to_deed(html_text: str, slug: str, token: str | None) -> dict:
    params = urllib.parse.urlencode({"slug": slug, "ref": "guanlan-snapshot"})
    url = f"{DEED_API}?{params}"
    body = html_text.encode("utf-8")
    req = urllib.request.Request(url, data=body, method="PUT")
    req.add_header("Content-Type", "text/html; charset=utf-8")
    req.add_header("X-Client", "Guanlan Snapshot")
    if token:
        req.add_header("Authorization", f"Bearer {token}")
    try:
        with urllib.request.urlopen(req, timeout=45) as resp:
            raw = resp.read().decode("utf-8", errors="replace")
            status = resp.status
    except urllib.error.HTTPError as exc:
        detail = exc.read().decode("utf-8", errors="replace")[:400]
        raise SystemExit(f"deed.page 发布失败：HTTP {exc.code} {detail}") from exc
    except Exception as exc:  # noqa: BLE001
        raise SystemExit(f"deed.page 发布失败：{exc}") from exc
    try:
        obj = json.loads(raw)
    except Exception as exc:  # noqa: BLE001
        raise SystemExit(f"deed.page 返回非 JSON：{raw[:200]}") from exc
    if not obj.get("ok"):
        raise SystemExit(f"deed.page 发布失败：{str(obj)[:300]}")
    return {"status": status, "obj": obj}


def read_token() -> str:
    env_token = (os.environ.get("DEEDPAGE_TOKEN") or "").strip()
    if env_token:
        return env_token
    if TOKEN_FILE.exists():
        try:
            return TOKEN_FILE.read_text(encoding="utf-8").strip()
        except Exception:  # noqa: BLE001
            return ""
    return ""


def save_token(token: str) -> None:
    if not token:
        return
    try:
        TOKEN_FILE.parent.mkdir(parents=True, exist_ok=True)
        TOKEN_FILE.write_text(token + "\n", encoding="utf-8")
        try:
            os.chmod(TOKEN_FILE, 0o600)
        except Exception:  # noqa: BLE001
            pass
    except Exception as exc:  # noqa: BLE001
        print(f"[warn] 保存 deed token 失败：{exc}", file=sys.stderr)


def main() -> int:
    parser = argparse.ArgumentParser(description="生成观澜手机快照并可发布到 deed.page")
    parser.add_argument("--config", default=str(DEFAULT_CONFIG_PATH), help="快照配置文件路径")
    parser.add_argument("--out", default="", help="输出 HTML 路径（可选）")
    parser.add_argument("--publish", action="store_true", help="发布到 deed.page")
    parser.add_argument("--slug", default="", help="deed.page slug（默认读取配置文件）")
    args = parser.parse_args()

    snap_cfg = load_snapshot_config(Path(args.config))
    watch_items = [x for x in (snap_cfg.get("watchlist") or []) if isinstance(x, dict) and x.get("secid")]
    radar_cfg = dict(DEFAULT_RADAR)
    radar_cfg.update(snap_cfg.get("radar") or {})
    cfg = make_rule_config(radar_cfg)
    now = time.time()
    worker_url = str(snap_cfg.get("worker_url") or "").strip().rstrip("/")
    if worker_url:
        # 手机端通过 Worker 添加的自选优先；获取失败时回退 snapshot_config.json
        try:
            req = urllib.request.Request(worker_url + "/api/public", headers={"User-Agent": "guanlan-snapshot"})
            with urllib.request.urlopen(req, timeout=8) as resp:
                wl = (json.loads(resp.read().decode("utf-8", "replace")) or {}).get("watchlist") or []
            wl = [x for x in wl if isinstance(x, dict) and x.get("secid")]
            if wl:
                watch_items = wl
                print(f"已从 Worker 读取自选：{len(watch_items)} 只")
        except Exception as exc:  # noqa: BLE001
            print(f"[warn] 读取 Worker 自选失败，回退 snapshot_config.json：{exc}", file=sys.stderr)

    status = {}
    try:
        status = market.market_status("A", now) or {}
    except Exception:  # noqa: BLE001
        status = {}

    secids = [str(w.get("secid")) for w in watch_items]
    quotes = fetch_quotes_safe(secids)
    bars_map = fetch_bars_many(secids)
    watch_rows = build_watchlist(watch_items, quotes, bars_map, cfg, now)
    radar_rows, radar_note = build_radar(radar_cfg, set(secids), cfg, now)

    news: list[dict] = []
    try:
        news = fetch_news_for(watch_items)
    except Exception as exc:  # noqa: BLE001
        print(f"[warn] news failed: {exc}", file=sys.stderr)

    updated = datetime.fromtimestamp(now, BEIJING_TZ).strftime("%Y-%m-%d %H:%M:%S")
    data = {
        "updated_text": updated + "（北京时间）",
        "market_text": str(status.get("status_text") or "—"),
        "watchlist": watch_rows,
        "radar": radar_rows,
        "radar_note": radar_note,
        "news": news,
        "main_board_only": bool(radar_cfg.get("main_board_only", True)),
        "worker_url": worker_url,
    }
    html_text = render_html(data)

    if args.out:
        out = Path(args.out)
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(html_text, encoding="utf-8")
        print(f"已生成 {out}（自选 {len(watch_rows)}、雷达 {len(radar_rows)}、资讯 {len(news)}，{len(html_text)} 字节）")

    if not args.publish:
        return 0

    slug = args.slug or str((snap_cfg.get("deed") or {}).get("slug") or "")
    if not slug:
        slug = "guanlan-snapshot-" + "".join(random.choices(string.ascii_lowercase + string.digits, k=8))
        print(f"未配置 slug，首次发布使用随机 slug：{slug}")
    token = read_token()
    if not token and os.environ.get("GITHUB_ACTIONS"):
        raise SystemExit("GITHUB_ACTIONS 中缺少 DEEDPAGE_TOKEN secret；请在仓库 Settings → Secrets and variables → Actions 中添加。")
    result = publish_to_deed(html_text, slug, token or None)
    obj = result["obj"]
    new_token = str(obj.get("token") or "")
    if new_token:
        save_token(new_token)
        print("已保存 owner token 到 data/deed_token.txt（不要提交/分享）")
    url = str(obj.get("url") or f"https://{slug}.deed.page/")
    try:
        URL_FILE.parent.mkdir(parents=True, exist_ok=True)
        URL_FILE.write_text(url + "\n", encoding="utf-8")
    except Exception:  # noqa: BLE001
        pass
    print(f"已发布：{url}（version={obj.get('version') or '?'}）")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
