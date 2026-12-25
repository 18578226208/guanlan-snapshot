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
"""

MANAGE_JS = r"""
<script>
(function () {
  var WORKER = (document.body && document.body.dataset.worker || '').replace(/\/+$/, '');
  var $ = function (id) { return document.getElementById(id); };
  var FALLBACK = [];
  try { FALLBACK = JSON.parse(document.body.dataset.fallback || '[]'); } catch (e) {}
  var state = { watchlist: FALLBACK, portfolio: {} };
  function msg(text, isErr) { var m = $('manageMsg'); if (!m) return; m.textContent = text || ''; m.className = 'msg' + (isErr ? ' err' : ''); }
  function status(text, isErr) { var s = $('manageStatus'); if (!s) return; s.textContent = text || ''; s.className = 'msg' + (isErr ? ' err' : ''); }
  function el(tag, cls, text) { var n = document.createElement(tag); if (cls) n.className = cls; if (text != null) n.textContent = text; return n; }
  async function api(path, method, body, timeoutMs) {
    var waitMs = timeoutMs || 9000;
    var ctrl = new AbortController(); var timer = setTimeout(function () { ctrl.abort(); }, waitMs);
    var r;
    try { r = await fetch(WORKER + path, { method: method || 'GET', headers: { 'Content-Type': 'application/json' }, body: body ? JSON.stringify(body) : undefined, signal: ctrl.signal }); }
    catch (e) { if (e && e.name === 'AbortError') throw new Error('请求超时（' + Math.round(waitMs / 1000) + ' 秒）'); throw e; }
    finally { clearTimeout(timer); }
    var j = null; try { j = await r.json(); } catch (e) {}
    if (!r.ok || !j || !j.ok) throw new Error((j && j.error) || ('HTTP ' + r.status));
    return j;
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
      var cost = el('input', 'cost'); cost.type = 'number'; cost.step = '0.01'; cost.placeholder = '成本'; cost.value = pf.cost == null ? '' : String(pf.cost);
      var shares = el('input', 'shares'); shares.type = 'number'; shares.step = '1'; shares.placeholder = '股数'; shares.value = pf.shares == null ? '' : String(pf.shares);
      var save = el('button', '', '保存成本');
      save.addEventListener('click', async function () {
        try {
          state = await api('/api/cost', 'POST', { secid: w.secid, cost: cost.value === '' ? null : Number(cost.value), shares: shares.value === '' ? null : Number(shares.value) });
          render(); msg('已保存 ' + (w.name || w.code) + ' 的成本/股数（存 Cloudflare KV）');
        } catch (e) { msg('保存失败：' + e.message, true); }
      });
      var del = el('button', 'danger', '删除');
      del.addEventListener('click', async function () {
        if (!confirm('从自选中删除 ' + (w.name || w.code) + '？')) return;
        try { state = await api('/api/watchlist', 'POST', { action: 'remove', secid: w.secid }); render(); msg('已删除自选；下一次快照更新时生效（A 股交易日 09:35–15:05 每 12 分钟自动更新（deed.page 免费版每站点每小时最多 6 次），或点「立即刷新快照」）'); } catch (e) { msg('删除失败：' + e.message, true); }
      });
      row.appendChild(cost); row.appendChild(shares); row.appendChild(save); row.appendChild(del);
      list.appendChild(row);
    });
  }
  async function loadState() {
    if (!WORKER) { msg('未配置 Worker 地址', true); return; }
    try {
      state = await api('/api/state', 'GET');
      var mp = $('managePanel'); if (mp) mp.hidden = false;
      render(); status('Worker 已连接（修改会立即写入 Cloudflare KV）');
    } catch (e) { status('Worker 连接失败：' + e.message + '；请用 4G/5G 打开本页，或稍后刷新重试', true); }
  }
  function bind() {
    var rb = $('refreshSnapBtn');
    if (rb) {
      rb.addEventListener('click', async function () {
        var st = $('refreshSnapMsg'); if (st) st.textContent = '正在触发…';
        rb.disabled = true;
        try {
          var j = await api('/api/refresh', 'POST', {}, 20000);
          if (st) st.textContent = j.message || '已触发';
          if (j.ok) {
            setTimeout(function () { location.replace(location.pathname + '?t=' + Date.now()); }, 75000);
          } else { rb.disabled = false; }
        } catch (e) { if (st) st.textContent = '触发失败：' + e.message; rb.disabled = false; }
      });
    }
    var add = $('addBtn');
    if (add) {
      add.addEventListener('click', async function () {
        var code = ($('addCode').value || '').trim(); var name = ($('addName').value || '').trim();
        if (!/^\d{6}$/.test(code)) { msg('请输入 6 位 A 股代码', true); return; }
        try {
          state = await api('/api/watchlist', 'POST', { action: 'add', code: code, name: name });
          $('addCode').value = ''; $('addName').value = ''; render(); msg('已添加自选；下一次快照更新时生效（A 股交易日 09:35–15:05 每 12 分钟自动更新（deed.page 免费版每站点每小时最多 6 次），或点「立即刷新快照」）');
        } catch (e) { msg('添加失败：' + e.message, true); }
      });
    }
  }
  bind(); var mp0 = $('managePanel'); if (mp0) mp0.hidden = false; render(); loadState();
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
    <h1>观澜 · 股市观察台<small>手机只读快照 · 不依赖电脑</small></h1>
    <button class="refresh" type="button" onclick="location.replace(location.pathname + '?t=' + Date.now())">刷新</button>
  </header>
  <p class="topline">最后更新：<b>{now_text}</b> ｜ 市场状态：{market_text}</p>
  <p class="notice">非实时快照：本页由 GitHub Actions 生成并发布；自动更新在 A 股交易日 09:35–15:05（北京时间）每 5 分钟一次；其他时间不自动更新。点「立即刷新快照」可手动触发（约 1 分钟）。点右上角「刷新」只会加载最新已发布版本。页面公开只读，不含持仓成本、设置或 API Key；未调用 DeepSeek，均为本地量化规则。</p>

  <section class="manage" id="manage">
    <h2 style="margin-top:0">手机添加自选 / 成本 <span>无口令 · 成本存 KV</span></h2>
    <p class="manage-hint">任何拿到本页链接的人都能查看/修改自选和成本；成本不在公开快照卡片中显示，但保存在 Worker /api/state 中。添加/删除的自选会在下一次快照更新时生效（A 股交易日 09:35–15:05 每 12 分钟自动更新（deed.page 免费版每站点每小时最多 6 次），或点「立即刷新快照」）。若一直显示“连接中/连接失败”，请用 4G/5G 打开本页，并直接测试 <a href="https://api.guanlan-snapshot-5tzmri.workers.dev/api/state" target="_blank" rel="noopener" style="color:#f0c36b">Worker /api/state</a>。</p>
    <div class="row" style="margin-top:8px">
      <button class="primary" id="refreshSnapBtn" type="button">立即刷新快照</button>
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

  <h2>自选股 <span>本地规则 · 非实时</span></h2>
  {watch_html}

  <h2>{esc(radar_title)} <span>默认排除创业板/科创板/北交所/ST/新股</span></h2>
  {radar_html}

  <h2>自选资讯 <span>公告 + 直接相关资讯 · 最多 12 条</span></h2>
  <ul class="news-list">{news_html}</ul>

  <footer>
    本页面为静态只读快照，数据来自公开行情接口，可能延迟、缺失或与交易软件不一致；评分/买入区/止损/目标仅为量化规则研究，不构成投资建议，不自动下单。<br>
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
