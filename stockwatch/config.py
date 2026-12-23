"""配置加载、校验、保存；公共配置脱敏。"""

from __future__ import annotations

import copy
import json
import os
import threading
import time
from pathlib import Path
from typing import Any

from .util import ConfigError, to_float

ROOT_DIR = Path(__file__).resolve().parent.parent
DEFAULT_DATA_DIR = ROOT_DIR / "data"

DEFAULT_CONFIG: dict[str, Any] = {
    "server": {"host": "127.0.0.1", "port": 8765, "open_browser": True},
    "poll_seconds": 15,
    "ai": {
        "enabled": True,
        "api_key": "",
        "base_url": "https://api.deepseek.com",
        "model": "deepseek-chat",
        "temperature": 0.3,
        "max_tokens": 1800,
        "review_interval_minutes": 120,
        "deep_review_enabled": True,
        "deep_review_delay_minutes": 10,
        "ai_bias_ttl_minutes": 720,
        "notify_on_close": True,
        "daily_call_limit": 50,
        "daily_token_budget": 600000,
        "price_input_per_million": 2.0,
        "price_output_per_million": 8.0,
        "timeout_seconds": 90,
        "max_retries": 2,
    },
    "signals": {
        "enabled": True,
        "buy_threshold": 34,
        "sell_threshold": -30,
        "strong_threshold": 55,
        "cooldown_minutes": 180,
        "quote_fresh_seconds": 180,
        "notify_on_close": True,
    },
    "radar": {
        "enabled": True,
        "main_board_only": True,
        "universe_size": 60,
        "scan_limit": 30,
        "scan_interval_seconds": 45,
        "kline_refresh_minutes": 10,
        "rule_threshold": 38,
        "ai_confirm": True,
        "ai_min_confidence": 65,
        "ai_max_per_scan": 1,
        "daily_ai_limit": 12,
        "ai_ttl_minutes": 240,
        "ai_retry_minutes": 10,
        "cooldown_minutes": 180,
        "entry_tolerance_pct": 0.5,
        "auto_closed_research": True,
        "closed_research_delay_minutes": 20,
        "notify_closed": True,
        "display_limit": 6,
    },
    "news": {
        "enabled": True,
        "poll_minutes": 15,
        "fetch_limit": 8,
        "display_limit": 12,
        "ai_review_on_material": True,
        "trigger_max_age_hours": 24,
        "trigger_cooldown_minutes": 60,
        "max_ai_triggers_per_day": 3,
    },
    "notifications": {
        "windows": {"enabled": True},
        "wecom": {"enabled": False, "webhook": ""},
        "dingtalk": {"enabled": False, "webhook": "", "secret": ""},
        "feishu": {"enabled": False, "webhook": ""},
        "serverchan": {"enabled": False, "sendkey": ""},
        "telegram": {"enabled": False, "bot_token": "", "chat_id": ""},
        "email": {
            "enabled": False,
            "host": "",
            "port": 465,
            "ssl": True,
            "username": "",
            "password": "",
            "from": "",
            "to": "",
        },
    },
}

# 需要脱敏、且更新时“留空=保持原值”的字段：(section, channel, field)
SECRET_PATHS = [
    ("notifications", "wecom", "webhook"),
    ("notifications", "dingtalk", "webhook"),
    ("notifications", "dingtalk", "secret"),
    ("notifications", "feishu", "webhook"),
    ("notifications", "serverchan", "sendkey"),
    ("notifications", "telegram", "bot_token"),
    ("notifications", "email", "password"),
]
SECRET_FLAG_NAMES = {
    "webhook": "has_webhook",
    "secret": "has_secret",
    "sendkey": "has_sendkey",
    "bot_token": "has_bot_token",
    "password": "has_password",
}

# 通知渠道允许的非秘密字段（白名单）
NOTIFY_FIELDS: dict[str, set[str]] = {
    "windows": {"enabled"},
    "wecom": {"enabled"},
    "dingtalk": {"enabled"},
    "feishu": {"enabled"},
    "serverchan": {"enabled"},
    "telegram": {"enabled", "chat_id"},
    "email": {"enabled", "host", "port", "ssl", "username", "from", "to"},
}

INT_RANGES: dict[str, tuple[int, int]] = {
    "poll_seconds": (5, 300),
    "ai.max_tokens": (256, 8000),
    "ai.review_interval_minutes": (15, 720),
    "ai.deep_review_delay_minutes": (1, 120),
    "ai.ai_bias_ttl_minutes": (15, 2880),
    "ai.daily_call_limit": (1, 500),
    "ai.daily_token_budget": (1000, 20000000),
    "ai.timeout_seconds": (10, 300),
    "ai.max_retries": (0, 5),
    "signals.buy_threshold": (5, 95),
    "signals.sell_threshold": (-95, -5),
    "signals.strong_threshold": (10, 100),
    "signals.cooldown_minutes": (0, 2880),
    "signals.quote_fresh_seconds": (30, 3600),
    "radar.universe_size": (20, 120),
    "radar.scan_limit": (10, 60),
    "radar.scan_interval_seconds": (20, 300),
    "radar.kline_refresh_minutes": (3, 120),
    "radar.rule_threshold": (10, 95),
    "radar.ai_min_confidence": (40, 95),
    "radar.ai_max_per_scan": (1, 5),
    "radar.daily_ai_limit": (1, 50),
    "radar.ai_ttl_minutes": (30, 720),
    "radar.ai_retry_minutes": (3, 120),
    "radar.cooldown_minutes": (0, 1440),
    "radar.closed_research_delay_minutes": (1, 120),
    "radar.display_limit": (3, 12),
    "news.poll_minutes": (5, 120),
    "news.fetch_limit": (4, 12),
    "news.display_limit": (5, 30),
    "news.trigger_max_age_hours": (1, 168),
    "news.trigger_cooldown_minutes": (5, 720),
    "news.max_ai_triggers_per_day": (1, 10),
}

FLOAT_RANGES: dict[str, tuple[float, float]] = {
    "ai.temperature": (0.0, 1.5),
    "ai.price_input_per_million": (0.0, 10000.0),
    "ai.price_output_per_million": (0.0, 10000.0),
    "radar.entry_tolerance_pct": (0.0, 3.0),
}

BOOL_PATHS = {
    "ai.enabled",
    "ai.deep_review_enabled",
    "ai.notify_on_close",
    "signals.enabled",
    "signals.notify_on_close",
    "notifications.windows.enabled",
    "notifications.wecom.enabled",
    "notifications.dingtalk.enabled",
    "notifications.feishu.enabled",
    "notifications.serverchan.enabled",
    "notifications.telegram.enabled",
    "notifications.email.enabled",
    "notifications.email.ssl",
    "radar.enabled",
    "radar.main_board_only",
    "radar.ai_confirm",
    "radar.auto_closed_research",
    "radar.notify_closed",
    "news.enabled",
    "news.ai_review_on_material",
}


def data_dir_path(override: str | os.PathLike[str] | None = None) -> Path:
    if override:
        return Path(override).expanduser().resolve()
    env = os.environ.get("STOCKWATCH_DATA_DIR")
    if env:
        return Path(env).expanduser().resolve()
    return DEFAULT_DATA_DIR


def _deep_merge(base: dict[str, Any], patch: dict[str, Any]) -> dict[str, Any]:
    out = copy.deepcopy(base)
    for key, value in patch.items():
        if isinstance(value, dict) and isinstance(out.get(key), dict):
            out[key] = _deep_merge(out[key], value)
        else:
            out[key] = copy.deepcopy(value)
    return out


def effective_api_key(config: dict[str, Any]) -> tuple[str, str]:
    """返回 (key, source)。环境变量 DEEPSEEK_API_KEY 优先。"""
    env_key = (os.environ.get("DEEPSEEK_API_KEY") or "").strip()
    if env_key:
        return env_key, "env"
    cfg_key = str((config.get("ai") or {}).get("api_key") or "").strip()
    if cfg_key:
        return cfg_key, "config"
    return "", "none"


def effective_base_url(config: dict[str, Any]) -> str:
    env_url = (os.environ.get("DEEPSEEK_BASE_URL") or "").strip()
    if env_url:
        return env_url
    return str((config.get("ai") or {}).get("base_url") or DEFAULT_CONFIG["ai"]["base_url"]).strip()


def public_config(config: dict[str, Any]) -> dict[str, Any]:
    """给前端的配置：不包含任何秘密原文，只含 has_* 标志。"""
    cfg = copy.deepcopy(config)
    ai = cfg.get("ai", {})
    key, source = effective_api_key(config)
    ai.pop("api_key", None)
    ai["has_api_key"] = bool(key)
    ai["api_key_source"] = source
    notifications = cfg.get("notifications", {})
    for section, channel, field in SECRET_PATHS:
        ch = notifications.get(channel)
        if not isinstance(ch, dict):
            continue
        value = ch.pop(field, "")
        ch[SECRET_FLAG_NAMES.get(field, f"has_{field}")] = bool(str(value or "").strip())
    return {
        "poll_seconds": cfg.get("poll_seconds", 15),
        "ai": ai,
        "signals": cfg.get("signals", {}),
        "radar": cfg.get("radar", {}),
        "news": cfg.get("news", {}),
        "notifications": notifications,
    }


class ConfigStore:
    def __init__(self, data_dir: Path | None = None):
        self.data_dir = Path(data_dir) if data_dir else data_dir_path()
        self.path = self.data_dir / "config.json"
        self._lock = threading.RLock()
        self._config = self._load()

    def _load(self) -> dict[str, Any]:
        self.data_dir.mkdir(parents=True, exist_ok=True)
        if not self.path.exists():
            cfg = copy.deepcopy(DEFAULT_CONFIG)
            self._write(cfg)
            return cfg
        try:
            raw = json.loads(self.path.read_text(encoding="utf-8"))
            if not isinstance(raw, dict):
                raise ValueError("配置文件不是 JSON 对象")
            # 只接受已知顶层段，并补全默认值
            base = copy.deepcopy(DEFAULT_CONFIG)
            merged = _deep_merge(base, {k: v for k, v in raw.items() if k in base})
        except Exception:
            backup = self.path.with_suffix(f".broken-{int(time.time())}.json")
            try:
                self.path.replace(backup)
            except OSError:
                pass
            cfg = copy.deepcopy(DEFAULT_CONFIG)
            self._write(cfg)
            return cfg
        # 环境覆盖只影响运行时读取，不改写文件
        return merged

    def _write(self, cfg: dict[str, Any]) -> None:
        self.data_dir.mkdir(parents=True, exist_ok=True)
        tmp = self.path.with_suffix(".json.tmp")
        tmp.write_text(json.dumps(cfg, ensure_ascii=False, indent=2), encoding="utf-8")
        os.replace(tmp, self.path)

    def get(self) -> dict[str, Any]:
        with self._lock:
            return copy.deepcopy(self._config)

    def public(self) -> dict[str, Any]:
        with self._lock:
            return public_config(self._config)

    def apply_patch(self, patch: Any) -> dict[str, Any]:
        if not isinstance(patch, dict):
            raise ConfigError("设置内容必须是 JSON 对象")
        with self._lock:
            cfg = copy.deepcopy(self._config)
            # 顶层 poll_seconds
            if "poll_seconds" in patch:
                cfg["poll_seconds"] = _coerce_int(patch["poll_seconds"], "poll_seconds")
            # AI
            ai_patch = patch.get("ai")
            if ai_patch is not None:
                if not isinstance(ai_patch, dict):
                    raise ConfigError("ai 设置格式不正确")
                ai_patch = dict(ai_patch)
                clear_key = bool(ai_patch.pop("clear_api_key", False))
                key_patch = ai_patch.pop("api_key", None)
                _apply_section(cfg["ai"], ai_patch, "ai")
                if clear_key:
                    cfg["ai"]["api_key"] = ""
                elif isinstance(key_patch, str) and key_patch.strip():
                    key = key_patch.strip()
                    if len(key) > 300:
                        raise ConfigError("DeepSeek API Key 过长")
                    cfg["ai"]["api_key"] = key
                elif key_patch not in (None, ""):
                    raise ConfigError("DeepSeek API Key 格式不正确")
            # Signals
            sig_patch = patch.get("signals")
            if sig_patch is not None:
                if not isinstance(sig_patch, dict):
                    raise ConfigError("signals 设置格式不正确")
                _apply_section(cfg["signals"], sig_patch, "signals")
            # Radar
            radar_patch = patch.get("radar")
            if radar_patch is not None:
                if not isinstance(radar_patch, dict):
                    raise ConfigError("radar 设置格式不正确")
                _apply_section(cfg["radar"], radar_patch, "radar")
            # 自选股资讯
            news_patch = patch.get("news")
            if news_patch is not None:
                if not isinstance(news_patch, dict):
                    raise ConfigError("news 设置格式不正确")
                _apply_section(cfg["news"], news_patch, "news")
            # Notifications
            notif_patch = patch.get("notifications")
            if notif_patch is not None:
                if not isinstance(notif_patch, dict):
                    raise ConfigError("notifications 设置格式不正确")
                for channel, ch_patch in notif_patch.items():
                    if channel not in cfg["notifications"]:
                        continue
                    if not isinstance(ch_patch, dict):
                        raise ConfigError(f"通知渠道 {channel} 格式不正确")
                    target = cfg["notifications"][channel]
                    allowed = NOTIFY_FIELDS.get(channel, set()) | {"enabled"}
                    # 秘密字段
                    for sec, ch_name, field in SECRET_PATHS:
                        if ch_name != channel:
                            continue
                        allowed.add(field)
                        if field in ch_patch:
                            val = ch_patch[field]
                            if val is None or (isinstance(val, str) and not val.strip()):
                                continue  # 留空保持
                            if not isinstance(val, str):
                                raise ConfigError(f"{channel}.{field} 必须是字符串")
                            target[field] = val.strip()
                    for field, val in ch_patch.items():
                        if field not in allowed or field in {f for _, c, f in SECRET_PATHS if c == channel}:
                            continue
                        if field == "enabled":
                            target["enabled"] = _coerce_bool(val, f"notifications.{channel}.enabled")
                        elif field == "port":
                            p = _coerce_int(val, f"notifications.{channel}.port")
                            if not (1 <= p <= 65535):
                                raise ConfigError("邮箱端口必须在 1–65535 之间")
                            target["port"] = p
                        elif field == "ssl":
                            target["ssl"] = _coerce_bool(val, f"notifications.{channel}.ssl")
                        elif field in ("host", "username", "from", "to", "chat_id"):
                            if not isinstance(val, str):
                                raise ConfigError(f"{channel}.{field} 必须是字符串")
                            target[field] = val.strip()[:500]
            _validate(cfg)
            self._write(cfg)
            self._config = cfg
            return copy.deepcopy(cfg)


def _apply_section(target: dict[str, Any], patch: dict[str, Any], prefix: str) -> None:
    for key, value in patch.items():
        path = f"{prefix}.{key}"
        if path not in BOOL_PATHS and path not in INT_RANGES and path not in FLOAT_RANGES and path not in {
            "ai.base_url",
            "ai.model",
        }:
            continue  # 忽略未知字段，保持向前兼容
        if path in BOOL_PATHS:
            target[key] = _coerce_bool(value, path)
        elif path in INT_RANGES:
            num = _coerce_int(value, path)
            lo, hi = INT_RANGES[path]
            if not lo <= num <= hi:
                raise ConfigError(f"{path} 需在 {lo}–{hi} 之间")
            target[key] = num
        elif path in FLOAT_RANGES:
            f = to_float(value)
            if f is None:
                raise ConfigError(f"{path} 必须是数字")
            lo, hi = FLOAT_RANGES[path]
            if not lo <= f <= hi:
                raise ConfigError(f"{path} 需在 {lo}–{hi} 之间")
            target[key] = f
        elif path == "ai.base_url":
            if not isinstance(value, str) or not value.strip():
                raise ConfigError("DeepSeek Base URL 不能为空")
            url = value.strip().rstrip("/")
            if not (url.startswith("http://") or url.startswith("https://")):
                raise ConfigError("DeepSeek Base URL 必须以 http:// 或 https:// 开头")
            if len(url) > 300:
                raise ConfigError("DeepSeek Base URL 过长")
            target[key] = url
        elif path == "ai.model":
            if not isinstance(value, str) or not value.strip():
                raise ConfigError("模型名称不能为空")
            if len(value.strip()) > 80:
                raise ConfigError("模型名称过长")
            target[key] = value.strip()


def _coerce_bool(value: Any, path: str) -> bool:
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)) and value in (0, 1):
        return bool(value)
    raise ConfigError(f"{path} 必须是布尔值")


def _coerce_int(value: Any, path: str) -> int:
    if isinstance(value, bool):
        raise ConfigError(f"{path} 必须是整数")
    f = to_float(value)
    if f is None or abs(f - round(f)) > 1e-9:
        raise ConfigError(f"{path} 必须是整数")
    return int(round(f))


def _validate(cfg: dict[str, Any]) -> None:
    if not 5 <= int(cfg["poll_seconds"]) <= 300:
        raise ConfigError("行情轮询间隔需在 5–300 秒之间")
    sig = cfg["signals"]
    if sig["sell_threshold"] >= 0:
        raise ConfigError("卖出阈值必须为负数")
    if sig["buy_threshold"] <= 0:
        raise ConfigError("买入阈值必须为正数")
    if sig["strong_threshold"] <= sig["buy_threshold"]:
        raise ConfigError("强信号阈值必须大于买入阈值")
    radar = cfg["radar"]
    if radar["scan_limit"] > radar["universe_size"]:
        raise ConfigError("每轮评分数量（scan_limit）不能大于机会池数量（universe_size）")
    if radar["rule_threshold"] < sig["buy_threshold"]:
        raise ConfigError("机会雷达买入阈值不能低于自选股买入阈值")
    ai = cfg["ai"]
    if ai["max_retries"] < 0:
        raise ConfigError("重试次数不能为负")
    for key in ("base_url", "model"):
        if not str(ai.get(key) or "").strip():
            raise ConfigError(f"ai.{key} 不能为空")
