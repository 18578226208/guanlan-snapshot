"""观澜 · 股市观察台 —— 通知发送模块。

只依赖 Python 标准库。``Notifier.send()`` 会向所有已启用的通知渠道发送同一条
通知；单个渠道失败不会影响其它渠道，并且 **永远不会向调用方抛出异常**。

支持的渠道（与 CONTRACT.md 第 5 节一致）::

    windows / wecom / dingtalk / feishu / serverchan / telegram / email

设计要点：

* 每次 ``send`` 都重新调用 ``config_provider()`` 读取最新配置（含明文秘密字段），
  因此修改设置后无需重建 ``Notifier``。
* 所有错误信息都会先脱敏（替换 Webhook / Token / 密码等原文，并兜底遮蔽常见
  的 URL 秘密参数），再截断到约 300 字符，绝不把秘密写进返回值或日志。
* 标题 / 正文按各渠道的字符或字节上限在字符边界安全截断，不会切坏 UTF-8 字符。
* 模块导入时没有任何副作用：不读写文件、不发网络请求、不弹通知。

典型用法::

    notifier = Notifier(config_store.get)
    results = notifier.send("买入时机 · 三花智控", "现价 34.16 …")
    # -> [{"channel": "windows", "ok": True, "error": None}, ...]
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import locale
import logging
import os
import re
import shutil
import smtplib
import socket
import ssl
import subprocess
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
from email.message import EmailMessage
from email.utils import formatdate
from typing import Any, Callable, Iterable, Mapping, NamedTuple, Optional, Sequence
from xml.sax.saxutils import escape as _xml_escape

__all__ = ["Notifier", "CHANNEL_ORDER", "build_toast_xml", "build_toast_script"]

logger = logging.getLogger(__name__)

VERSION = "1.0.0"
USER_AGENT = f"GuanlanStockWatch/{VERSION}"
DEFAULT_TITLE = "观澜 · 股市观察台"

IS_WINDOWS = os.name == "nt"

# 渠道发送顺序（与 CONTRACT.md 的 PublicConfig.notifications 字段顺序一致）
CHANNEL_ORDER: tuple[str, ...] = (
    "windows",
    "wecom",
    "dingtalk",
    "feishu",
    "serverchan",
    "telegram",
    "email",
)

# ---- Windows Toast 常量 ---------------------------------------------------

# 已在目标机器上验证可用的 AppUserModelID（借用 Windows PowerShell 的注册项）。
TOAST_APP_ID = (
    r"{1AC14E77-02E7-4E5D-B744-2EB1AE5198B7}\WindowsPowerShell\v1.0\powershell.exe"
)
TOAST_TITLE_MAX_CHARS = 64
TOAST_BODY_MAX_CHARS = 180
TOAST_TIMEOUT_SECONDS = 15

# ---- 各渠道长度限制 -------------------------------------------------------

WECOM_MAX_BYTES = 2048  # 企业微信 text.content 上限 2048 字节
DINGTALK_MAX_BYTES = 20000  # 钉钉 text.content 上限 20000 字节
FEISHU_MAX_BYTES = 20000  # 飞书 text 文本消息（保守取 20000 字节）
SERVERCHAN_TITLE_MAX_CHARS = 32  # Server酱 title 上限约 32 字
SERVERCHAN_DESP_MAX_BYTES = 28000  # Server酱 desp 上限约 32KB，保守取 28000 字节
TELEGRAM_MAX_CHARS = 4096  # Telegram sendMessage.text 上限 4096 字符
EMAIL_SUBJECT_MAX_CHARS = 200

# 合并标题与正文时，先单独限制标题，避免超长标题把正文全部挤掉
TITLE_MAX_CHARS_IN_MESSAGE = 120

# ---- HTTP / 邮件超时与错误信息限制 ---------------------------------------

HTTP_TIMEOUT_SECONDS = 15.0
HTTP_ERROR_MAX_CHARS = 300
HTTP_MAX_RESPONSE_BYTES = 65536
EMAIL_TIMEOUT_SECONDS = 15

# 允许测试注入的 API 基地址（生产环境使用官方地址）
SERVERCHAN_API_BASE = "https://sctapi.ftqq.com"
TELEGRAM_API_BASE = "https://api.telegram.org"

_JSON_HEADERS = {"Content-Type": "application/json; charset=utf-8"}
_FORM_HEADERS = {"Content-Type": "application/x-www-form-urlencoded; charset=utf-8"}

# 配置里存放秘密的字段：(渠道, 字段名)
_SECRET_FIELDS: dict[str, tuple[str, ...]] = {
    "wecom": ("webhook",),
    "dingtalk": ("webhook", "secret"),
    "feishu": ("webhook",),
    "serverchan": ("sendkey",),
    "telegram": ("bot_token",),
    "email": ("password",),
}

# 不依赖配置的兜底脱敏规则：即使秘密原文被截断/变形，也能遮住常见 URL 秘密。
_GENERIC_REDACTIONS: tuple[tuple[re.Pattern[str], str], ...] = (
    # ?key=... / ?access_token=... / ?sign=... / ?secret=... 等查询参数
    (
        re.compile(
            r"(?i)([?&](?:key|token|access_token|sendkey|secret|sign|password)=)[^&\s\"'<>]+"
        ),
        r"\1***",
    ),
    # Telegram: /bot<token>/sendMessage
    (re.compile(r"(?i)(/bot)\d+:[A-Za-z0-9_-]+"), r"\1***"),
    # 飞书：/open-apis/bot/v2/hook/<token>
    (re.compile(r"(?i)(open-apis/bot/v2/hook/)[^?\s\"'<>]+"), r"\1***"),
    # Server酱：https://sctapi.ftqq.com/<sendkey>.send
    (re.compile(r"(?i)(sctapi\.ftqq\.com/)[^?\s\"'<>/]+\.send"), r"\1***.send"),
)

# XML 1.0 不允许的控制字符（保留 \t \n \r）
_XML_INVALID_CHARS_RE = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f\x7f]")

_TOAST_SCRIPT_TEMPLATE = """$ErrorActionPreference = 'Stop'
try {
    [Windows.UI.Notifications.ToastNotificationManager, Windows.UI.Notifications, ContentType = WindowsRuntime] | Out-Null
    [Windows.Data.Xml.Dom.XmlDocument, Windows.Data.Xml.Dom.XmlDocument, ContentType = WindowsRuntime] | Out-Null
    $xmlText = [System.Text.Encoding]::UTF8.GetString([System.Convert]::FromBase64String('__XML_B64__'))
    $appId = [System.Text.Encoding]::UTF8.GetString([System.Convert]::FromBase64String('__APP_B64__'))
    $xml = New-Object Windows.Data.Xml.Dom.XmlDocument
    $xml.LoadXml($xmlText)
    $toast = New-Object Windows.UI.Notifications.ToastNotification $xml
    $notifier = [Windows.UI.Notifications.ToastNotificationManager]::CreateToastNotifier($appId)
    $notifier.Show($toast)
    exit 0
} catch {
    $message = $_.Exception.Message
    if (-not $message) { $message = 'Unknown error' }
    [Console]::Error.WriteLine($message)
    exit 1
}
"""


class _HttpResult(NamedTuple):
    """HTTP POST 的结果；``ok`` 仅表示传输层成功（HTTP 2xx）。"""

    ok: bool
    status: int
    body: bytes
    error: Optional[str]


# ===========================================================================
# 通用小工具：类型转换 / 截断 / 脱敏
# ===========================================================================


def _as_bool(value: Any) -> bool:
    """宽松地把配置值转成布尔（配置里通常是真正的 bool）。"""
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        return value != 0
    if isinstance(value, str):
        return value.strip().lower() in ("1", "true", "yes", "on")
    return False


def _as_str(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, str):
        return value
    return str(value)


def _single_line(text: str) -> str:
    return re.sub(r"\s+", " ", text).strip()


def _truncate_chars(text: str, max_chars: int, ellipsis: str = "…") -> str:
    """按字符数截断，超长时追加省略号（总长度不超过 ``max_chars``）。"""
    if max_chars <= 0:
        return ""
    if len(text) <= max_chars:
        return text
    if len(ellipsis) >= max_chars:
        return text[:max_chars]
    return text[: max_chars - len(ellipsis)].rstrip() + ellipsis


def _truncate_utf8_bytes(text: str, max_bytes: int, ellipsis: str = "…") -> str:
    """按 UTF-8 字节数截断，只在完整字符边界处截断，超长时追加省略号。

    保证返回值编码后的 UTF-8 字节数 ≤ ``max_bytes``，不会出现半个汉字。
    """
    if max_bytes <= 0:
        return ""
    if len(text.encode("utf-8", errors="ignore")) <= max_bytes:
        return text
    suffix = ellipsis if len(ellipsis.encode("utf-8")) < max_bytes else ""
    budget = max_bytes - len(suffix.encode("utf-8"))
    kept: list[str] = []
    used = 0
    for char in text:
        size = len(char.encode("utf-8", errors="ignore"))
        if size == 0:  # 孤立代理项等无法编码的字符直接跳过
            continue
        if used + size > budget:
            break
        kept.append(char)
        used += size
    return "".join(kept).rstrip() + suffix


def _compose_message(title: str, body: str) -> str:
    """纯文本渠道的标题 + 正文。"""
    heading = title.strip()
    text = body.strip()
    if heading and text:
        return f"{heading}\n{text}"
    return heading or text


def _compose_limited(
    title: str,
    body: str,
    max_bytes: int,
    title_max_chars: int = TITLE_MAX_CHARS_IN_MESSAGE,
) -> str:
    """合并标题与正文，并保证结果不超过 UTF-8 字节上限。"""
    heading = _truncate_chars(title.strip(), title_max_chars)
    text = body.strip()
    combined = f"{heading}\n{text}" if heading and text else (heading or text)
    return _truncate_utf8_bytes(combined, max_bytes)


def _compose_limited_chars(
    title: str,
    body: str,
    max_chars: int,
    title_max_chars: int = TITLE_MAX_CHARS_IN_MESSAGE,
) -> str:
    """合并标题与正文，并保证结果不超过字符数上限。"""
    heading = _truncate_chars(title.strip(), title_max_chars)
    text = body.strip()
    combined = f"{heading}\n{text}" if heading and text else (heading or text)
    return _truncate_chars(combined, max_chars)


def _redact(text: str, secrets: Iterable[str] = ()) -> str:
    """把已知秘密原文（及其 URL 编码形式）和常见 URL 秘密参数替换成 ``***``。"""
    if not text:
        return ""
    result = str(text)
    cleaned = sorted({str(s) for s in secrets if s}, key=len, reverse=True)
    for secret in cleaned:
        result = result.replace(secret, "***")
        encoded = urllib.parse.quote(secret, safe="")
        if encoded != secret:
            result = result.replace(encoded, "***")
        plus = urllib.parse.quote_plus(secret, safe="")
        if plus not in (secret, encoded):
            result = result.replace(plus, "***")
    for pattern, replacement in _GENERIC_REDACTIONS:
        result = pattern.sub(replacement, result)
    return result


def _truncate_error(text: Any, limit: int = HTTP_ERROR_MAX_CHARS) -> str:
    """把错误信息压成单行并截断到 ``limit`` 字符。调用前应先脱敏。"""
    flat = re.sub(r"\s+", " ", _as_str(text)).strip()
    if len(flat) <= limit:
        return flat
    if limit <= 1:
        return flat[:limit]
    return flat[: limit - 1].rstrip() + "…"


def _safe_text(text: Any, secrets: Sequence[str] = (), limit: int = HTTP_ERROR_MAX_CHARS) -> str:
    """先脱敏、再截断，避免截断后残留秘密片段。"""
    return _truncate_error(_redact(_as_str(text), secrets), limit)


def _is_zero_code(value: Any) -> bool:
    """判断接口返回的 code / errcode / StatusCode 是否为 0（兼容数字 0 与 "0"）。"""
    if isinstance(value, bool):
        return False
    return value == 0 or value == "0"


# ===========================================================================
# HTTP 请求
# ===========================================================================


def _validate_http_url(url: str) -> Optional[str]:
    if not url:
        return "地址未配置"
    try:
        parsed = urllib.parse.urlsplit(url)
    except ValueError:
        return "地址格式无效"
    if parsed.scheme.lower() not in ("http", "https") or not parsed.netloc:
        return "地址必须以 http:// 或 https:// 开头"
    return None


def _decode_body(data: bytes) -> str:
    try:
        return data.decode("utf-8-sig")
    except UnicodeDecodeError:
        return data.decode("utf-8", errors="replace")


def _parse_json_object(data: bytes) -> Optional[dict[str, Any]]:
    """宽容地解析 JSON 对象；空响应、数组、非 JSON 一律返回 None。"""
    text = _decode_body(data).strip()
    if not text:
        return None
    try:
        parsed = json.loads(text)
    except Exception:
        return None
    return parsed if isinstance(parsed, dict) else None


def _response_detail(data: bytes, secrets: Sequence[str] = (), limit: int = 200) -> str:
    """把响应体压成用于错误提示的短文本（先脱敏再截断）。"""
    text = re.sub(r"\s+", " ", _decode_body(data)).strip()
    return _safe_text(text, secrets, limit)


def _http_post(
    url: str,
    *,
    body: bytes,
    headers: Mapping[str, str],
    timeout: float = HTTP_TIMEOUT_SECONDS,
    secrets: Sequence[str] = (),
) -> _HttpResult:
    """向 ``url`` 发送 POST 请求；所有异常都转换成 ``_HttpResult``，不抛出。"""
    invalid = _validate_http_url(url)
    if invalid:
        return _HttpResult(False, 0, b"", _safe_text(invalid, secrets))

    request_headers = {
        "User-Agent": USER_AGENT,
        "Accept": "application/json, text/plain, */*",
    }
    request_headers.update(headers)

    try:
        request = urllib.request.Request(
            url, data=body, headers=request_headers, method="POST"
        )
        with urllib.request.urlopen(request, timeout=timeout) as response:
            status = int(getattr(response, "status", None) or response.getcode() or 0)
            try:
                raw = response.read(HTTP_MAX_RESPONSE_BYTES)
            except Exception:
                raw = b""
    except urllib.error.HTTPError as exc:
        detail = ""
        try:
            detail = _response_detail(exc.read(HTTP_MAX_RESPONSE_BYTES), secrets)
        except Exception:
            detail = ""
        message = f"HTTP {exc.code}"
        if detail:
            message += f"：{detail}"
        return _HttpResult(False, int(exc.code or 0), b"", _safe_text(message, secrets))
    except urllib.error.URLError as exc:
        reason = getattr(exc, "reason", None)
        return _HttpResult(
            False, 0, b"", _safe_text(f"网络连接失败：{reason if reason else exc}", secrets)
        )
    except TimeoutError:
        return _HttpResult(False, 0, b"", "请求超时")
    except Exception as exc:  # noqa: BLE001 - 通知渠道永不向外抛异常
        return _HttpResult(
            False, 0, b"", _safe_text(f"请求异常：{type(exc).__name__}: {exc}", secrets)
        )

    if 200 <= status < 300:
        return _HttpResult(True, status, raw, None)

    detail = _response_detail(raw, secrets)
    message = f"HTTP {status}"
    if detail:
        message += f"：{detail}"
    return _HttpResult(False, status, raw, _safe_text(message, secrets))


def _json_post(
    url: str,
    payload: Mapping[str, Any],
    *,
    timeout: float = HTTP_TIMEOUT_SECONDS,
    secrets: Sequence[str] = (),
) -> _HttpResult:
    try:
        body = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    except Exception as exc:  # noqa: BLE001
        return _HttpResult(False, 0, b"", _safe_text(f"构造请求失败：{exc}", secrets))
    return _http_post(
        url, body=body, headers=_JSON_HEADERS, timeout=timeout, secrets=secrets
    )


def _form_post(
    url: str,
    fields: Mapping[str, str],
    *,
    timeout: float = HTTP_TIMEOUT_SECONDS,
    secrets: Sequence[str] = (),
) -> _HttpResult:
    try:
        body = urllib.parse.urlencode(
            {key: _as_str(value) for key, value in fields.items()}
        ).encode("utf-8")
    except Exception as exc:  # noqa: BLE001
        return _HttpResult(False, 0, b"", _safe_text(f"构造请求失败：{exc}", secrets))
    return _http_post(
        url, body=body, headers=_FORM_HEADERS, timeout=timeout, secrets=secrets
    )


# ===========================================================================
# Windows Toast：XML / PowerShell 脚本生成与发送
# ===========================================================================


def _clean_toast_text(text: Any, max_chars: int) -> str:
    value = _as_str(text)
    value = value.replace("\r\n", "\n").replace("\r", "\n").replace("\t", " ")
    value = _XML_INVALID_CHARS_RE.sub("", value)
    value = re.sub(r"\n{3,}", "\n\n", value).strip()
    return _truncate_chars(value, max_chars)


def _xml_text(text: str) -> str:
    """转义 XML 文本节点（含引号），保证 toast XML 结构不被标题/正文破坏。"""
    return _xml_escape(text, {'"': "&quot;", "'": "&apos;"})


def build_toast_xml(title: str, body: str) -> str:
    """构造 WinRT Toast 的 XML（标题 + 正文均已截断与严格转义）。"""
    heading = _clean_toast_text(title, TOAST_TITLE_MAX_CHARS) or DEFAULT_TITLE
    text = _clean_toast_text(body, TOAST_BODY_MAX_CHARS)
    parts = [
        '<?xml version="1.0" encoding="utf-8"?>',
        '<toast duration="long">',
        "<visual>",
        '<binding template="ToastGeneric">',
        f"<text>{_xml_text(heading)}</text>",
    ]
    if text:
        parts.append(f"<text>{_xml_text(text)}</text>")
    parts.extend(["</binding>", "</visual>", "</toast>"])
    return "".join(parts)


def build_toast_script(title: str, body: str, app_id: str = TOAST_APP_ID) -> str:
    """生成发送 Windows Toast 的 PowerShell 脚本。

    标题、正文与 AppId 都以 Base64(UTF-8) 嵌入，脚本本身只含 ASCII 字符，
    因此无论系统代码页如何都不会出现中文乱码或引号注入问题；脚本文件仍
    以 UTF-8 with BOM 写出，以兼容 Windows PowerShell 5.1。
    """
    xml_bytes = build_toast_xml(title, body).encode("utf-8")
    xml_b64 = base64.b64encode(xml_bytes).decode("ascii")
    app_b64 = base64.b64encode(_as_str(app_id).encode("utf-8")).decode("ascii")
    return _TOAST_SCRIPT_TEMPLATE.replace("__XML_B64__", xml_b64).replace(
        "__APP_B64__", app_b64
    )


def _find_powershell() -> str:
    found = shutil.which("powershell.exe")
    if found:
        return found
    system_root = os.environ.get("SystemRoot") or os.environ.get("WINDIR") or r"C:\Windows"
    candidate = os.path.join(
        system_root, "System32", "WindowsPowerShell", "v1.0", "powershell.exe"
    )
    if os.path.isfile(candidate):
        return candidate
    return "powershell.exe"


def _decode_process_output(data: Optional[bytes]) -> str:
    """解码 PowerShell 子进程输出（优先 UTF-8，其次系统代码页）。"""
    if not data:
        return ""
    encodings: list[str] = ["utf-8-sig"]
    try:
        preferred = locale.getpreferredencoding(False)
    except Exception:  # noqa: BLE001
        preferred = ""
    if preferred:
        encodings.append(preferred)
    encodings.append("mbcs")
    for encoding in encodings:
        try:
            return data.decode(encoding)
        except (UnicodeDecodeError, LookupError):
            continue
    return data.decode("utf-8", errors="replace")


# ===========================================================================
# 邮件辅助
# ===========================================================================


def _parse_recipients(value: Any) -> list[str]:
    """解析收件人：支持逗号/分号分隔字符串或列表，去空白、去重、保序。"""
    if isinstance(value, (list, tuple, set)):
        raw = ",".join(_as_str(item) for item in value)
    else:
        raw = _as_str(value)
    recipients: list[str] = []
    seen: set[str] = set()
    for part in re.split(r"[,;，；\r\n]+", raw):
        address = part.strip()
        if address and address not in seen:
            seen.add(address)
            recipients.append(address)
    return recipients


def _smtp_error_text(exc: BaseException) -> str:
    code = getattr(exc, "smtp_code", None)
    error = getattr(exc, "smtp_error", None)
    if code is not None and error:
        if isinstance(error, bytes):
            error_text = error.decode("utf-8", errors="replace")
        else:
            error_text = _as_str(error)
        return f"{code} {error_text}"
    return _as_str(exc)


# ===========================================================================
# Notifier
# ===========================================================================


class Notifier:
    """向所有已启用的通知渠道发送消息。

    :param config_provider: 无参可调用对象，返回当前生效的完整配置 dict
        （含明文秘密字段，结构见 CONTRACT.md 第 3.7 / 5 节）。每次 ``send`` 都会
        重新调用它。
    :param serverchan_api_base: 仅用于测试注入的 Server酱 API 基地址。
    :param telegram_api_base: 仅用于测试注入的 Telegram Bot API 基地址。
    """

    def __init__(
        self,
        config_provider: Callable[[], Any],
        *,
        serverchan_api_base: str = SERVERCHAN_API_BASE,
        telegram_api_base: str = TELEGRAM_API_BASE,
    ) -> None:
        self._config_provider = config_provider
        self._serverchan_api_base = (
            _as_str(serverchan_api_base) or SERVERCHAN_API_BASE
        ).rstrip("/")
        self._telegram_api_base = (
            _as_str(telegram_api_base) or TELEGRAM_API_BASE
        ).rstrip("/")

    # -- 对外接口 ----------------------------------------------------------

    def send(self, title: str, body: str, meta: Optional[dict] = None) -> list[dict]:
        """向所有启用渠道发送通知，永不抛异常。

        返回 ``[{"channel": str, "ok": bool, "error": str | None}, ...]``；
        未启用的渠道不会出现在结果中。``meta`` 预留给调用方（当前未使用）。
        """
        try:
            return self._send(title, body, meta)
        except Exception as exc:  # noqa: BLE001 - 最后一道保险
            logger.warning("通知发送出现未预期异常：%s", type(exc).__name__)
            return []

    def _send(self, title: Any, body: Any, meta: Any) -> list[dict]:
        del meta  # 预留参数，当前无额外元数据需求
        try:
            title_text = _as_str(title)
        except Exception:  # noqa: BLE001
            title_text = ""
        try:
            body_text = _as_str(body)
        except Exception:  # noqa: BLE001
            body_text = ""

        try:
            config = self._config_provider()
        except Exception as exc:  # noqa: BLE001 - 读取配置失败也不抛
            logger.warning("读取通知配置失败：%s", type(exc).__name__)
            return []

        try:
            notifications = self._notifications_from_config(config)
        except Exception:  # noqa: BLE001
            notifications = {}
        secrets = self._collect_secrets(notifications)

        results: list[dict] = []
        for channel in CHANNEL_ORDER:
            try:
                raw_cfg = notifications.get(channel)
                if not isinstance(raw_cfg, Mapping) or not _as_bool(
                    raw_cfg.get("enabled")
                ):
                    continue
                handler = getattr(self, f"_send_{channel}", None)
                if handler is None:
                    continue
                ok, error = handler(dict(raw_cfg), title_text, body_text, secrets)
                if ok:
                    results.append({"channel": channel, "ok": True, "error": None})
                else:
                    results.append(
                        {
                            "channel": channel,
                            "ok": False,
                            "error": _safe_text(error or "发送失败", secrets),
                        }
                    )
            except Exception as exc:  # noqa: BLE001 - 单渠道失败不影响其它渠道
                message = _safe_text(
                    f"{channel} 通知发送异常：{type(exc).__name__}: {exc}", secrets
                )
                logger.warning("通知渠道 %s 发送异常：%s", channel, message)
                results.append({"channel": channel, "ok": False, "error": message})
        return results

    # -- 配置工具 ----------------------------------------------------------

    @staticmethod
    def _notifications_from_config(config: Any) -> dict[str, Any]:
        if not isinstance(config, Mapping):
            return {}
        section = config.get("notifications")
        if not isinstance(section, Mapping):
            return {}
        return dict(section)

    @staticmethod
    def _collect_secrets(notifications: Mapping[str, Any]) -> list[str]:
        """收集当前配置中所有秘密字段原文及其 URL 变体（长串优先）。

        除整段 Webhook URL 外，还会拆出其中的查询参数值（如 ``key`` /
        ``access_token``）和飞书 Webhook 路径里的 token，这样即使接口在错误
        响应里回显了单独的 token，也能被完整脱敏。
        """
        found: list[str] = []

        def add(value: str) -> None:
            if not value:
                return
            found.append(value)
            encoded = urllib.parse.quote(value, safe="")
            if encoded != value:
                found.append(encoded)
            plus = urllib.parse.quote_plus(value, safe="")
            if plus not in (value, encoded):
                found.append(plus)

        for channel, fields in _SECRET_FIELDS.items():
            cfg = notifications.get(channel)
            if not isinstance(cfg, Mapping):
                continue
            for field in fields:
                raw = _as_str(cfg.get(field)).strip()
                if not raw:
                    continue
                add(raw)
                if channel in ("wecom", "dingtalk", "feishu"):
                    # Webhook 中的 key / access_token 以及路径上的 token
                    try:
                        parsed = urllib.parse.urlsplit(raw)
                    except ValueError:
                        continue
                    for values in urllib.parse.parse_qs(
                        parsed.query, keep_blank_values=False
                    ).values():
                        for value in values:
                            if len(value) >= 6:
                                add(value)
                    # 飞书等 Webhook 的 token 位于路径最后一段（如 /open-apis/bot/v2/hook/<token>）
                    segments = [segment for segment in parsed.path.split("/") if segment]
                    if segments and len(segments[-1]) >= 12:
                        add(segments[-1])
        return sorted({item for item in found if item}, key=len, reverse=True)

    # -- 渠道：Windows 桌面通知 -------------------------------------------

    def _send_windows(
        self, cfg: dict[str, Any], title: str, body: str, secrets: Sequence[str]
    ) -> tuple[bool, Optional[str]]:
        if not IS_WINDOWS:
            return False, "仅支持 Windows"
        script_path: Optional[str] = None
        try:
            script = build_toast_script(title, body)
            fd, script_path = tempfile.mkstemp(
                prefix="stockwatch_toast_", suffix=".ps1"
            )
            try:
                # UTF-8 with BOM + CRLF：兼容 Windows PowerShell 5.1
                with os.fdopen(fd, "w", encoding="utf-8-sig", newline="\r\n") as handle:
                    handle.write(script)
            except Exception:
                try:
                    os.close(fd)
                except OSError:
                    pass
                raise
            completion = subprocess.run(
                [
                    _find_powershell(),
                    "-NoProfile",
                    "-NonInteractive",
                    "-ExecutionPolicy",
                    "Bypass",
                    "-File",
                    script_path,
                ],
                creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
                timeout=TOAST_TIMEOUT_SECONDS,
                capture_output=True,
                check=False,
            )
        except subprocess.TimeoutExpired:
            return False, f"Windows 通知发送超时（{TOAST_TIMEOUT_SECONDS} 秒）"
        except FileNotFoundError:
            return False, "未找到 powershell.exe，无法发送 Windows 通知"
        except Exception as exc:  # noqa: BLE001
            return False, _safe_text(
                f"Windows 通知发送失败：{type(exc).__name__}: {exc}", secrets
            )
        finally:
            if script_path:
                try:
                    os.unlink(script_path)
                except OSError:
                    pass

        if completion.returncode == 0:
            return True, None
        detail = _decode_process_output(completion.stderr) or _decode_process_output(
            completion.stdout
        )
        detail = _safe_text(detail, secrets, 200)
        if detail:
            return False, f"Windows 通知脚本执行失败（退出码 {completion.returncode}）：{detail}"
        return False, f"Windows 通知脚本执行失败（退出码 {completion.returncode}）"

    # -- 渠道：企业微信 ----------------------------------------------------

    def _send_wecom(
        self, cfg: dict[str, Any], title: str, body: str, secrets: Sequence[str]
    ) -> tuple[bool, Optional[str]]:
        webhook = _as_str(cfg.get("webhook")).strip()
        if not webhook:
            return False, "企业微信 Webhook 未配置"
        content = _compose_limited(title, body, WECOM_MAX_BYTES)
        result = _json_post(
            webhook,
            {"msgtype": "text", "text": {"content": content}},
            secrets=secrets,
        )
        if not result.ok:
            return False, f"企业微信请求失败：{result.error}"
        data = _parse_json_object(result.body)
        if data is None:
            return False, f"企业微信返回无法解析：{_response_detail(result.body, secrets)}"
        if not _is_zero_code(data.get("errcode")):
            errcode = _as_str(data.get("errcode")) or "未知"
            errmsg = _as_str(data.get("errmsg"))
            return False, _safe_text(
                f"企业微信返回错误 errcode={errcode}：{errmsg}", secrets
            )
        return True, None

    # -- 渠道：钉钉（可选加签） -------------------------------------------

    def _send_dingtalk(
        self, cfg: dict[str, Any], title: str, body: str, secrets: Sequence[str]
    ) -> tuple[bool, Optional[str]]:
        webhook = _as_str(cfg.get("webhook")).strip()
        if not webhook:
            return False, "钉钉 Webhook 未配置"
        secret = _as_str(cfg.get("secret")).strip()
        url = webhook
        if secret:
            timestamp = str(int(time.time() * 1000))
            string_to_sign = f"{timestamp}\n{secret}"
            digest = hmac.new(
                secret.encode("utf-8"),
                string_to_sign.encode("utf-8"),
                hashlib.sha256,
            ).digest()
            sign = urllib.parse.quote_plus(base64.b64encode(digest).decode("ascii"))
            separator = "&" if "?" in webhook else "?"
            url = f"{webhook}{separator}timestamp={timestamp}&sign={sign}"
        content = _compose_limited(title, body, DINGTALK_MAX_BYTES)
        result = _json_post(
            url,
            {"msgtype": "text", "text": {"content": content}},
            secrets=secrets,
        )
        if not result.ok:
            return False, f"钉钉请求失败：{result.error}"
        data = _parse_json_object(result.body)
        if data is None:
            return False, f"钉钉返回无法解析：{_response_detail(result.body, secrets)}"
        if not _is_zero_code(data.get("errcode")):
            errcode = _as_str(data.get("errcode")) or "未知"
            errmsg = _as_str(data.get("errmsg"))
            return False, _safe_text(f"钉钉返回错误 errcode={errcode}：{errmsg}", secrets)
        return True, None

    # -- 渠道：飞书 --------------------------------------------------------

    def _send_feishu(
        self, cfg: dict[str, Any], title: str, body: str, secrets: Sequence[str]
    ) -> tuple[bool, Optional[str]]:
        webhook = _as_str(cfg.get("webhook")).strip()
        if not webhook:
            return False, "飞书 Webhook 未配置"
        content = _compose_limited(title, body, FEISHU_MAX_BYTES)
        result = _json_post(
            webhook,
            {"msg_type": "text", "content": {"text": content}},
            secrets=secrets,
        )
        if not result.ok:
            return False, f"飞书请求失败：{result.error}"
        data = _parse_json_object(result.body)
        if data is None:
            return False, f"飞书返回无法解析：{_response_detail(result.body, secrets)}"
        code = data.get("code")
        if code is None:
            code = data.get("StatusCode")
        if not _is_zero_code(code):
            message = _as_str(data.get("msg") or data.get("StatusMessage"))
            return False, _safe_text(
                f"飞书返回错误 code={_as_str(code) if code is not None else '未知'}：{message}",
                secrets,
            )
        return True, None

    # -- 渠道：Server酱 ----------------------------------------------------

    def _send_serverchan(
        self, cfg: dict[str, Any], title: str, body: str, secrets: Sequence[str]
    ) -> tuple[bool, Optional[str]]:
        sendkey = _as_str(cfg.get("sendkey")).strip()
        if not sendkey:
            return False, "Server酱 SendKey 未配置"
        url = f"{self._serverchan_api_base}/{urllib.parse.quote(sendkey, safe='')}.send"
        short_title = _truncate_chars(
            _single_line(title), SERVERCHAN_TITLE_MAX_CHARS
        ) or DEFAULT_TITLE
        heading = title.strip()
        text = body.strip()
        if heading and text:
            desp = f"## {heading}\n\n{text}"
        else:
            desp = heading or text
        desp = _truncate_utf8_bytes(desp, SERVERCHAN_DESP_MAX_BYTES)
        result = _form_post(
            url, {"title": short_title, "desp": desp}, secrets=secrets
        )
        if not result.ok:
            return False, f"Server酱请求失败：{result.error}"
        data = _parse_json_object(result.body)
        if data is None:
            return False, f"Server酱返回无法解析：{_response_detail(result.body, secrets)}"
        if not _is_zero_code(data.get("code")):
            code = _as_str(data.get("code")) or "未知"
            message = _as_str(data.get("message") or data.get("msg"))
            return False, _safe_text(
                f"Server酱返回错误 code={code}：{message}", secrets
            )
        return True, None

    # -- 渠道：Telegram ----------------------------------------------------

    def _send_telegram(
        self, cfg: dict[str, Any], title: str, body: str, secrets: Sequence[str]
    ) -> tuple[bool, Optional[str]]:
        token = _as_str(cfg.get("bot_token")).strip()
        chat_id = _as_str(cfg.get("chat_id")).strip()
        if not token:
            return False, "Telegram Bot Token 未配置"
        if not chat_id:
            return False, "Telegram Chat ID 未配置"
        url = f"{self._telegram_api_base}/bot{token}/sendMessage"
        text = _compose_limited_chars(title, body, TELEGRAM_MAX_CHARS)
        result = _json_post(
            url,
            {
                "chat_id": chat_id,
                "text": text,
                "disable_web_page_preview": True,
            },
            secrets=secrets,
        )
        if not result.ok:
            return False, f"Telegram 请求失败：{result.error}"
        data = _parse_json_object(result.body)
        if data is None:
            return False, f"Telegram 返回无法解析：{_response_detail(result.body, secrets)}"
        if data.get("ok") is True:
            return True, None
        description = _as_str(data.get("description")).strip()
        if not description:
            description = _response_detail(result.body, secrets)
        return False, _safe_text(
            f"Telegram 返回错误：{description or '未知错误'}", secrets
        )

    # -- 渠道：SMTP 邮件 ---------------------------------------------------

    def _send_email(
        self, cfg: dict[str, Any], title: str, body: str, secrets: Sequence[str]
    ) -> tuple[bool, Optional[str]]:
        host = _as_str(cfg.get("host")).strip()
        if not host:
            return False, "邮件 SMTP 服务器未配置"
        use_ssl = _as_bool(cfg.get("ssl", True))
        port_raw = cfg.get("port")
        default_port = 465 if use_ssl else 587
        port_text = _as_str(port_raw).strip()
        try:
            port = int(port_text) if port_text else default_port
        except (TypeError, ValueError):
            port = default_port
        if not 1 <= port <= 65535:
            return False, f"邮件端口无效：{port_text}"

        username = _as_str(cfg.get("username")).strip()
        password = _as_str(cfg.get("password"))
        from_addr = _as_str(cfg.get("from")).strip() or username
        recipients = _parse_recipients(cfg.get("to"))
        if not recipients:
            return False, "邮件收件人未配置"
        if not any("@" in address for address in recipients):
            return False, "邮件收件人格式无效"
        if not from_addr:
            return False, "邮件发件人未配置"

        heading = title.strip()
        text = body.strip()
        subject = _truncate_chars(
            _single_line(heading) or DEFAULT_TITLE, EMAIL_SUBJECT_MAX_CHARS
        )
        content = f"{heading}\n\n{text}" if heading and text else (heading or text)

        message = EmailMessage()
        message["Subject"] = subject
        message["From"] = from_addr
        message["To"] = ", ".join(recipients)
        message["Date"] = formatdate(localtime=True)
        message.set_content(
            content or subject, subtype="plain", charset="utf-8", cte="quoted-printable"
        )

        server: Any = None
        delivered = False
        try:
            context = ssl.create_default_context()
            if use_ssl:
                server = smtplib.SMTP_SSL(
                    host,
                    port,
                    timeout=EMAIL_TIMEOUT_SECONDS,
                    context=context,
                )
            else:
                server = smtplib.SMTP(host, port, timeout=EMAIL_TIMEOUT_SECONDS)
                try:
                    server.ehlo()
                except Exception:  # noqa: BLE001 - EHLO 失败不致命，继续尝试
                    pass
                has_starttls = False
                try:
                    has_starttls = bool(server.has_extn("starttls"))
                except Exception:  # noqa: BLE001
                    has_starttls = False
                if has_starttls:
                    server.starttls(context=context)
                    try:
                        server.ehlo()
                    except Exception:  # noqa: BLE001
                        pass
            if username:
                server.login(username, password)
            server.send_message(message)
            delivered = True
            return True, None
        except smtplib.SMTPAuthenticationError as exc:
            return False, _safe_text(
                f"邮件登录失败：{_smtp_error_text(exc)}", secrets
            )
        except smtplib.SMTPException as exc:
            return False, _safe_text(
                f"邮件发送失败：{type(exc).__name__}: {_smtp_error_text(exc)}", secrets
            )
        except (TimeoutError, socket.timeout):
            return False, f"邮件发送超时（{EMAIL_TIMEOUT_SECONDS} 秒）"
        except OSError as exc:
            return False, _safe_text(f"邮件连接失败：{exc}", secrets)
        except Exception as exc:  # noqa: BLE001
            return False, _safe_text(
                f"邮件发送异常：{type(exc).__name__}: {exc}", secrets
            )
        finally:
            if server is not None:
                try:
                    if delivered:
                        server.quit()
                    else:
                        close = getattr(server, "close", None)
                        if close is not None:
                            close()
                        else:
                            server.quit()
                except Exception:  # noqa: BLE001 - 关闭连接失败不影响结果
                    pass
