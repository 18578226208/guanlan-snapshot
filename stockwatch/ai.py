"""DeepSeek Chat Completions 客户端（OpenAI 兼容，仅标准库）。"""

from __future__ import annotations

import json
import logging
import re
import time
import urllib.error
import urllib.request
from typing import Any

from .config import effective_api_key, effective_base_url
from .util import compact_error, redact_secrets, truncate_text

logger = logging.getLogger("stockwatch.ai")


class DeepSeekError(RuntimeError):
    """调用 DeepSeek 失败时的中文可读错误。"""

    def __init__(self, message: str, status: int | None = None, retryable: bool = False):
        super().__init__(message)
        self.status = status
        self.retryable = retryable


def estimate_cost(usage: dict[str, Any], config: dict[str, Any]) -> float:
    ai = config.get("ai") or {}
    prompt = float(usage.get("prompt_tokens") or 0)
    completion = float(usage.get("completion_tokens") or 0)
    price_in = float(ai.get("price_input_per_million") or 0.0)
    price_out = float(ai.get("price_output_per_million") or 0.0)
    return round(prompt / 1_000_000 * price_in + completion / 1_000_000 * price_out, 6)


def _chat_url(base_url: str) -> str:
    base = base_url.strip().rstrip("/")
    if base.endswith("/chat/completions"):
        return base
    return base + "/chat/completions"


def _extract_json(content: str) -> Any:
    text = str(content or "").strip()
    if not text:
        raise DeepSeekError("AI 返回内容为空")
    candidates = [text]
    fenced = re.sub(r"^```(?:json)?\s*|\s*```$", "", text, flags=re.IGNORECASE | re.DOTALL).strip()
    if fenced != text:
        candidates.append(fenced)
    first, last = text.find("{"), text.rfind("}")
    if first != -1 and last > first:
        candidates.append(text[first:last + 1])
    fenced_first, fenced_last = fenced.find("{"), fenced.rfind("}")
    if fenced_first != -1 and fenced_last > fenced_first:
        candidates.append(fenced[fenced_first:fenced_last + 1])
    for cand in candidates:
        try:
            return json.loads(cand)
        except (json.JSONDecodeError, ValueError):
            continue
    raise DeepSeekError("AI 返回内容不是有效 JSON：" + truncate_text(text, 180))


def _error_detail(body: bytes, limit: int = 220) -> str:
    try:
        text = body.decode("utf-8", errors="replace")
    except Exception:  # noqa: BLE001
        return ""
    try:
        obj = json.loads(text)
        if isinstance(obj, dict):
            err = obj.get("error")
            if isinstance(err, dict):
                msg = err.get("message") or err.get("code") or ""
                return truncate_text(redact_secrets(str(msg)), limit)
            if isinstance(err, str):
                return truncate_text(redact_secrets(err), limit)
            if obj.get("message"):
                return truncate_text(redact_secrets(str(obj["message"])), limit)
    except (json.JSONDecodeError, ValueError):
        pass
    return truncate_text(redact_secrets(text), limit)


class DeepSeekClient:
    def __init__(self, config: dict[str, Any]):
        self.config = config
        self.ai = config.get("ai") or {}
        self.api_key, self.key_source = effective_api_key(config)
        self.base_url = effective_base_url(config)
        self.model = str(self.ai.get("model") or "deepseek-chat").strip() or "deepseek-chat"
        self.timeout = float(self.ai.get("timeout_seconds") or 90)
        self.max_retries = int(self.ai.get("max_retries") or 0)

    def _payload(self, system: str, user: str) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "model": self.model,
            "messages": [
                {"role": "system", "content": system},
                {"role": "user", "content": user},
            ],
            "max_tokens": int(self.ai.get("max_tokens") or 1800),
            "stream": False,
        }
        if "reasoner" not in self.model.lower():
            temperature = self.ai.get("temperature")
            payload["temperature"] = 0.3 if temperature is None else float(temperature)
            payload["response_format"] = {"type": "json_object"}
        return payload

    def chat_json(self, system: str, user: str) -> tuple[Any, dict[str, Any]]:
        if not self.api_key:
            raise DeepSeekError("尚未配置 DeepSeek API Key", status=None, retryable=False)
        if not self.base_url.startswith(("http://", "https://")):
            raise DeepSeekError("DeepSeek Base URL 格式不正确", retryable=False)
        url = _chat_url(self.base_url)
        data = json.dumps(self._payload(system, user), ensure_ascii=False).encode("utf-8")
        headers = {
            "Content-Type": "application/json",
            "Accept": "application/json",
            "Authorization": f"Bearer {self.api_key}",
            "User-Agent": "Guanlan-StockWatch/1.0",
        }
        started = time.time()
        last_err: DeepSeekError | None = None
        for attempt in range(self.max_retries + 1):
            req = urllib.request.Request(url, data=data, headers=headers, method="POST")
            try:
                with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                    raw = resp.read()
                try:
                    body = json.loads(raw.decode("utf-8", errors="replace"))
                except json.JSONDecodeError as exc:
                    raise DeepSeekError("DeepSeek 返回内容无法解析为 JSON") from exc
                if not isinstance(body, dict):
                    raise DeepSeekError("DeepSeek 返回格式异常")
                if body.get("error"):
                    err = body["error"]
                    msg = err.get("message") if isinstance(err, dict) else str(err)
                    raise DeepSeekError("DeepSeek 返回错误：" + truncate_text(redact_secrets(str(msg)), 200))
                choices = body.get("choices") or []
                if not isinstance(choices, list) or not choices:
                    raise DeepSeekError("DeepSeek 未返回有效分析结果（choices 为空）")
                message = choices[0].get("message") if isinstance(choices[0], dict) else None
                content = message.get("content") if isinstance(message, dict) else None
                if isinstance(content, list):
                    content = "".join(
                        str(part.get("text") or "") if isinstance(part, dict) else str(part) for part in content
                    )
                obj = _extract_json(str(content or ""))
                usage_raw = body.get("usage") if isinstance(body.get("usage"), dict) else {}
                usage = {
                    "prompt_tokens": int(usage_raw.get("prompt_tokens") or 0),
                    "completion_tokens": int(usage_raw.get("completion_tokens") or 0),
                    "total_tokens": int(
                        usage_raw.get("total_tokens")
                        or int(usage_raw.get("prompt_tokens") or 0) + int(usage_raw.get("completion_tokens") or 0)
                    ),
                }
                meta = {
                    "usage": usage,
                    "cost": estimate_cost(usage, self.config),
                    "model": str(body.get("model") or self.model),
                    "duration_ms": int((time.time() - started) * 1000),
                    "raw_content": truncate_text(str(content or ""), 4000),
                }
                return obj, meta
            except urllib.error.HTTPError as exc:
                status = int(exc.code)
                detail = _error_detail(exc.read() if hasattr(exc, "read") else b"")
                if status == 401:
                    msg = "DeepSeek API Key 无效或已过期（401）"
                elif status == 402:
                    msg = "DeepSeek 账户余额不足（402），请充值或更换 API Key"
                elif status == 403:
                    msg = "DeepSeek 拒绝访问（403），请检查 API Key 权限"
                elif status == 429:
                    msg = "DeepSeek 请求过于频繁或达到限额（429）"
                elif status >= 500:
                    msg = f"DeepSeek 服务暂时不可用（HTTP {status}）"
                else:
                    msg = f"DeepSeek 请求失败（HTTP {status}）"
                if detail:
                    msg += f"：{detail}"
                err = DeepSeekError(msg, status=status, retryable=status in (429,) or status >= 500)
                last_err = err
                if not err.retryable or attempt >= self.max_retries:
                    raise err from exc
            except (urllib.error.URLError, TimeoutError, OSError) as exc:
                reason = getattr(exc, "reason", exc)
                base_msg = "DeepSeek 请求超时" if isinstance(exc, TimeoutError) else "无法连接 DeepSeek API"
                last_err = DeepSeekError(
                    f"{base_msg}：{truncate_text(redact_secrets(str(reason)), 120)}（可检查网络或 Base URL）",
                    retryable=True,
                )
                if attempt >= self.max_retries:
                    raise last_err from exc
            except DeepSeekError:
                raise
            # 指数退避重试
            if attempt < self.max_retries:
                time.sleep(min(4.0, 1.0 * (attempt + 1)))
        raise last_err or DeepSeekError("DeepSeek 调用失败")
