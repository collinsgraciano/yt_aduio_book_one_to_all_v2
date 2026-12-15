"""统一 AI 客户端 —— 所有文本生成与图片生成都在这里统一对接同一 AI 服务。

配置项（pipeline/config.py、backend/config_schema.py）：
  AI_API_BASE_URL          OpenAI 兼容 Base URL（默认 http://45.13.214.22:3000/v1）
  AI_API_KEY               Bearer 认证密钥
  AI_TEXT_MODEL            文本主模型（默认 gpt-6-mini）
  AI_TEXT_MODEL_FALLBACK   文本备选模型（默认 gpt-6，可为空）
  AI_IMAGE_MODEL           生图模型（默认 gpt-image-2.6）
  AI_CONNECT_TIMEOUT       连接超时（秒）
  AI_TEXT_TIMEOUT          文本读取超时（秒）
  AI_IMAGE_TIMEOUT         生图读取超时（秒）
  AI_MAX_RETRIES           单次调用最大尝试次数（仅一层重试，不再与内层叠加）

对接说明（实测）：
  - 文本：POST /v1/chat/completions，读取 choices[0].message.content
  - 生图：该服务的图片兼容通道为 POST /v1/chat/completions + model=gpt-image-2.6，
    返回内容为 Markdown 图片链接（如 ![Generated Image](http://.../images/xxx.png)），
    同时兼容 data[].b64_json / data[].url 形式的响应。
"""

from __future__ import annotations

import base64
import json
import os
import re
import time
from io import BytesIO

import requests
from PIL import Image

from . import config as cfg
from .runtime import log

# ---------------------------------------------------------------------------
# 默认值（config_schema.py / pipeline/config.py 与此保持一致）
# ---------------------------------------------------------------------------
DEFAULT_AI_API_BASE_URL = "http://45.13.214.22:3000/v1"
DEFAULT_AI_API_KEY = "25459c7763f9d1970de1050b7f9b1fde5b9f91e02b7b8bb6"
DEFAULT_AI_TEXT_MODEL = "gpt-6-mini"
DEFAULT_AI_TEXT_MODEL_FALLBACK = "gpt-6"
DEFAULT_AI_IMAGE_MODEL = "gpt-image-2.6"
DEFAULT_AI_CONNECT_TIMEOUT = 30
DEFAULT_AI_TEXT_TIMEOUT = 120
DEFAULT_AI_IMAGE_TIMEOUT = 300
DEFAULT_AI_MAX_RETRIES = 3

_MARKDOWN_IMAGE_RE = re.compile(r"!\[[^\]]*\]\((https?://[^)\s]+)\)")
_RAW_URL_RE = re.compile(r"https?://[^\s\)\]\"'<>]+")

_POLICY_KEYWORDS = (
    "sensitive",
    "moderation",
    "unsafe",
    "violation",
    "policy",
    "content_filter",
    "content filter",
    "审核",
    "敏感",
    "违规",
)


class AIClientError(RuntimeError):
    """统一 AI 客户端调用失败。"""


class AIImagePolicyRejectedError(AIClientError):
    """AI 生图请求命中内容审核/策略拒绝。"""


# ---------------------------------------------------------------------------
# 配置读取
# ---------------------------------------------------------------------------

def _cfg_str(name: str, default: str = "") -> str:
    value = getattr(cfg, name, None)
    if value is None:
        return default
    text = str(value).strip()
    return text or default


def _cfg_int(name: str, default: int) -> int:
    try:
        return max(1, int(getattr(cfg, name, default) or default))
    except Exception:
        return default


def get_ai_base_url() -> str:
    base = _cfg_str("AI_API_BASE_URL", DEFAULT_AI_API_BASE_URL).rstrip("/")
    return base or DEFAULT_AI_API_BASE_URL


def get_ai_api_key() -> str:
    return _cfg_str("AI_API_KEY", DEFAULT_AI_API_KEY)


def get_ai_text_model() -> str:
    return _cfg_str("AI_TEXT_MODEL", DEFAULT_AI_TEXT_MODEL)


def get_ai_text_fallback_model() -> str:
    return _cfg_str("AI_TEXT_MODEL_FALLBACK", DEFAULT_AI_TEXT_MODEL_FALLBACK)


def get_ai_image_model() -> str:
    return _cfg_str("AI_IMAGE_MODEL", DEFAULT_AI_IMAGE_MODEL)


def get_ai_max_retries() -> int:
    return _cfg_int("AI_MAX_RETRIES", DEFAULT_AI_MAX_RETRIES)


def get_ai_timeout(purpose: str = "text") -> tuple[int, int]:
    connect = _cfg_int("AI_CONNECT_TIMEOUT", DEFAULT_AI_CONNECT_TIMEOUT)
    if str(purpose).lower() == "image":
        read = _cfg_int("AI_IMAGE_TIMEOUT", DEFAULT_AI_IMAGE_TIMEOUT)
    else:
        read = _cfg_int("AI_TEXT_TIMEOUT", DEFAULT_AI_TEXT_TIMEOUT)
    return (connect, read)


def _headers() -> dict:
    return {
        "Authorization": f"Bearer {get_ai_api_key()}",
        "Content-Type": "application/json",
        # 部分网关/代理对 gzip 压缩响应缓冲会导致超时，显式要求不压缩
        "Accept-Encoding": "identity",
    }


# ---------------------------------------------------------------------------
# 通用请求 / 解析
# ---------------------------------------------------------------------------

def _is_policy_rejection(text) -> bool:
    lowered = str(text or "").lower()
    return any(keyword in lowered for keyword in _POLICY_KEYWORDS)


class _NonRetryableAIClientError(AIClientError):
    """参数/认证/响应格式类错误，重试无意义，直接抛出。"""


def _ai_post_once(path: str, payload: dict, purpose: str = "text", timeout=None) -> dict:
    """发送单次 JSON POST 请求（不做重试）；失败抛出 AIClientError。"""
    url = f"{get_ai_base_url()}{path}"
    request_timeout = timeout or get_ai_timeout(purpose)
    try:
        resp = requests.post(url, headers=_headers(), json=payload, timeout=request_timeout)
        status = resp.status_code
        if status >= 400:
            body_text = (resp.text or "")[:500]
            err = AIClientError(f"AI 接口 {path} 返回 HTTP {status}: {body_text}")
            if status in (400, 401, 402, 403, 404, 422):
                # 认证/参数类错误重试无意义，立即抛出
                raise _NonRetryableAIClientError(str(err))
            raise err
        try:
            data = resp.json()
        except ValueError as exc:
            raise _NonRetryableAIClientError(f"AI 接口 {path} 返回非 JSON 内容: {exc}") from exc
        if isinstance(data, dict) and data.get("error"):
            err_detail = data.get("error")
            if not isinstance(err_detail, str):
                err_detail = json.dumps(err_detail, ensure_ascii=False)
            raise AIClientError(f"AI 接口 {path} 返回错误: {err_detail[:500]}")
        return data if isinstance(data, dict) else {"data": data}
    except requests.exceptions.RequestException as exc:
        raise AIClientError(f"AI 接口 {path} 请求失败: {type(exc).__name__}: {exc}") from exc
    except AIClientError:
        raise
    except Exception as exc:  # noqa: BLE001
        raise AIClientError(f"AI 接口 {path} 调用异常: {type(exc).__name__}: {exc}") from exc


def ai_post(
    path: str,
    payload: dict,
    purpose: str = "text",
    timeout=None,
    max_retries: int | None = None,
) -> dict:
    """向统一 AI 服务发送 JSON POST 请求，带唯一一层重试；非 2xx 抛出 AIClientError。

    尝试次数 = max_retries（默认 AI_MAX_RETRIES）。调用方（如生图外层循环）不要再叠加
    自己的重试层，否则会变成 N×N 次请求。
    """
    attempts = get_ai_max_retries() if max_retries is None else max(1, int(max_retries))
    last_error: AIClientError | None = None

    for attempt in range(1, attempts + 1):
        try:
            return _ai_post_once(path, payload, purpose=purpose, timeout=timeout)
        except _NonRetryableAIClientError:
            raise
        except AIClientError as exc:
            last_error = exc
        except Exception as exc:  # noqa: BLE001
            last_error = AIClientError(f"AI 接口 {path} 调用异常: {type(exc).__name__}: {exc}")

        if attempt < attempts:
            sleep_seconds = min(10, 2 * attempt)
            log.warning(
                "⚠️ AI 请求失败（第 %d/%d 次）: %s；%d 秒后重试",
                attempt,
                attempts,
                last_error,
                sleep_seconds,
            )
            time.sleep(sleep_seconds)

    raise last_error or AIClientError(f"AI 接口 {path} 调用失败")


def extract_chat_text(payload: dict) -> str:
    """从 chat/completions（或 responses）响应中提取文本内容。"""
    if not isinstance(payload, dict):
        return ""
    choices = payload.get("choices") or []
    if choices:
        first = choices[0] or {}
        message = first.get("message") or {}
        content = message.get("content")
        if isinstance(content, list):
            parts = []
            for item in content:
                if isinstance(item, dict):
                    parts.append(str(item.get("text") or item.get("content") or ""))
                else:
                    parts.append(str(item))
            content = "".join(parts)
        if content:
            return str(content).strip()
    for key in ("output_text", "text", "content"):
        value = payload.get(key)
        if isinstance(value, str) and value.strip():
            return value.strip()
    return ""


def strip_markdown_code_fences(text) -> str:
    cleaned = str(text or "").strip()
    if cleaned.startswith("```"):
        # 去掉 ```json / ``` 首行
        first_newline = cleaned.find("\n")
        if first_newline != -1:
            cleaned = cleaned[first_newline + 1 :]
        else:
            cleaned = cleaned[3:]
    if cleaned.rstrip().endswith("```"):
        cleaned = cleaned.rstrip()[:-3]
    return cleaned.strip()


def parse_json_object(text) -> dict:
    """把模型返回解析为 JSON 对象（容忍 Markdown 代码块与前后多余文字）。"""
    cleaned = strip_markdown_code_fences(text)
    try:
        data = json.loads(cleaned)
        if isinstance(data, dict):
            return data
    except Exception:
        pass
    start = cleaned.find("{")
    end = cleaned.rfind("}")
    if start != -1 and end != -1 and end > start:
        try:
            data = json.loads(cleaned[start : end + 1])
            if isinstance(data, dict):
                return data
        except Exception:
            pass
    raise AIClientError(f"AI 返回内容不是合法 JSON 对象: {str(text or '')[:200]}")


def extract_image_url(content: str) -> str:
    """从模型返回文本中提取图片下载地址（优先 Markdown 图片链接）。"""
    text = str(content or "").strip()
    if not text:
        return ""
    match = _MARKDOWN_IMAGE_RE.search(text)
    if match:
        return match.group(1).strip()
    match = _RAW_URL_RE.search(text)
    if match:
        return match.group(0).strip()
    return ""


# ---------------------------------------------------------------------------
# 文本生成
# ---------------------------------------------------------------------------

def ai_generate_text(
    system_prompt: str,
    user_prompt: str,
    model: str | None = None,
    purpose: str = "text",
) -> str:
    """调用统一文本接口生成内容；主模型失败后尝试备选模型。"""
    primary = (model or get_ai_text_model()).strip() or DEFAULT_AI_TEXT_MODEL
    fallback = get_ai_text_fallback_model()
    model_sequence = [primary]
    if fallback and fallback != primary:
        model_sequence.append(fallback)

    last_error: Exception | None = None
    messages = [
        {"role": "system", "content": str(system_prompt or "")},
        {"role": "user", "content": str(user_prompt or "")},
    ]

    for model_name in model_sequence:
        try:
            payload = ai_post(
                "/chat/completions",
                {"model": model_name, "messages": messages, "stream": False},
                purpose=purpose,
            )
            text = extract_chat_text(payload)
            if text:
                log.info("✅ AI 文本生成成功（用途=%s，模型=%s）", purpose, model_name)
                return text
            last_error = AIClientError(f"文本模型 {model_name} 返回空内容")
        except Exception as exc:  # noqa: BLE001
            last_error = exc
            log.warning("⚠️ AI 文本模型 %s 生成失败（用途=%s）: %s", model_name, purpose, exc)

    raise last_error or AIClientError(f"AI 文本生成失败（用途={purpose}）")


# ---------------------------------------------------------------------------
# 图片生成
# ---------------------------------------------------------------------------

def _is_nonempty_file(path) -> bool:
    return bool(path and os.path.exists(path) and os.path.getsize(path) > 0)


def _save_image_bytes_to_jpeg(image_bytes: bytes, output_path: str) -> str:
    if not image_bytes:
        raise AIClientError("图片内容为空")
    os.makedirs(os.path.dirname(os.path.abspath(output_path)), exist_ok=True)
    try:
        with Image.open(BytesIO(image_bytes)) as img:
            img.convert("RGB").save(output_path, format="JPEG", quality=92)
    except Exception as exc:
        raise AIClientError(f"图片解码/保存失败: {exc}") from exc
    if not _is_nonempty_file(output_path):
        raise AIClientError("图片保存后文件为空")
    return output_path


def _download_image_url(url: str, output_path: str, purpose: str = "image") -> str:
    """单次下载图片（不做重试；失败由生图外层循环统一重试）。"""
    url = str(url or "").strip()
    if not url:
        raise AIClientError("图片下载地址为空")
    timeout = get_ai_timeout(purpose)
    try:
        resp = requests.get(
            url,
            headers={"Accept-Encoding": "identity"},
            timeout=timeout,
        )
        resp.raise_for_status()
        return _save_image_bytes_to_jpeg(resp.content, output_path)
    except AIClientError:
        raise
    except Exception as exc:  # noqa: BLE001
        raise AIClientError(f"图片下载失败: {type(exc).__name__}: {exc}") from exc


def _save_b64_image(b64_text: str, output_path: str) -> str:
    text = str(b64_text or "").strip()
    if text.startswith("data:"):
        text = text.split(",", 1)[-1]
    try:
        raw = base64.b64decode(text)
    except Exception as exc:
        raise AIClientError(f"b64_json 解码失败: {exc}") from exc
    return _save_image_bytes_to_jpeg(raw, output_path)


def ai_generate_image(
    prompt: str,
    output_path: str,
    model: str | None = None,
    max_retries: int | None = None,
) -> dict:
    """调用统一 AI 服务生成图片并保存为 JPEG。

    返回 dict:
      {"success": bool, "path": str, "url": str, "model": str,
       "error": str, "errors": list[str], "policy_rejected": bool}
    不抛异常（调用方根据 success/policy_rejected 决定后续处理）。
    """
    model_name = (model or get_ai_image_model()).strip() or DEFAULT_AI_IMAGE_MODEL
    attempts = get_ai_max_retries() if max_retries is None else max(1, int(max_retries))
    errors: list[str] = []
    policy_rejected = False

    log.info("🌅 正在请求 AI 生图（模型=%s，最多尝试 %d 次）...", model_name, attempts)

    for attempt in range(1, attempts + 1):
        try:
            payload = _ai_post_once(
                "/chat/completions",
                {
                    "model": model_name,
                    "messages": [{"role": "user", "content": str(prompt or "")}],
                    "stream": False,
                    "n": 1,
                },
                purpose="image",
            )

            content = extract_chat_text(payload)
            source_url = ""
            saved_path = ""

            if content and content.lstrip().startswith("{"):
                # 少数情况下模型可能直接返回 JSON（含 url / b64_json / data）
                try:
                    parsed = json.loads(content)
                    if isinstance(parsed, dict):
                        if parsed.get("b64_json"):
                            saved_path = _save_b64_image(parsed["b64_json"], output_path)
                        elif parsed.get("url"):
                            source_url = str(parsed["url"]).strip()
                        elif isinstance(parsed.get("data"), list) and parsed["data"]:
                            payload = {"data": parsed["data"]}
                            content = ""
                except Exception:
                    pass

            if not saved_path and not source_url:
                source_url = extract_image_url(content)

            if not saved_path and not source_url:
                data_items = payload.get("data") if isinstance(payload, dict) else None
                if isinstance(data_items, list) and data_items:
                    first = data_items[0] or {}
                    if isinstance(first, dict):
                        if first.get("b64_json"):
                            saved_path = _save_b64_image(first["b64_json"], output_path)
                        elif first.get("url"):
                            source_url = str(first["url"]).strip()

            if not saved_path and source_url:
                saved_path = _download_image_url(source_url, output_path)

            if saved_path and _is_nonempty_file(saved_path):
                log.info(
                    "🎉 AI 图片生成成功（模型=%s，第 %d/%d 次尝试）: %s",
                    model_name,
                    attempt,
                    attempts,
                    os.path.basename(output_path),
                )
                return {
                    "success": True,
                    "path": saved_path,
                    "url": source_url,
                    "model": model_name,
                    "error": " ; ".join(errors),
                    "errors": errors,
                    "policy_rejected": False,
                }

            raise AIClientError(
                f"生图模型 {model_name} 未返回可取用的图片内容: {str(content or '')[:200]}"
            )
        except Exception as exc:  # noqa: BLE001
            err_text = str(exc)
            errors.append(err_text)
            if _is_policy_rejection(err_text) or isinstance(exc, AIImagePolicyRejectedError):
                policy_rejected = True
            log.warning(
                "⚠️ AI 图片生成失败（第 %d/%d 次，模型=%s）: %s",
                attempt,
                attempts,
                model_name,
                err_text,
            )
            if attempt < attempts:
                time.sleep(min(15, 3 * attempt))

    log.error("❌ AI 图片生成最终失败（模型=%s）: %s", model_name, " | ".join(errors[-3:]))
    return {
        "success": False,
        "path": "",
        "url": "",
        "model": model_name,
        "error": " ; ".join(errors[-3:]) if errors else "图片生成失败",
        "errors": errors,
        "policy_rejected": policy_rejected,
    }
