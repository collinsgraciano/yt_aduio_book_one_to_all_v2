"""统一 AI 客户端 —— 所有文本生成与图片生成都在这里统一对接 AI 服务。

通道与优先级（新，支持多供应商与故障切换）：
  AI_PROVIDERS     供应商 JSON：供应商名 → {base_url, api_key, text_api, image_api, proxy}
  AI_TEXT_CHAIN    文本调用链：provider:model 有序列表，如 chat2api:auto, agnes:agnes-3.0-flash
  AI_IMAGE_CHAIN   图片调用链：provider:model 有序列表，如 chat2api:gpt-image-2.6, agnes:agnes-image-2.5-flash

切换规则：
  - 每个入口内部按原配置完整重试（AI_MAX_RETRIES 次，原超时）；入口彻底失败后才切到链的下一个入口。
  - 内容审核/违规拒绝（policy_rejected）也触发切换（立即切下一入口，不再重试同一入口）。
  - 参数/认证类错误（HTTP 400/401/402/403/404/422）重试无意义，立即切下一入口。
  - 每个入口的协议由供应商的 text_api / image_api 决定：
      text_api  : openai-chat（/chat/completions）
      image_api : chat-markdown（chat 通道返回 Markdown 图片链接，兼容旧 chat2api）
                  openai-images（POST /images/generations，Agnes 等）
                  modelscope-async（ModelScope 异步任务：提交后轮询 /tasks/{task_id}）

兼容旧配置（AI_TEXT_CHAIN / AI_IMAGE_CHAIN 留空时）：
  AI_API_BASE_URL          OpenAI 兼容 Base URL（默认 http://45.13.214.22:3000/v1）
  AI_API_KEY               Bearer 认证密钥
  AI_TEXT_MODEL            文本主模型（默认 gpt-6-mini）
  AI_TEXT_MODEL_FALLBACK   文本备选模型（默认 gpt-6，可为空）
  AI_IMAGE_MODEL           生图模型（默认 gpt-image-2.6）
  此时生成单供应商入口（provider=default），行为与旧版完全一致。

其他配置项：
  AI_CONNECT_TIMEOUT       连接超时（秒）
  AI_TEXT_TIMEOUT          文本读取超时（秒）
  AI_IMAGE_TIMEOUT         生图读取超时（秒）
  AI_MAX_RETRIES           单个入口最大尝试次数（仅一层重试，不再与内层叠加）
"""

from __future__ import annotations

import base64
import json
import os
import re
import threading
import time
from io import BytesIO

import requests
from PIL import Image

from . import ai_providers
from . import config as cfg
from .runtime import log

# ---------------------------------------------------------------------------
# 默认值（config_schema.py / pipeline/config.py 与此保持一致）
# ---------------------------------------------------------------------------
DEFAULT_AI_API_BASE_URL = "http://45.13.214.22:3000/v1"
DEFAULT_AI_API_KEY = ""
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
# 最近一次成功命中的通道（线程隔离，供测试页/日志展示）
# ---------------------------------------------------------------------------
_LAST_USED = threading.local()


def _set_last_used(kind: str, entry) -> None:
    setattr(
        _LAST_USED,
        kind,
        {"provider": entry.provider, "model": entry.model, "label": entry.label()},
    )


def get_last_used(kind: str = "text") -> dict:
    """返回当前线程最近一次成功的文本/图片通道信息（无则返回空 dict）。"""
    return dict(getattr(_LAST_USED, kind, None) or {})


def _summarize_route(kind: str) -> list[str]:
    """返回当前配置下某能力的调用链入口列表（供测试页展示，不抛异常）。"""
    try:
        entries, _ = ai_providers.resolve_entries(kind)
        return [entry.label() for entry in entries]
    except Exception:  # noqa: BLE001
        return []


def _error_flags(exc: Exception) -> tuple[bool, bool]:
    """返回 (non_retryable, policy_rejected)。"""
    status = getattr(exc, "status_code", None)
    non_retryable = (
        isinstance(exc, _NonRetryableAIClientError)
        or bool(getattr(exc, "non_retryable", False))
        or status in (400, 401, 402, 403, 404, 422)
    )
    policy = isinstance(exc, AIImagePolicyRejectedError) or _is_policy_rejection(str(exc))
    return non_retryable, policy


def _resolve_chain(kind: str):
    """解析调用链入口；配置非法或没有可用入口时抛出 AIClientError。"""
    try:
        entries, problems = ai_providers.resolve_entries(kind)
    except ai_providers.AIProviderConfigError as exc:
        raise _NonRetryableAIClientError(f"AI 通道配置错误: {exc}") from exc
    for problem in problems:
        log.warning("⚠️ %s", problem)
    if not entries:
        chain_key = "AI_IMAGE_CHAIN" if kind == "image" else "AI_TEXT_CHAIN"
        raise _NonRetryableAIClientError(
            f"没有可用的 AI {kind} 入口，请检查 AI_PROVIDERS 与 {chain_key} 配置"
        )
    return entries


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
    """把模型返回解析为 JSON 对象（容忍 Markdown 代码块、<escape> 包裹与前后多余文字）。"""
    cleaned = strip_markdown_code_fences(text)
    # 某些网关（如 chat2api 的 auto 模型）会在 JSON 外层包一层 <escape>...</escape>
    cleaned = re.sub(r"^\s*<escape>\s*", "", cleaned)
    cleaned = re.sub(r"\s*</escape>\s*$", "", cleaned)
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
    """按文本调用链生成内容。

    每个入口内部按 AI_MAX_RETRIES 完整重试，入口彻底失败后才切换到下一个入口；
    参数/认证类错误与内容审核拒绝立即切换下一入口。model 参数仅覆盖第一个入口的模型名。
    """
    entries = _resolve_chain("text")
    if model and entries:
        entries[0] = entries[0].with_model(str(model))
    attempts = get_ai_max_retries()
    timeout = get_ai_timeout("text")
    messages = [
        {"role": "system", "content": str(system_prompt or "")},
        {"role": "user", "content": str(user_prompt or "")},
    ]
    if len(entries) > 1:
        log.info("🧭 AI 文本调用链: %s", " → ".join(entry.label() for entry in entries))

    errors: list[str] = []
    for index, entry in enumerate(entries):
        label = entry.label()
        has_next = index + 1 < len(entries)
        for attempt in range(1, attempts + 1):
            try:
                payload = ai_providers.post_json(
                    entry,
                    "/chat/completions",
                    {"model": entry.model, "messages": messages, "stream": False},
                    timeout=timeout,
                )
                text = extract_chat_text(payload)
                if not text:
                    raise AIClientError(f"文本模型 {label} 返回空内容")
                log.info(
                    "✅ AI 文本生成成功（用途=%s，入口=%s，第 %d/%d 次尝试）",
                    purpose,
                    label,
                    attempt,
                    attempts,
                )
                _set_last_used("text", entry)
                return text
            except Exception as exc:  # noqa: BLE001
                err_text = str(exc) or type(exc).__name__
                errors.append(f"{label}#{attempt}: {err_text}")
                non_retryable, policy = _error_flags(exc)
                if non_retryable or policy:
                    reason = "审核拒绝" if policy else "不可重试错误"
                    log.warning(
                        "⚠️ AI 文本入口 %s 失败（%s，用途=%s）: %s%s",
                        label,
                        reason,
                        purpose,
                        err_text,
                        "；立即切换下一入口" if has_next else "",
                    )
                    break
                if attempt < attempts:
                    sleep_seconds = min(10, 2 * attempt)
                    log.warning(
                        "⚠️ AI 文本入口 %s 失败（第 %d/%d 次，用途=%s）: %s；%d 秒后重试",
                        label,
                        attempt,
                        attempts,
                        purpose,
                        err_text,
                        sleep_seconds,
                    )
                    time.sleep(sleep_seconds)
                else:
                    log.warning(
                        "⚠️ AI 文本入口 %s 已用完 %d 次尝试（用途=%s）: %s",
                        label,
                        attempts,
                        purpose,
                        err_text,
                    )
        if has_next:
            log.warning(
                "➡️ AI 文本入口 %s 不可用，切换到下一入口 %s",
                label,
                entries[index + 1].label(),
            )

    raise AIClientError(
        "AI 文本生成失败（用途=%s，入口=%s）: %s"
        % (purpose, ", ".join(entry.label() for entry in entries), " ; ".join(errors[-3:]))
    )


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


def _download_image_url(url: str, output_path: str, purpose: str = "image", entry=None) -> str:
    """单次下载图片（不做重试；失败由生图外层循环统一重试）。"""
    url = str(url or "").strip()
    if not url:
        raise AIClientError("图片下载地址为空")
    timeout = get_ai_timeout(purpose)
    try:
        if entry is not None:
            image_bytes = ai_providers.download_url_bytes(entry, url, timeout=timeout)
        else:
            resp = requests.get(
                url,
                headers={"Accept-Encoding": "identity"},
                timeout=timeout,
            )
            resp.raise_for_status()
            image_bytes = resp.content
        return _save_image_bytes_to_jpeg(image_bytes, output_path)
    except AIClientError:
        raise
    except ai_providers.ProviderRequestError as exc:
        raise AIClientError(str(exc)) from exc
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


def _image_attempt_openai_images(entry, prompt: str, output_path: str, timeout) -> tuple[str, str]:
    """图片协议 openai-images：POST /images/generations，取 data[0].url 或 b64_json。

    可选参数（供应商配置）：
      - image_size：作为 size 传入（如 1280x720 / 1536x864；部分供应商要求 32 的倍数）
      - watermark：非 None 时透传（false 可关闭水印，如 SenseNova 默认带水印）
    """
    payload = {
        "model": entry.model,
        "prompt": str(prompt or ""),
        "n": 1,
        "response_format": "url",
    }
    size = str(getattr(entry, "image_size", "") or "").strip()
    if size:
        payload["size"] = size
    watermark = getattr(entry, "watermark", None)
    if watermark is not None:
        payload["watermark"] = bool(watermark)
    response_data = ai_providers.post_json(entry, "/images/generations", payload, timeout=timeout)
    items = response_data.get("data") if isinstance(response_data, dict) else None
    if not isinstance(items, list) or not items:
        raise AIClientError(f"生图模型 {entry.label()} 未返回图片内容")
    first = items[0] or {}
    if not isinstance(first, dict):
        raise AIClientError(f"生图模型 {entry.label()} 返回的 data[0] 格式异常")
    saved_path = ""
    source_url = ""
    if first.get("b64_json"):
        saved_path = _save_b64_image(first["b64_json"], output_path)
    elif first.get("url"):
        source_url = str(first["url"]).strip()
        saved_path = _download_image_url(source_url, output_path, purpose="image", entry=entry)
    if saved_path and _is_nonempty_file(saved_path):
        return saved_path, source_url
    raise AIClientError(f"生图模型 {entry.label()} 未返回可取用的图片内容")


def _extract_output_image_urls(payload) -> list[str]:
    """从 ModelScope 异步任务响应（或 /images/generations 响应）中提取图片 URL 列表。"""
    urls: list[str] = []
    if not isinstance(payload, dict):
        return urls
    images = payload.get("output_images")
    if isinstance(images, list):
        for item in images:
            text = str(item or "").strip()
            if text:
                urls.append(text)
    if not urls:
        data = payload.get("data")
        if isinstance(data, list):
            for item in data:
                if isinstance(item, dict):
                    text = str(item.get("url") or "").strip()
                    if text:
                        urls.append(text)
    return urls


def _image_attempt_modelscope_async(entry, prompt: str, output_path: str, timeout) -> tuple[str, str]:
    """图片协议 modelscope-async：提交异步生图任务 → 轮询 /tasks/{task_id} → 下载图片。

    提交：POST /images/generations，请求头 X-ModelScope-Async-Mode: true，返回 task_id；
    轮询：GET /tasks/{task_id}，请求头 X-ModelScope-Task-Type: image_generation，
          task_status 为 SUCCEED 时取 output_images[0]，FAILED 时报错（错误信息保留原文，
          便于识别审核/违规拒绝关键词）。
    尺寸：供应商配置 image_size（如 1280x720）会作为 size 参数传入。
    """
    payload = {"model": entry.model, "prompt": str(prompt or "")}
    size = str(getattr(entry, "image_size", "") or "").strip()
    if size:
        payload["size"] = size
    response_data = ai_providers.post_json(
        entry,
        "/images/generations",
        payload,
        timeout=timeout,
        extra_headers={"X-ModelScope-Async-Mode": "true"},
    )
    urls = _extract_output_image_urls(response_data)
    task_id = str(response_data.get("task_id") or "").strip()
    if not urls:
        if not task_id:
            raise AIClientError(
                f"ModelScope 生图未返回 task_id（{entry.label()}）: {str(response_data)[:200]}"
            )
        if isinstance(timeout, (tuple, list)) and len(timeout) > 1:
            connect, read = timeout[0], timeout[1]
        else:
            connect, read = 30, timeout or 300
        deadline = time.monotonic() + max(60, int(read or 300))
        last_status = ""
        poll_interval = 3
        while time.monotonic() < deadline:
            time.sleep(poll_interval)
            remaining = max(10, min(60, int(deadline - time.monotonic())))
            data = ai_providers.get_json(
                entry,
                f"/tasks/{task_id}",
                timeout=(connect, remaining),
                extra_headers={"X-ModelScope-Task-Type": "image_generation"},
            )
            status = str(data.get("task_status") or "").strip().upper()
            if status:
                last_status = status
            if status == "SUCCEED":
                urls = _extract_output_image_urls(data)
                if not urls:
                    raise AIClientError(
                        f"ModelScope 生图任务 {task_id} 成功但未返回图片（{entry.label()}）"
                    )
                break
            if status in ("FAILED", "CANCELED", "CANCELLED", "TIMEOUT"):
                detail = data.get("message") or data.get("error") or data.get("errors") or status
                if not isinstance(detail, str):
                    detail = json.dumps(detail, ensure_ascii=False)
                raise AIClientError(
                    f"ModelScope 生图任务 {task_id} 失败（{entry.label()}）: {str(detail)[:300]}"
                )
        else:
            raise AIClientError(
                f"ModelScope 生图任务 {task_id} 轮询超时（{entry.label()}，最后状态={last_status or '未知'}）"
            )
    source_url = urls[0]
    saved_path = _download_image_url(source_url, output_path, purpose="image", entry=entry)
    if saved_path and _is_nonempty_file(saved_path):
        return saved_path, source_url
    raise AIClientError(f"生图模型 {entry.label()} 未返回可取用的图片内容")


def _image_attempt_chat_markdown(entry, prompt: str, output_path: str, timeout) -> tuple[str, str]:
    """图片协议 chat-markdown（兼容旧 chat2api）：chat 通道返回图片链接/JSON。"""
    payload = {
        "model": entry.model,
        "messages": [{"role": "user", "content": str(prompt or "")}],
        "stream": False,
        "n": 1,
    }
    response_data = ai_providers.post_json(entry, "/chat/completions", payload, timeout=timeout)

    content = extract_chat_text(response_data)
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
                    response_data = {"data": parsed["data"]}
                    content = ""
        except Exception:
            pass

    if not saved_path and not source_url:
        source_url = extract_image_url(content)

    if not saved_path and not source_url:
        data_items = response_data.get("data") if isinstance(response_data, dict) else None
        if isinstance(data_items, list) and data_items:
            first = data_items[0] or {}
            if isinstance(first, dict):
                if first.get("b64_json"):
                    saved_path = _save_b64_image(first["b64_json"], output_path)
                elif first.get("url"):
                    source_url = str(first["url"]).strip()

    if not saved_path and source_url:
        saved_path = _download_image_url(source_url, output_path, purpose="image", entry=entry)

    if saved_path and _is_nonempty_file(saved_path):
        return saved_path, source_url
    raise AIClientError(
        f"生图模型 {entry.label()} 未返回可取用的图片内容: {str(content or '')[:200]}"
    )


def _image_attempt_once(entry, prompt: str, output_path: str, timeout) -> tuple[str, str]:
    """按入口的图片协议执行一次生图尝试，返回 (保存路径, 原始图片 URL)。"""
    if entry.image_api == ai_providers.IMAGE_API_OPENAI_IMAGES:
        return _image_attempt_openai_images(entry, prompt, output_path, timeout)
    if entry.image_api == ai_providers.IMAGE_API_MODELSCOPE_ASYNC:
        return _image_attempt_modelscope_async(entry, prompt, output_path, timeout)
    return _image_attempt_chat_markdown(entry, prompt, output_path, timeout)


def ai_generate_image(
    prompt: str,
    output_path: str,
    model: str | None = None,
    max_retries: int | None = None,
) -> dict:
    """按图片调用链生成图片并保存为 JPEG。

    每个入口内部按 AI_MAX_RETRIES（或 max_retries）完整重试，入口彻底失败后才切换
    下一个入口；内容审核拒绝与参数/认证类错误立即切下一入口。
    model 参数仅覆盖第一个入口的模型名（兼容旧调用）。
    返回 dict:
      {"success": bool, "path": str, "url": str, "model": str, "provider": str,
       "provider_model": str, "error": str, "errors": list[str],
       "trace": list[dict], "policy_rejected": bool}
    不抛异常（配置错误除外，此时返回 success=False）。
    """
    try:
        entries = _resolve_chain("image")
    except AIClientError as exc:
        return {
            "success": False,
            "path": "",
            "url": "",
            "model": "",
            "provider": "",
            "provider_model": "",
            "error": str(exc),
            "errors": [str(exc)],
            "trace": [],
            "policy_rejected": False,
        }
    if model and entries:
        entries[0] = entries[0].with_model(str(model))
    attempts = get_ai_max_retries() if max_retries is None else max(1, int(max_retries))
    errors: list[str] = []
    trace: list[dict] = []
    policy_rejected = False
    last_entry = entries[-1]

    if len(entries) > 1:
        log.info("🧭 AI 图片调用链: %s", " → ".join(entry.label() for entry in entries))
    log.info(
        "🌅 正在请求 AI 生图（入口=%s，每入口最多尝试 %d 次）...",
        entries[0].label(),
        attempts,
    )

    for index, entry in enumerate(entries):
        last_entry = entry
        label = entry.label()
        has_next = index + 1 < len(entries)
        timeout = get_ai_timeout("image")
        for attempt in range(1, attempts + 1):
            try:
                saved_path, source_url = _image_attempt_once(entry, prompt, output_path, timeout)
                log.info(
                    "🎉 AI 图片生成成功（入口=%s，第 %d/%d 次尝试）: %s",
                    label,
                    attempt,
                    attempts,
                    os.path.basename(output_path),
                )
                _set_last_used("image", entry)
                return {
                    "success": True,
                    "path": saved_path,
                    "url": source_url,
                    "model": entry.model,
                    "provider": entry.provider,
                    "provider_model": label,
                    "error": " ; ".join(errors[-3:]),
                    "errors": errors,
                    "trace": trace,
                    "policy_rejected": False,
                }
            except Exception as exc:  # noqa: BLE001
                err_text = str(exc) or type(exc).__name__
                errors.append(f"{label}#{attempt}: {err_text}")
                non_retryable, policy = _error_flags(exc)
                if policy:
                    policy_rejected = True
                trace.append(
                    {
                        "provider": entry.provider,
                        "model": entry.model,
                        "attempt": attempt,
                        "policy": bool(policy),
                        "non_retryable": bool(non_retryable),
                        "error": err_text[:300],
                    }
                )
                log.warning(
                    "⚠️ AI 图片生成失败（入口=%s，第 %d/%d 次）: %s",
                    label,
                    attempt,
                    attempts,
                    err_text,
                )
                if policy:
                    log.warning(
                        "⚠️ 入口 %s 命中内容审核/违规拒绝，%s",
                        label,
                        "立即切换下一入口" if has_next else "无更多入口",
                    )
                    break
                if non_retryable:
                    log.warning(
                        "⚠️ 入口 %s 返回不可重试错误，%s",
                        label,
                        "立即切换下一入口" if has_next else "无更多入口",
                    )
                    break
                if attempt < attempts:
                    time.sleep(min(15, 3 * attempt))
                else:
                    log.warning("⚠️ 入口 %s 已用完 %d 次尝试", label, attempts)
        if has_next:
            log.warning(
                "➡️ AI 生图入口 %s 不可用，切换到下一入口 %s",
                label,
                entries[index + 1].label(),
            )

    log.error(
        "❌ AI 图片生成最终失败（共 %d 个入口，最后入口=%s）: %s",
        len(entries),
        last_entry.label(),
        " | ".join(errors[-3:]) if errors else "图片生成失败",
    )
    return {
        "success": False,
        "path": "",
        "url": "",
        "model": last_entry.model,
        "provider": last_entry.provider,
        "provider_model": last_entry.label(),
        "error": " ; ".join(errors[-3:]) if errors else "图片生成失败",
        "errors": errors,
        "trace": trace,
        "policy_rejected": policy_rejected,
    }


def probe_ai_entry(provider_name: str, model: str, kind: str = "text") -> dict:
    """逐通道检测：对指定的 供应商:模型 发一次最小真实请求（文本/生图）。

    返回 {"success", "provider", "model", "kind", "elapsed", "detail", "error"}，不抛异常。
    """
    kind = "image" if str(kind).lower() == "image" else "text"
    started = time.time()
    result = {
        "success": False,
        "provider": str(provider_name or ""),
        "model": str(model or ""),
        "kind": kind,
        "elapsed": 0.0,
        "detail": "",
        "error": "",
    }
    try:
        entry = ai_providers.get_provider_entry(provider_name, model)
    except Exception as exc:  # noqa: BLE001
        result["error"] = str(exc)
        return result

    try:
        if kind == "image":
            import tempfile

            fd, tmp_path = tempfile.mkstemp(prefix="ai_probe_", suffix=".jpg")
            os.close(fd)
            try:
                prompt = (
                    "A simple red apple on a white background, clean, no text"
                    if entry.image_api == ai_providers.IMAGE_API_OPENAI_IMAGES
                    else "Generate an image: A simple red apple on a white background, clean, no text"
                )
                saved_path, source_url = _image_attempt_once(
                    entry, prompt, tmp_path, get_ai_timeout("image")
                )
                size = os.path.getsize(saved_path) if os.path.exists(saved_path) else 0
                result["detail"] = f"生成图片成功（{size // 1024 or 1} KB）"
            finally:
                try:
                    os.remove(tmp_path)
                except OSError:
                    pass
        else:
            data = ai_providers.post_json(
                entry,
                "/chat/completions",
                {
                    "model": entry.model,
                    "messages": [{"role": "user", "content": "只回复两个字：收到"}],
                    "stream": False,
                },
                timeout=get_ai_timeout("text"),
            )
            reply = extract_chat_text(data)
            if not reply:
                raise AIClientError("返回空内容")
            result["detail"] = f"回复：{reply[:60]}"
        result["success"] = True
    except Exception as exc:  # noqa: BLE001
        result["error"] = str(exc) or type(exc).__name__
    result["elapsed"] = round(time.time() - started, 2)
    return result
