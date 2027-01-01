"""AI 供应商与调用链解析（文本 + 图片）。

设计：
  - 供应商（provider）：一组连接配置，存 ``global_settings.AI_PROVIDERS``（JSON）：
      {
        "chat2api": {
          "base_url": "http://45.13.214.22:3000/v1",
          "api_key": "sk-...",
          "text_api": "openai-chat",       # 文本协议：/chat/completions
          "image_api": "chat-markdown",    # 图片协议：chat 通道返回 Markdown 图片链接
          "image_size": "1280x720",        # 可选：生图尺寸（WxH，openai-images / modelscope-async 使用）
          "watermark": false,              # 可选：是否加水印（openai-images 协议透传；空=不传该参数）
          "proxy": ""                       # 可选，如 socks5h://127.0.0.1:7898
        },
        "agnes": {
          "base_url": "https://apihub.agnes-ai.com/v1",
          "api_key": "sk-...",
          "text_api": "openai-chat",
          "image_api": "openai-images",    # 图片协议：POST /images/generations
          "proxy": ""
        },
        "modelscope": {
          "base_url": "https://api-inference.modelscope.cn/v1",
          "api_key": "ms-...",
          "text_api": "openai-chat",
          "image_api": "modelscope-async", # 图片协议：异步任务提交 + 轮询 /tasks/{task_id}
          "image_size": "1280x720",
          "proxy": ""
        },
        "sensenova": {
          "base_url": "https://token.sensenova.cn/v1",
          "api_key": "sk-...",
          "text_api": "openai-chat",
          "image_api": "openai-images",    # 同步 /images/generations（尺寸须为 32 的倍数，如 1536x864）
          "image_size": "1536x864",
          "watermark": false,              # SenseNova 默认带「日日新」水印
          "proxy": ""
        }
      }
  - 调用链：``AI_TEXT_CHAIN`` / ``AI_IMAGE_CHAIN`` 为有序的 ``供应商:模型`` 列表
    （英文逗号或换行分隔，从上到下依次尝试）。
  - 兼容旧配置：调用链为空时，沿用 ``AI_API_BASE_URL / AI_API_KEY / AI_TEXT_MODEL /
    AI_TEXT_MODEL_FALLBACK / AI_IMAGE_MODEL`` 生成单供应商入口（provider 名为 ``default``）。

本模块只做配置解析与最小 HTTP 封装，不依赖 pipeline.ai_client / pipeline.runtime，
避免循环导入；重试与切换策略由 ai_client 负责。
"""

from __future__ import annotations

import json
from dataclasses import dataclass, replace

import requests

DEFAULT_LEGACY_BASE_URL = "http://45.13.214.22:3000/v1"
DEFAULT_LEGACY_TEXT_MODEL = "gpt-6-mini"
DEFAULT_LEGACY_TEXT_FALLBACK = "gpt-6"
DEFAULT_LEGACY_IMAGE_MODEL = "gpt-image-2.6"

TEXT_API_OPENAI_CHAT = "openai-chat"
IMAGE_API_CHAT_MARKDOWN = "chat-markdown"
IMAGE_API_OPENAI_IMAGES = "openai-images"
IMAGE_API_MODELSCOPE_ASYNC = "modelscope-async"

_TEXT_API_ALIASES = {
    "": TEXT_API_OPENAI_CHAT,
    "chat": TEXT_API_OPENAI_CHAT,
    "chat-completions": TEXT_API_OPENAI_CHAT,
    "openai": TEXT_API_OPENAI_CHAT,
    "openai-chat": TEXT_API_OPENAI_CHAT,
    "openai_chat": TEXT_API_OPENAI_CHAT,
}
_IMAGE_API_ALIASES = {
    "": IMAGE_API_CHAT_MARKDOWN,
    "chat": IMAGE_API_CHAT_MARKDOWN,
    "chat-markdown": IMAGE_API_CHAT_MARKDOWN,
    "chat_markdown": IMAGE_API_CHAT_MARKDOWN,
    "markdown": IMAGE_API_CHAT_MARKDOWN,
    "images": IMAGE_API_OPENAI_IMAGES,
    "openai-images": IMAGE_API_OPENAI_IMAGES,
    "openai_images": IMAGE_API_OPENAI_IMAGES,
    "images-generations": IMAGE_API_OPENAI_IMAGES,
    "modelscope": IMAGE_API_MODELSCOPE_ASYNC,
    "modelscope-async": IMAGE_API_MODELSCOPE_ASYNC,
    "modelscope_async": IMAGE_API_MODELSCOPE_ASYNC,
    "ms-async": IMAGE_API_MODELSCOPE_ASYNC,
}


class AIProviderConfigError(ValueError):
    """供应商 / 调用链配置格式错误。"""


class ProviderRequestError(RuntimeError):
    """单次供应商 HTTP 请求失败。

    属性：
      status_code     HTTP 状态码（网络层失败时为 None）
      non_retryable   是否属于参数/认证类错误，重试无意义（直接切换下一个入口）
    """

    def __init__(self, message: str, status_code: int | None = None, non_retryable: bool = False):
        super().__init__(message)
        self.status_code = status_code
        self.non_retryable = non_retryable


@dataclass(frozen=True)
class ProviderConfig:
    """一个供应商的连接配置。"""

    name: str
    base_url: str
    api_key: str = ""
    text_api: str = TEXT_API_OPENAI_CHAT
    image_api: str = IMAGE_API_CHAT_MARKDOWN
    image_size: str = ""
    watermark: bool | None = None
    proxy: str = ""

    def chain_entry(self, model: str) -> "ChainEntry":
        return ChainEntry(
            provider=self.name,
            model=str(model or "").strip(),
            base_url=self.base_url,
            api_key=self.api_key,
            text_api=self.text_api,
            image_api=self.image_api,
            image_size=self.image_size,
            watermark=self.watermark,
            proxy=self.proxy,
            legacy=False,
        )


@dataclass(frozen=True)
class ChainEntry:
    """调用链中的一个入口：某供应商的某个模型。"""

    provider: str
    model: str
    base_url: str
    api_key: str = ""
    text_api: str = TEXT_API_OPENAI_CHAT
    image_api: str = IMAGE_API_CHAT_MARKDOWN
    image_size: str = ""
    watermark: bool | None = None
    proxy: str = ""
    legacy: bool = False

    def label(self) -> str:
        return f"{self.provider}:{self.model}"

    def with_model(self, model: str) -> "ChainEntry":
        return replace(self, model=str(model or "").strip())


def _normalize_text_api(value) -> str:
    key = str(value or "").strip().lower()
    if key not in _TEXT_API_ALIASES:
        raise AIProviderConfigError(
            f"不支持的文本协议 text_api={value!r}（当前仅支持 openai-chat）"
        )
    return _TEXT_API_ALIASES[key]


def _normalize_image_api(value) -> str:
    key = str(value or "").strip().lower()
    if key not in _IMAGE_API_ALIASES:
        raise AIProviderConfigError(
            f"不支持的图片协议 image_api={value!r}（支持 chat-markdown、openai-images 或 modelscope-async）"
        )
    return _IMAGE_API_ALIASES[key]


def _parse_optional_bool(value) -> bool | None:
    """把 JSON 里的可选布尔配置解析为 True/False/None（None 表示未配置，不发送该参数）。"""
    if value is None:
        return None
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        return bool(value)
    key = str(value).strip().lower()
    if key in ("true", "1", "yes", "on"):
        return True
    if key in ("false", "0", "no", "off"):
        return False
    return None


def parse_providers(raw) -> dict[str, ProviderConfig]:
    """把 AI_PROVIDERS（JSON 字符串或 dict）解析为 {name: ProviderConfig}。"""
    if raw is None:
        return {}
    if isinstance(raw, str):
        text = raw.strip()
        if not text:
            return {}
        try:
            data = json.loads(text)
        except ValueError as exc:
            raise AIProviderConfigError(f"AI_PROVIDERS 不是合法 JSON: {exc}") from exc
    elif isinstance(raw, dict):
        data = raw
    else:
        raise AIProviderConfigError("AI_PROVIDERS 必须是 JSON 对象")
    if not isinstance(data, dict):
        raise AIProviderConfigError("AI_PROVIDERS 必须是 JSON 对象（供应商名 → 配置）")

    providers: dict[str, ProviderConfig] = {}
    for name, item in data.items():
        pname = str(name or "").strip()
        if not pname:
            raise AIProviderConfigError("AI_PROVIDERS 中存在空的供应商名")
        if not isinstance(item, dict):
            raise AIProviderConfigError(f"供应商 {pname} 的配置必须是 JSON 对象")
        base_url = str(item.get("base_url") or item.get("baseUrl") or "").strip().rstrip("/")
        if not base_url:
            raise AIProviderConfigError(f"供应商 {pname} 缺少 base_url")
        if not (base_url.startswith("http://") or base_url.startswith("https://")):
            raise AIProviderConfigError(f"供应商 {pname} 的 base_url 必须以 http:// 或 https:// 开头")
        providers[pname] = ProviderConfig(
            name=pname,
            base_url=base_url,
            api_key=str(item.get("api_key") or item.get("apiKey") or "").strip(),
            text_api=_normalize_text_api(item.get("text_api") or item.get("textApi")),
            image_api=_normalize_image_api(item.get("image_api") or item.get("imageApi")),
            image_size=str(item.get("image_size") or item.get("imageSize") or "").strip(),
            watermark=_parse_optional_bool(
                item.get("watermark") if item.get("watermark") is not None else item.get("disable_watermark")
            ),
            proxy=str(item.get("proxy") or "").strip(),
        )
    return providers


def parse_chain(raw) -> list[tuple[str, str]]:
    """把调用链配置解析为 [(provider, model), ...]，保持顺序。

    支持字符串（英文逗号 / 中文逗号 / 换行分隔的 ``provider:model``）或
    [{"provider": "...", "model": "..."}, ...] 列表。空配置返回 []。
    """
    if raw is None:
        return []
    if isinstance(raw, str):
        tokens = raw.replace("\r", "\n").replace("，", ",").replace(",", "\n").split("\n")
        pairs: list[tuple[str, str]] = []
        for token in tokens:
            item = token.strip()
            if not item:
                continue
            if ":" not in item:
                raise AIProviderConfigError(
                    f"调用链入口 {item!r} 格式错误，应为 供应商:模型（如 chat2api:auto）"
                )
            provider, model = item.split(":", 1)
            provider = provider.strip()
            model = model.strip()
            if not provider or not model:
                raise AIProviderConfigError(
                    f"调用链入口 {item!r} 格式错误，应为 供应商:模型（如 chat2api:auto）"
                )
            pairs.append((provider, model))
        return pairs
    if isinstance(raw, (list, tuple)):
        pairs = []
        for item in raw:
            if isinstance(item, dict):
                provider = str(item.get("provider") or "").strip()
                model = str(item.get("model") or "").strip()
            elif isinstance(item, str) and ":" in item:
                provider, model = [part.strip() for part in item.split(":", 1)]
            else:
                raise AIProviderConfigError(f"调用链入口 {item!r} 格式错误")
            if not provider or not model:
                raise AIProviderConfigError(f"调用链入口 {item!r} 格式错误")
            pairs.append((provider, model))
        return pairs
    raise AIProviderConfigError("调用链配置必须是字符串或列表")


def format_chain(pairs: list[tuple[str, str]] | list[dict]) -> str:
    """把链入口序列化为配置字符串 ``provider:model, ...``。"""
    parts: list[str] = []
    for item in pairs or []:
        if isinstance(item, dict):
            provider = str(item.get("provider") or "").strip()
            model = str(item.get("model") or "").strip()
        else:
            provider, model = [str(part).strip() for part in item]
        if provider and model:
            parts.append(f"{provider}:{model}")
    return ", ".join(parts)


def resolve_entries(kind: str, cfg_module=None) -> tuple[list[ChainEntry], list[str]]:
    """解析当前配置下文本 / 图片的调用链入口。

    返回 (entries, problems)；problems 为不影响主流程的告警（如链中引用了不存在的供应商）。
    配置本身非法（JSON 错误、入口格式错误）时抛出 AIProviderConfigError。
    """
    if cfg_module is None:
        from . import config as cfg_module  # 延迟导入避免循环依赖
    kind = "image" if str(kind).lower() == "image" else "text"
    chain_key = "AI_IMAGE_CHAIN" if kind == "image" else "AI_TEXT_CHAIN"

    raw_chain = getattr(cfg_module, chain_key, "")
    pairs = parse_chain(raw_chain)
    if pairs:
        providers = parse_providers(getattr(cfg_module, "AI_PROVIDERS", ""))
        entries: list[ChainEntry] = []
        problems: list[str] = []
        for provider_name, model in pairs:
            provider = providers.get(provider_name)
            if provider is None:
                problems.append(
                    f"{chain_key} 入口 {provider_name}:{model} 引用了未配置的供应商 {provider_name}，已跳过"
                )
                continue
            entries.append(provider.chain_entry(model))
        return entries, problems

    # ── 兼容旧配置：单供应商（provider=default） ──
    base_url = str(getattr(cfg_module, "AI_API_BASE_URL", "") or "").strip().rstrip("/")
    base_url = base_url or DEFAULT_LEGACY_BASE_URL
    api_key = str(getattr(cfg_module, "AI_API_KEY", "") or "").strip()
    if not api_key:
        # 旧字段无 key 时构造出的 legacy 链（指向默认 base_url）只会得到 401，直接判定为不可用更直观
        return [], [
            f"AI_API_KEY 为空且 {chain_key} 未配置：没有可用的 AI 通道（请配置 AI_PROVIDERS + {chain_key}）"
        ]
    if kind == "image":
        raw_models = [getattr(cfg_module, "AI_IMAGE_MODEL", "") or DEFAULT_LEGACY_IMAGE_MODEL]
    else:
        raw_models = [
            getattr(cfg_module, "AI_TEXT_MODEL", "") or DEFAULT_LEGACY_TEXT_MODEL,
            getattr(cfg_module, "AI_TEXT_MODEL_FALLBACK", "") or "",
        ]
    models: list[str] = []
    for model in raw_models:
        text = str(model or "").strip()
        if text and text not in models:
            models.append(text)
    if not models:
        models = [DEFAULT_LEGACY_TEXT_MODEL if kind == "text" else DEFAULT_LEGACY_IMAGE_MODEL]
    entries = [
        ChainEntry(
            provider="default",
            model=model,
            base_url=base_url,
            api_key=api_key,
            text_api=TEXT_API_OPENAI_CHAT,
            image_api=IMAGE_API_CHAT_MARKDOWN,
            proxy="",
            legacy=True,
        )
        for model in models
    ]
    return entries, []


def get_provider_entry(provider_name: str, model: str, cfg_module=None) -> ChainEntry:
    """按供应商名 + 模型名构造一个入口（供逐通道检测使用）。"""
    if cfg_module is None:
        from . import config as cfg_module
    providers = parse_providers(getattr(cfg_module, "AI_PROVIDERS", ""))
    name = str(provider_name or "").strip()
    provider = providers.get(name)
    if provider is None:
        raise AIProviderConfigError(f"未配置供应商 {name!r}")
    model_name = str(model or "").strip()
    if not model_name:
        raise AIProviderConfigError("模型名不能为空")
    return provider.chain_entry(model_name)


# ---------------------------------------------------------------------------
# 最小 HTTP 封装
# ---------------------------------------------------------------------------

def _proxies_for(entry: ChainEntry):
    proxy = str(entry.proxy or "").strip()
    if not proxy:
        return None
    return {"http": proxy, "https": proxy}


def _headers_for(entry: ChainEntry) -> dict:
    return {
        "Authorization": f"Bearer {entry.api_key}",
        "Content-Type": "application/json",
        # 部分网关/代理对 gzip 压缩响应缓冲会导致超时，显式要求不压缩
        "Accept-Encoding": "identity",
    }


def request_json(
    entry: ChainEntry,
    method: str,
    path: str,
    payload: dict | None = None,
    timeout=None,
    extra_headers: dict | None = None,
) -> dict:
    """向入口对应供应商发送一次 JSON 请求（GET/POST）；失败抛出 ProviderRequestError。"""
    url = f"{entry.base_url}{path}"
    headers = _headers_for(entry)
    if extra_headers:
        headers.update(extra_headers)
    try:
        if str(method).upper() == "GET":
            resp = requests.get(
                url,
                headers=headers,
                timeout=timeout,
                proxies=_proxies_for(entry),
            )
        else:
            resp = requests.post(
                url,
                headers=headers,
                json=payload,
                timeout=timeout,
                proxies=_proxies_for(entry),
            )
    except requests.exceptions.RequestException as exc:
        raise ProviderRequestError(
            f"AI 接口 {path} 请求失败（{entry.label()}）: {type(exc).__name__}: {exc}"
        ) from exc
    except Exception as exc:  # noqa: BLE001
        raise ProviderRequestError(
            f"AI 接口 {path} 调用异常（{entry.label()}）: {type(exc).__name__}: {exc}"
        ) from exc

    status = resp.status_code
    if status >= 400:
        body_text = (resp.text or "")[:500]
        raise ProviderRequestError(
            f"AI 接口 {path} 返回 HTTP {status}（{entry.label()}）: {body_text}",
            status_code=status,
            # 认证/参数/路径类错误重试无意义，直接切换下一个入口
            non_retryable=status in (400, 401, 402, 403, 404, 422),
        )
    try:
        data = resp.json()
    except ValueError as exc:
        raise ProviderRequestError(
            f"AI 接口 {path} 返回非 JSON 内容（{entry.label()}）: {exc}",
            non_retryable=True,
        ) from exc
    if isinstance(data, dict) and data.get("error"):
        err_detail = data.get("error")
        if not isinstance(err_detail, str):
            err_detail = json.dumps(err_detail, ensure_ascii=False)
        raise ProviderRequestError(
            f"AI 接口 {path} 返回错误（{entry.label()}）: {err_detail[:500]}"
        )
    return data if isinstance(data, dict) else {"data": data}


def post_json(
    entry: ChainEntry,
    path: str,
    payload: dict,
    timeout=None,
    extra_headers: dict | None = None,
) -> dict:
    """向入口对应供应商发送一次 JSON POST 请求；失败抛出 ProviderRequestError。"""
    return request_json(
        entry, "POST", path, payload=payload, timeout=timeout, extra_headers=extra_headers
    )


def get_json(
    entry: ChainEntry,
    path: str,
    timeout=None,
    extra_headers: dict | None = None,
) -> dict:
    """向入口对应供应商发送一次 JSON GET 请求；失败抛出 ProviderRequestError。"""
    return request_json(
        entry, "GET", path, payload=None, timeout=timeout, extra_headers=extra_headers
    )


def download_url_bytes(entry: ChainEntry, url: str, timeout=None) -> bytes:
    """下载生成的图片（使用入口代理配置）；失败抛出 ProviderRequestError。"""
    target = str(url or "").strip()
    if not target:
        raise ProviderRequestError(f"图片下载地址为空（{entry.label()}）")
    try:
        resp = requests.get(
            target,
            headers={"Accept-Encoding": "identity"},
            timeout=timeout,
            proxies=_proxies_for(entry),
        )
        resp.raise_for_status()
        return resp.content
    except requests.exceptions.RequestException as exc:
        raise ProviderRequestError(
            f"图片下载失败（{entry.label()}）: {type(exc).__name__}: {exc}"
        ) from exc
