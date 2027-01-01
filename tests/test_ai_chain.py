"""AI 多通道（供应商 + 文本/生图调用链）解析与故障切换测试。

覆盖：
  - AI_PROVIDERS / AI_TEXT_CHAIN / AI_IMAGE_CHAIN 解析与格式校验
  - 文本链：单入口按 AI_MAX_RETRIES 耗尽后切下一入口；401/403 等不可重试错误立即切换；
            内容审核拒绝立即切换；model 参数只覆盖第一个入口；全部失败抛 AIClientError
  - 生图链：openai-images（/images/generations + data[0].url）与 chat-markdown 两种协议；
            审核拒绝立即切换；全部失败返回 dict；trace 记录
  - 旧配置兼容（链留空 → provider=default）
  - 文本链与生图链互相独立
  - parse_json_object 剥离 <escape> 包裹
  - probe_ai_entry 逐通道检测
"""

from __future__ import annotations

import json
from io import BytesIO

import pytest
from PIL import Image

from pipeline import ai_client, ai_providers
from pipeline import config as cfg


# ---------------------------------------------------------------------------
# 工具
# ---------------------------------------------------------------------------

def _png_bytes() -> bytes:
    buf = BytesIO()
    Image.new("RGB", (16, 12), (200, 30, 30)).save(buf, format="PNG")
    return buf.getvalue()


def _configure(monkeypatch, *, providers=None, text_chain="", image_chain="", retries=2, **extra):
    data = {
        "AI_PROVIDERS": json.dumps(providers or {}, ensure_ascii=False),
        "AI_TEXT_CHAIN": text_chain,
        "AI_IMAGE_CHAIN": image_chain,
        "AI_MAX_RETRIES": retries,
        # 旧字段清空，避免误用
        "AI_API_BASE_URL": "",
        "AI_API_KEY": "",
        "AI_TEXT_MODEL": "",
        "AI_TEXT_MODEL_FALLBACK": "",
        "AI_IMAGE_MODEL": "",
    }
    data.update(extra)
    cfg.apply_runtime_config(data)


TWO_PROVIDERS = {
    "chat2api": {
        "base_url": "http://chat2api.local/v1",
        "api_key": "sk-chat",
        "text_api": "openai-chat",
        "image_api": "chat-markdown",
    },
    "agnes": {
        "base_url": "https://apihub.agnes-ai.com/v1",
        "api_key": "sk-agnes",
        "text_api": "openai-chat",
        "image_api": "openai-images",
    },
}


def _chat_ok(text: str) -> dict:
    return {"choices": [{"message": {"content": text}}]}


@pytest.fixture(autouse=True)
def _no_sleep(monkeypatch):
    monkeypatch.setattr(ai_client.time, "sleep", lambda _s: None)


# ---------------------------------------------------------------------------
# 配置解析
# ---------------------------------------------------------------------------

def test_parse_chain_string_and_list():
    assert ai_providers.parse_chain("chat2api:auto, agnes:agnes-3.0-flash") == [
        ("chat2api", "auto"),
        ("agnes", "agnes-3.0-flash"),
    ]
    assert ai_providers.parse_chain("a:m1\nb:m2，c:m3") == [("a", "m1"), ("b", "m2"), ("c", "m3")]
    assert ai_providers.parse_chain("") == []
    assert ai_providers.parse_chain(None) == []
    assert ai_providers.parse_chain([{"provider": "a", "model": "m"}]) == [("a", "m")]
    with pytest.raises(ai_providers.AIProviderConfigError):
        ai_providers.parse_chain("no-colon-entry")
    with pytest.raises(ai_providers.AIProviderConfigError):
        ai_providers.parse_chain(":model-only")


def test_parse_providers_normalizes_aliases_and_validates():
    providers = ai_providers.parse_providers(json.dumps({
        "p1": {"base_url": "http://x/v1/", "api_key": "k", "text_api": "openai", "image_api": "images"},
        "p2": {"base_url": "https://y/v1", "imageApi": "chat"},
    }))
    assert providers["p1"].base_url == "http://x/v1"
    assert providers["p1"].text_api == ai_providers.TEXT_API_OPENAI_CHAT
    assert providers["p1"].image_api == ai_providers.IMAGE_API_OPENAI_IMAGES
    assert providers["p2"].image_api == ai_providers.IMAGE_API_CHAT_MARKDOWN
    assert providers["p2"].text_api == ai_providers.TEXT_API_OPENAI_CHAT  # 默认

    with pytest.raises(ai_providers.AIProviderConfigError):
        ai_providers.parse_providers("{not json")
    with pytest.raises(ai_providers.AIProviderConfigError):
        ai_providers.parse_providers(json.dumps({"p": {"api_key": "k"}}))  # 缺 base_url
    with pytest.raises(ai_providers.AIProviderConfigError):
        ai_providers.parse_providers(json.dumps({"p": {"base_url": "ftp://x"}}))
    with pytest.raises(ai_providers.AIProviderConfigError):
        ai_providers.parse_providers(json.dumps({"p": {"base_url": "http://x", "image_api": "bad"}}))


def test_resolve_entries_legacy_when_chains_empty(monkeypatch):
    _configure(
        monkeypatch,
        AI_API_BASE_URL="http://legacy.local/v1",
        AI_API_KEY="sk-legacy",
        AI_TEXT_MODEL="m1",
        AI_TEXT_MODEL_FALLBACK="m2",
        AI_IMAGE_MODEL="img-1",
    )
    text_entries, problems = ai_providers.resolve_entries("text")
    assert problems == []
    assert [(e.provider, e.model) for e in text_entries] == [("default", "m1"), ("default", "m2")]
    assert text_entries[0].legacy is True
    assert text_entries[0].base_url == "http://legacy.local/v1"
    assert text_entries[0].image_api == ai_providers.IMAGE_API_CHAT_MARKDOWN

    image_entries, _ = ai_providers.resolve_entries("image")
    assert [(e.provider, e.model) for e in image_entries] == [("default", "img-1")]


def test_resolve_entries_skips_unknown_provider_with_problem(monkeypatch):
    _configure(
        monkeypatch,
        providers=TWO_PROVIDERS,
        text_chain="ghost:model-x, agnes:agnes-3.0-flash",
    )
    entries, problems = ai_providers.resolve_entries("text")
    assert [(e.provider, e.model) for e in entries] == [("agnes", "agnes-3.0-flash")]
    assert len(problems) == 1 and "ghost" in problems[0]


def test_format_chain_roundtrip():
    pairs = [("chat2api", "auto"), ("agnes", "agnes-3.0-flash")]
    assert ai_providers.format_chain(pairs) == "chat2api:auto, agnes:agnes-3.0-flash"
    assert ai_providers.parse_chain(ai_providers.format_chain(pairs)) == pairs


# ---------------------------------------------------------------------------
# 文本链
# ---------------------------------------------------------------------------

def test_text_chain_exhausts_retries_then_switches(monkeypatch):
    _configure(monkeypatch, providers=TWO_PROVIDERS, text_chain="chat2api:auto, agnes:agnes-3.0-flash", retries=3)
    calls = []

    def fake_post(entry, path, payload, timeout=None):
        calls.append((entry.label(), path, payload.get("model")))
        if entry.provider == "chat2api":
            raise ai_providers.ProviderRequestError("HTTP 502 upstream timeout", status_code=502)
        return _chat_ok("你好")

    monkeypatch.setattr(ai_providers, "post_json", fake_post)
    text = ai_client.ai_generate_text("sys", "user", purpose="test")
    assert text == "你好"
    assert [c[0] for c in calls] == ["chat2api:auto"] * 3 + ["agnes:agnes-3.0-flash"]
    assert all(c[1] == "/chat/completions" for c in calls)
    assert ai_client.get_last_used("text") == {
        "provider": "agnes",
        "model": "agnes-3.0-flash",
        "label": "agnes:agnes-3.0-flash",
    }


def test_text_chain_non_retryable_switches_immediately(monkeypatch):
    _configure(monkeypatch, providers=TWO_PROVIDERS, text_chain="chat2api:auto, agnes:agnes-2.5-flash", retries=3)
    calls = []

    def fake_post(entry, path, payload, timeout=None):
        calls.append(entry.label())
        if entry.provider == "chat2api":
            raise ai_providers.ProviderRequestError("HTTP 401 invalid key", status_code=401, non_retryable=True)
        return _chat_ok("ok")

    monkeypatch.setattr(ai_providers, "post_json", fake_post)
    assert ai_client.ai_generate_text("s", "u") == "ok"
    assert calls == ["chat2api:auto", "agnes:agnes-2.5-flash"]


def test_text_chain_policy_rejection_switches_immediately(monkeypatch):
    _configure(monkeypatch, providers=TWO_PROVIDERS, text_chain="chat2api:auto, agnes:agnes-2.5-flash", retries=3)
    calls = []

    def fake_post(entry, path, payload, timeout=None):
        calls.append(entry.label())
        if entry.provider == "chat2api":
            raise ai_providers.ProviderRequestError("content_filter triggered by request", status_code=500)
        return _chat_ok("安全内容")

    monkeypatch.setattr(ai_providers, "post_json", fake_post)
    assert ai_client.ai_generate_text("s", "u") == "安全内容"
    assert calls == ["chat2api:auto", "agnes:agnes-2.5-flash"]


def test_text_chain_model_param_only_overrides_first_entry(monkeypatch):
    _configure(monkeypatch, providers=TWO_PROVIDERS, text_chain="chat2api:auto, agnes:agnes-3.0-flash", retries=1)
    seen = []

    def fake_post(entry, path, payload, timeout=None):
        seen.append(payload.get("model"))
        if entry.provider == "chat2api":
            raise ai_providers.ProviderRequestError("HTTP 503", status_code=503)
        return _chat_ok("x")

    monkeypatch.setattr(ai_providers, "post_json", fake_post)
    ai_client.ai_generate_text("s", "u", model="gpt-6")
    assert seen == ["gpt-6", "agnes-3.0-flash"]


def test_text_chain_all_fail_raises_with_labels(monkeypatch):
    _configure(monkeypatch, providers=TWO_PROVIDERS, text_chain="chat2api:auto, agnes:agnes-3.0-flash", retries=2)
    calls = []

    def fake_post(entry, path, payload, timeout=None):
        calls.append(entry.label())
        raise ai_providers.ProviderRequestError(f"HTTP 500 {entry.provider} down", status_code=500)

    monkeypatch.setattr(ai_providers, "post_json", fake_post)
    with pytest.raises(ai_client.AIClientError) as excinfo:
        ai_client.ai_generate_text("s", "u", purpose="seo")
    assert len(calls) == 4
    message = str(excinfo.value)
    assert "chat2api:auto" in message and "agnes:agnes-3.0-flash" in message


def test_text_chain_empty_entries_raises_config_error(monkeypatch):
    _configure(monkeypatch, providers=TWO_PROVIDERS, text_chain="ghost:only")
    with pytest.raises(ai_client.AIClientError):
        ai_client.ai_generate_text("s", "u")


def test_text_chain_invalid_config_raises(monkeypatch):
    _configure(monkeypatch, providers=TWO_PROVIDERS, text_chain="bad-entry-no-colon")
    with pytest.raises(ai_client.AIClientError) as excinfo:
        ai_client.ai_generate_text("s", "u")
    assert "配置" in str(excinfo.value)


# ---------------------------------------------------------------------------
# 生图链
# ---------------------------------------------------------------------------

def test_image_chain_openai_images_url(monkeypatch, tmp_path):
    _configure(monkeypatch, providers=TWO_PROVIDERS, image_chain="agnes:agnes-image-2.5-flash", retries=1)
    posted = []

    def fake_post(entry, path, payload, timeout=None):
        posted.append((entry.label(), path, payload))
        return {"data": [{"url": "https://cdn.example/out.png"}]}

    def fake_download(entry, url, timeout=None):
        assert entry.provider == "agnes"
        assert url == "https://cdn.example/out.png"
        return _png_bytes()

    monkeypatch.setattr(ai_providers, "post_json", fake_post)
    monkeypatch.setattr(ai_providers, "download_url_bytes", fake_download)
    out = tmp_path / "cover.jpg"
    result = ai_client.ai_generate_image("a fox reading", str(out))
    assert result["success"] is True
    assert out.exists() and out.stat().st_size > 0
    assert result["provider"] == "agnes"
    assert result["provider_model"] == "agnes:agnes-image-2.5-flash"
    assert result["model"] == "agnes-image-2.5-flash"
    assert result["url"] == "https://cdn.example/out.png"
    label, path, payload = posted[0]
    assert label == "agnes:agnes-image-2.5-flash"
    assert path == "/images/generations"
    assert payload["model"] == "agnes-image-2.5-flash"
    assert payload["n"] == 1 and payload["response_format"] == "url"
    with Image.open(out) as img:
        assert img.format == "JPEG"


def test_image_chain_chat_markdown_success(monkeypatch, tmp_path):
    _configure(monkeypatch, providers=TWO_PROVIDERS, image_chain="chat2api:gpt-image-2.6", retries=1)
    posted = []

    def fake_post(entry, path, payload, timeout=None):
        posted.append((entry.label(), path))
        return _chat_ok("![cover](https://img.example/chat.png)")

    monkeypatch.setattr(ai_providers, "post_json", fake_post)
    monkeypatch.setattr(ai_providers, "download_url_bytes", lambda entry, url, timeout=None: _png_bytes())
    out = tmp_path / "cover.jpg"
    result = ai_client.ai_generate_image("a fox", str(out))
    assert result["success"] is True
    assert posted == [("chat2api:gpt-image-2.6", "/chat/completions")]
    assert result["provider_model"] == "chat2api:gpt-image-2.6"
    assert result["url"] == "https://img.example/chat.png"


def test_image_chain_policy_rejection_switches_with_trace(monkeypatch, tmp_path):
    _configure(
        monkeypatch,
        providers=TWO_PROVIDERS,
        image_chain="chat2api:gpt-image-2.6, agnes:agnes-image-2.5-flash",
        retries=3,
    )
    calls = []

    def fake_post(entry, path, payload, timeout=None):
        calls.append(entry.label())
        if entry.provider == "chat2api":
            raise ai_providers.ProviderRequestError(
                "Your request was rejected as a result of our safety system (content policy)",
                status_code=400,
            )
        return {"data": [{"url": "https://cdn.example/ok.png"}]}

    monkeypatch.setattr(ai_providers, "post_json", fake_post)
    monkeypatch.setattr(ai_providers, "download_url_bytes", lambda entry, url, timeout=None: _png_bytes())
    out = tmp_path / "cover.jpg"
    result = ai_client.ai_generate_image("unsafe prompt", str(out))
    assert result["success"] is True
    assert calls == ["chat2api:gpt-image-2.6", "agnes:agnes-image-2.5-flash"]  # 未重试被拒入口
    assert len(result["trace"]) == 1
    assert result["trace"][0]["provider"] == "chat2api"
    assert result["trace"][0]["policy"] is True
    assert result["policy_rejected"] is False  # 最终成功
    assert ai_client.get_last_used("image")["label"] == "agnes:agnes-image-2.5-flash"


def test_image_chain_all_fail_returns_dict(monkeypatch, tmp_path):
    _configure(
        monkeypatch,
        providers=TWO_PROVIDERS,
        image_chain="chat2api:gpt-image-2.6, agnes:agnes-image-2.5-flash",
        retries=2,
    )
    calls = []

    def fake_post(entry, path, payload, timeout=None):
        calls.append(entry.label())
        if entry.provider == "chat2api":
            raise ai_providers.ProviderRequestError("HTTP 503 busy", status_code=503)
        raise ai_providers.ProviderRequestError(
            "blocked by moderation", status_code=400, non_retryable=True
        )

    monkeypatch.setattr(ai_providers, "post_json", fake_post)
    out = tmp_path / "cover.jpg"
    result = ai_client.ai_generate_image("prompt", str(out))
    assert result["success"] is False
    assert not out.exists()
    assert calls == ["chat2api:gpt-image-2.6"] * 2 + ["agnes:agnes-image-2.5-flash"]
    assert len(result["trace"]) == 3
    assert result["policy_rejected"] is True
    assert result["provider"] == "agnes"
    assert "moderation" in result["error"]


def test_image_chain_all_entries_unknown_returns_failure_without_raising(monkeypatch, tmp_path):
    _configure(monkeypatch, providers=TWO_PROVIDERS, image_chain="ghost:model-x")

    def _no_network(*args, **kwargs):
        raise AssertionError("入口全部无效时不应发起网络请求")

    monkeypatch.setattr(ai_providers, "post_json", _no_network)
    result = ai_client.ai_generate_image("p", str(tmp_path / "c.jpg"))
    assert result["success"] is False
    assert result["trace"] == []
    assert "AI_IMAGE_CHAIN" in result["error"]


def test_image_empty_chain_falls_back_to_legacy_default(monkeypatch):
    """未配置生图链但旧字段有 key 时沿用旧字段（兼容旧部署），模型为空则回落默认 gpt-image-2.6。"""
    _configure(monkeypatch, providers=TWO_PROVIDERS, image_chain="", AI_API_KEY="sk-legacy")
    entries, problems = ai_providers.resolve_entries("image")
    assert problems == []
    assert [(e.provider, e.model, e.legacy) for e in entries] == [
        ("default", "gpt-image-2.6", True)
    ]


def test_legacy_without_api_key_reports_no_channel(monkeypatch):
    """旧字段 AI_API_KEY 为空且未配置链时，明确判定“没有可用通道”，不再产出必然 401 的默认链。"""
    _configure(monkeypatch, providers=TWO_PROVIDERS, text_chain="", image_chain="", AI_API_KEY="")
    entries, problems = ai_providers.resolve_entries("text")
    assert entries == []
    assert problems and "AI_API_KEY" in problems[0]
    entries2, problems2 = ai_providers.resolve_entries("image")
    assert entries2 == [] and problems2


# ---------------------------------------------------------------------------
# 文本链 / 生图链独立
# ---------------------------------------------------------------------------

def test_text_and_image_chains_are_independent(monkeypatch, tmp_path):
    # 只配置生图链：文本走旧字段（provider=default），图片走新链（agnes）
    _configure(
        monkeypatch,
        providers=TWO_PROVIDERS,
        image_chain="agnes:agnes-image-2.5-flash",
        retries=1,
        AI_API_BASE_URL="http://legacy.local/v1",
        AI_API_KEY="sk-legacy",
        AI_TEXT_MODEL="legacy-text",
        AI_TEXT_MODEL_FALLBACK="",
    )
    calls = []

    def fake_post(entry, path, payload, timeout=None):
        calls.append((entry.label(), path))
        if path == "/images/generations":
            return {"data": [{"url": "https://cdn.example/i.png"}]}
        return _chat_ok("文本正常")

    monkeypatch.setattr(ai_providers, "post_json", fake_post)
    monkeypatch.setattr(ai_providers, "download_url_bytes", lambda entry, url, timeout=None: _png_bytes())

    assert ai_client.ai_generate_text("s", "u") == "文本正常"
    result = ai_client.ai_generate_image("p", str(tmp_path / "c.jpg"))
    assert result["success"] is True
    assert calls == [
        ("default:legacy-text", "/chat/completions"),
        ("agnes:agnes-image-2.5-flash", "/images/generations"),
    ]
    # 文本链未受生图链影响：AI_TEXT_CHAIN 仍为空 → 入口为 default
    text_entries, _ = ai_providers.resolve_entries("text")
    assert [e.label() for e in text_entries] == ["default:legacy-text"]
    image_entries, _ = ai_providers.resolve_entries("image")
    assert [e.label() for e in image_entries] == ["agnes:agnes-image-2.5-flash"]


# ---------------------------------------------------------------------------
# 解析与探测
# ---------------------------------------------------------------------------

def test_parse_json_object_strips_escape_wrapper():
    raw = '<escape>{"title": "夜间书房", "tags": ["悬疑"]}</escape>'
    assert ai_client.parse_json_object(raw) == {"title": "夜间书房", "tags": ["悬疑"]}
    fenced = '```json\n<escape>{"a": 1}</escape>\n```'
    assert ai_client.parse_json_object(fenced) == {"a": 1}
    plain = '前言 <escape>{"b": 2}</escape> 后记'
    assert ai_client.parse_json_object(plain) == {"b": 2}


def test_probe_ai_entry(monkeypatch, tmp_path):
    _configure(monkeypatch, providers=TWO_PROVIDERS, text_chain="chat2api:auto",
               image_chain="agnes:agnes-image-2.5-flash", retries=1)
    calls = []

    def fake_post(entry, path, payload, timeout=None):
        calls.append((entry.label(), path))
        if path == "/images/generations":
            return {"data": [{"url": "https://cdn.example/probe.png"}]}
        return _chat_ok("收到")

    monkeypatch.setattr(ai_providers, "post_json", fake_post)
    monkeypatch.setattr(ai_providers, "download_url_bytes", lambda entry, url, timeout=None: _png_bytes())

    text_probe = ai_client.probe_ai_entry("chat2api", "auto", kind="text")
    assert text_probe["success"] is True
    assert "收到" in text_probe["detail"]
    assert text_probe["provider"] == "chat2api" and text_probe["model"] == "auto"

    image_probe = ai_client.probe_ai_entry("agnes", "agnes-image-2.5-flash", kind="image")
    assert image_probe["success"] is True
    assert "生成图片成功" in image_probe["detail"]

    unknown = ai_client.probe_ai_entry("nobody", "m", kind="text")
    assert unknown["success"] is False
    assert "nobody" in unknown["error"]


def test_probe_ai_entry_reports_failure(monkeypatch):
    _configure(monkeypatch, providers=TWO_PROVIDERS, retries=1)

    def fake_post(entry, path, payload, timeout=None):
        raise ai_providers.ProviderRequestError("HTTP 401 unauthorized", status_code=401, non_retryable=True)

    monkeypatch.setattr(ai_providers, "post_json", fake_post)
    result = ai_client.probe_ai_entry("chat2api", "auto", kind="text")
    assert result["success"] is False
    assert "401" in result["error"]
    assert result["elapsed"] >= 0


# ---------------------------------------------------------------------------
# ModelScope 异步生图协议（modelscope-async）
# ---------------------------------------------------------------------------

MS_PROVIDERS = {
    "modelscope": {
        "base_url": "https://api-inference.modelscope.cn/v1",
        "api_key": "ms-test",
        "text_api": "openai-chat",
        "image_api": "modelscope-async",
        "image_size": "1280x720",
    },
    "agnes": {
        "base_url": "https://apihub.agnes-ai.com/v1",
        "api_key": "sk-agnes",
        "text_api": "openai-chat",
        "image_api": "openai-images",
    },
}


def test_parse_providers_modelscope_alias_and_image_size():
    providers = ai_providers.parse_providers(json.dumps({
        "ms": {"base_url": "https://api-inference.modelscope.cn/v1", "api_key": "k",
               "image_api": "modelscope", "imageSize": "1280x720"},
    }))
    p = providers["ms"]
    assert p.image_api == ai_providers.IMAGE_API_MODELSCOPE_ASYNC
    assert p.image_size == "1280x720"
    assert p.chain_entry("Qwen/Qwen-Image-2.1").image_size == "1280x720"


def test_image_chain_modelscope_async_polls_task(monkeypatch, tmp_path):
    _configure(monkeypatch, providers=MS_PROVIDERS, image_chain="modelscope:Qwen/Qwen-Image-2.1", retries=1)
    posts, gets = [], []

    def fake_post(entry, path, payload, timeout=None, extra_headers=None):
        posts.append((entry.label(), path, dict(payload), dict(extra_headers or {})))
        return {"task_status": "PENDING", "task_id": "task-abc"}

    polls = iter([
        {"task_status": "RUNNING"},
        {"task_status": "SUCCEED", "output_images": ["https://oss.example/out.png"]},
    ])

    def fake_get(entry, path, timeout=None, extra_headers=None):
        gets.append((path, dict(extra_headers or {})))
        return next(polls)

    monkeypatch.setattr(ai_providers, "post_json", fake_post)
    monkeypatch.setattr(ai_providers, "get_json", fake_get)
    monkeypatch.setattr(ai_providers, "download_url_bytes", lambda entry, url, timeout=None: _png_bytes())
    out = tmp_path / "cover.jpg"
    result = ai_client.ai_generate_image("a fox reading", str(out))
    assert result["success"] is True
    assert out.exists() and out.stat().st_size > 0
    assert result["provider_model"] == "modelscope:Qwen/Qwen-Image-2.1"
    assert result["url"] == "https://oss.example/out.png"
    assert posts == [(
        "modelscope:Qwen/Qwen-Image-2.1",
        "/images/generations",
        {"model": "Qwen/Qwen-Image-2.1", "prompt": "a fox reading", "size": "1280x720"},
        {"X-ModelScope-Async-Mode": "true"},
    )]
    assert gets == [("/tasks/task-abc", {"X-ModelScope-Task-Type": "image_generation"})] * 2


def test_image_chain_modelscope_submit_returns_images_directly(monkeypatch, tmp_path):
    _configure(monkeypatch, providers=MS_PROVIDERS, image_chain="modelscope:Qwen/Qwen-Image-2.1", retries=1)

    def fake_post(entry, path, payload, timeout=None, extra_headers=None):
        return {"task_status": "SUCCEED", "output_images": ["https://oss.example/direct.png"]}

    def fake_get(*args, **kwargs):
        raise AssertionError("提交响应已带图片时不应再轮询")

    monkeypatch.setattr(ai_providers, "post_json", fake_post)
    monkeypatch.setattr(ai_providers, "get_json", fake_get)
    monkeypatch.setattr(ai_providers, "download_url_bytes", lambda entry, url, timeout=None: _png_bytes())
    out = tmp_path / "cover.jpg"
    result = ai_client.ai_generate_image("p", str(out))
    assert result["success"] is True
    assert result["url"] == "https://oss.example/direct.png"


def test_image_chain_modelscope_failed_task_switches(monkeypatch, tmp_path):
    _configure(
        monkeypatch,
        providers=MS_PROVIDERS,
        image_chain="modelscope:Qwen/Qwen-Image-2.1, agnes:agnes-image-2.5-flash",
        retries=3,
    )
    calls = []

    def fake_post(entry, path, payload, timeout=None, extra_headers=None):
        calls.append(entry.label())
        if entry.provider == "modelscope":
            return {"task_id": "task-bad"}
        return {"data": [{"url": "https://cdn.example/ok.png"}]}

    def fake_get(entry, path, timeout=None, extra_headers=None):
        calls.append("poll")
        return {"task_status": "FAILED", "message": "request blocked by content moderation"}

    monkeypatch.setattr(ai_providers, "post_json", fake_post)
    monkeypatch.setattr(ai_providers, "get_json", fake_get)
    monkeypatch.setattr(ai_providers, "download_url_bytes", lambda entry, url, timeout=None: _png_bytes())
    out = tmp_path / "cover.jpg"
    result = ai_client.ai_generate_image("unsafe prompt", str(out))
    assert result["success"] is True
    # 审核失败立即切换（不重试 modelscope 入口）
    assert calls == ["modelscope:Qwen/Qwen-Image-2.1", "poll", "agnes:agnes-image-2.5-flash"]
    assert len(result["trace"]) == 1
    assert result["trace"][0]["policy"] is True
    assert "moderation" in result["trace"][0]["error"]


def test_request_json_passes_extra_headers_and_method(monkeypatch):
    entry = ai_providers.ProviderConfig(
        name="ms", base_url="https://api-inference.modelscope.cn/v1", api_key="ms-test",
        image_api="modelscope-async", image_size="1280x720",
    ).chain_entry("Qwen/Qwen-Image-2.1")
    calls = []

    class _Resp:
        status_code = 200
        text = ""

        def json(self):
            return {"ok": True}

    def fake_post(url, headers=None, json=None, timeout=None, proxies=None):
        calls.append(("POST", url, headers))
        return _Resp()

    def fake_get(url, headers=None, timeout=None, proxies=None):
        calls.append(("GET", url, headers))
        return _Resp()

    monkeypatch.setattr(ai_providers.requests, "post", fake_post)
    monkeypatch.setattr(ai_providers.requests, "get", fake_get)

    assert ai_providers.post_json(
        entry, "/images/generations", {"a": 1}, extra_headers={"X-ModelScope-Async-Mode": "true"}
    ) == {"ok": True}
    assert ai_providers.get_json(
        entry, "/tasks/1", extra_headers={"X-ModelScope-Task-Type": "image_generation"}
    ) == {"ok": True}
    assert calls[0][0] == "POST"
    assert calls[0][1] == "https://api-inference.modelscope.cn/v1/images/generations"
    assert calls[0][2]["X-ModelScope-Async-Mode"] == "true"
    assert calls[0][2]["Accept-Encoding"] == "identity"
    assert calls[0][2]["Authorization"] == "Bearer ms-test"
    assert calls[1][0] == "GET"
    assert calls[1][1] == "https://api-inference.modelscope.cn/v1/tasks/1"
    assert calls[1][2]["X-ModelScope-Task-Type"] == "image_generation"


# ---------------------------------------------------------------------------
# openai-images 可选参数：image_size（size）与 watermark
# ---------------------------------------------------------------------------

SENSE_PROVIDERS = {
    "sensenova": {
        "base_url": "https://token.sensenova.cn/v1",
        "api_key": "sk-sense",
        "text_api": "openai-chat",
        "image_api": "openai-images",
        "image_size": "1536x864",
        "watermark": False,
    },
    "agnes": {
        "base_url": "https://apihub.agnes-ai.com/v1",
        "api_key": "sk-agnes",
        "text_api": "openai-chat",
        "image_api": "openai-images",
    },
}


def test_parse_providers_watermark_variants():
    providers = ai_providers.parse_providers(json.dumps({
        "a": {"base_url": "https://a/v1", "watermark": False},
        "b": {"base_url": "https://b/v1", "watermark": "false"},
        "c": {"base_url": "https://c/v1", "watermark": True},
        "d": {"base_url": "https://d/v1", "disable_watermark": "1"},
        "e": {"base_url": "https://e/v1"},
    }))
    assert providers["a"].watermark is False
    assert providers["b"].watermark is False
    assert providers["c"].watermark is True
    assert providers["d"].watermark is True
    assert providers["e"].watermark is None
    entry = providers["a"].chain_entry("sensenova-u1.6-lite")
    assert entry.watermark is False and entry.image_size == ""


def test_openai_images_passes_size_and_watermark(monkeypatch, tmp_path):
    _configure(monkeypatch, providers=SENSE_PROVIDERS, image_chain="sensenova:sensenova-u1.6-lite", retries=1)
    posted = []

    def fake_post(entry, path, payload, timeout=None):
        posted.append((entry.label(), path, dict(payload)))
        return {"data": [{"url": "https://cdn.example/sense.png"}]}

    monkeypatch.setattr(ai_providers, "post_json", fake_post)
    monkeypatch.setattr(ai_providers, "download_url_bytes", lambda entry, url, timeout=None: _png_bytes())
    out = tmp_path / "cover.jpg"
    result = ai_client.ai_generate_image("a fox reading", str(out))
    assert result["success"] is True
    assert result["provider_model"] == "sensenova:sensenova-u1.6-lite"
    label, path, payload = posted[0]
    assert path == "/images/generations"
    assert payload["model"] == "sensenova-u1.6-lite"
    assert payload["size"] == "1536x864"
    assert payload["watermark"] is False
    assert payload["response_format"] == "url"


def test_openai_images_omits_size_and_watermark_when_unset(monkeypatch, tmp_path):
    _configure(monkeypatch, providers=SENSE_PROVIDERS, image_chain="agnes:agnes-image-2.5-flash", retries=1)
    posted = []

    def fake_post(entry, path, payload, timeout=None):
        posted.append(dict(payload))
        return {"data": [{"url": "https://cdn.example/agnes.png"}]}

    monkeypatch.setattr(ai_providers, "post_json", fake_post)
    monkeypatch.setattr(ai_providers, "download_url_bytes", lambda entry, url, timeout=None: _png_bytes())
    result = ai_client.ai_generate_image("a fox reading", str(tmp_path / "cover.jpg"))
    assert result["success"] is True
    payload = posted[0]
    assert "size" not in payload
    assert "watermark" not in payload
