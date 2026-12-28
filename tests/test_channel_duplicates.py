"""频道新建 / 修改时的重复显示名、重复描述、重复代理检测与配置复用测试。"""

from datetime import datetime

import pytest

from backend.services import channel_service


def test_format_duplicate_message_lists_all_channels():
    msg = channel_service._format_duplicate_message({
        "proxy": [{"channel_name": "ch1"}, {"channel_name": "ch2"}],
        "description": [{"channel_name": "ch3"}],
    })
    assert "ch1、ch2" in msg and "代理" in msg
    assert "ch3" in msg and "描述" in msg


def test_create_channel_reports_proxy_and_description_duplicates(monkeypatch):
    proxy_rows = [{"channel_name": "old_proxy", "created_at": datetime(2026, 1, 2, 3, 4, 5)}]
    desc_rows = [{"channel_name": "old_desc", "created_at": datetime(2026, 1, 3, 4, 5, 6)}]

    def fake_fetch_all(query, params=()):
        text = str(query)
        if "COALESCE(proxy" in text:
            return proxy_rows
        if "COALESCE(description" in text:
            return desc_rows
        return []

    monkeypatch.setattr(channel_service, "fetch_all", fake_fetch_all)

    inserted = []

    def fake_fetch_one(query, params=()):
        if "lower(btrim(channel_name))" in str(query):
            return None  # 频道名唯一性检查：无同名频道
        inserted.append((query, params))
        return None

    monkeypatch.setattr(channel_service, "fetch_one", fake_fetch_one)

    with pytest.raises(channel_service.DuplicateChannelError) as exc_info:
        channel_service.create_channel(
            "new_ch", description="same desc", proxy="socks5://127.0.0.1:1080",
        )

    dups = exc_info.value.duplicates
    assert [c["channel_name"] for c in dups["proxy"]] == ["old_proxy"]
    assert [c["channel_name"] for c in dups["description"]] == ["old_desc"]
    assert isinstance(dups["proxy"][0]["created_at"], str)
    assert not inserted, "重复时不应执行插入"


def test_create_channel_description_only_duplicate(monkeypatch):
    monkeypatch.setattr(
        channel_service, "fetch_all",
        lambda query, params=(): [] if "COALESCE(proxy" in str(query) else [{"channel_name": "old_desc"}],
    )
    monkeypatch.setattr(
        channel_service, "fetch_one",
        lambda query, params=(): None if "lower(btrim(channel_name))" in str(query) else pytest.fail("不应插入"),
    )

    with pytest.raises(channel_service.DuplicateChannelError) as exc_info:
        channel_service.create_channel("new_ch", description="same desc", proxy="")

    assert exc_info.value.duplicates["proxy"] == []
    assert exc_info.value.duplicates["description"][0]["channel_name"] == "old_desc"


def test_create_channel_force_bypasses_duplicate_error(monkeypatch):
    monkeypatch.setattr(channel_service, "fetch_all", lambda *a, **k: [{"channel_name": "old"}])
    monkeypatch.setattr(
        channel_service, "fetch_one",
        lambda query, params=(): None if "lower(btrim(channel_name))" in str(query) else {"channel_name": "new_ch"},
    )
    monkeypatch.setattr(channel_service, "execute", lambda *a, **k: 1)
    monkeypatch.setattr(channel_service, "get_new_channel_defaults", lambda: {})

    row = channel_service.create_channel(
        "new_ch", description="d", proxy="socks5://127.0.0.1:1080", force=True,
    )
    assert row["channel_name"] == "new_ch"


def test_update_channel_proxy_duplicate_raises_structured_error(monkeypatch):
    monkeypatch.setattr(
        channel_service, "fetch_all",
        lambda query, params=(): [{"channel_name": "other"}] if "COALESCE(proxy" in str(query) else [],
    )
    with pytest.raises(channel_service.DuplicateChannelError) as exc_info:
        channel_service.update_channel("target", proxy="socks5://127.0.0.1:1080")

    assert exc_info.value.duplicates["proxy"][0]["channel_name"] == "other"
    assert exc_info.value.duplicates["display_name"] == []


def test_format_duplicate_message_includes_display_name():
    msg = channel_service._format_duplicate_message({
        "display_name": [{"channel_name": "ch9"}],
        "description": [],
        "proxy": [],
    })
    assert "ch9" in msg and "显示名" in msg


def test_create_channel_display_name_duplicate_raises(monkeypatch):
    def fake_fetch_all(query, params=()):
        text = str(query)
        if "COALESCE(display_name" in text:
            return [{"channel_name": "old_disp", "display_name": "同名显示", "has_client_secret": True}]
        return []

    monkeypatch.setattr(channel_service, "fetch_all", fake_fetch_all)
    monkeypatch.setattr(
        channel_service, "fetch_one",
        lambda query, params=(): None if "lower(btrim(channel_name))" in str(query) else pytest.fail("重复时不应插入"),
    )

    with pytest.raises(channel_service.DuplicateChannelError) as exc_info:
        channel_service.create_channel("new_ch", display_name="同名显示")

    dups = exc_info.value.duplicates
    assert [c["channel_name"] for c in dups["display_name"]] == ["old_disp"]
    assert dups["description"] == [] and dups["proxy"] == []
    assert "显示名" in str(exc_info.value) and "old_disp" in str(exc_info.value)


def _reuse_fakes(monkeypatch, *, src_secret, src_config, dup_rows_by_field=None):
    """构造复用来源频道场景下的 DB 假实现，返回捕获的插入参数。"""
    captured = {"insert_params": None, "config": None}

    def fake_fetch_all(query, params=()):
        text = str(query)
        rows = dup_rows_by_field or {}
        if "COALESCE(display_name" in text:
            return rows.get("display_name", [])
        if "COALESCE(description" in text:
            return rows.get("description", [])
        if "COALESCE(proxy" in text:
            return rows.get("proxy", [])
        return []

    def fake_fetch_one(query, params=()):
        text = str(query)
        if "lower(btrim(channel_name))" in text:
            return None  # 频道名唯一性检查：无同名频道
        if "SELECT channel_name, oauth_client_secret" in text:
            return {"channel_name": params[0], "oauth_client_secret": src_secret}
        if "INSERT INTO public.channels" in text:
            captured["insert_params"] = params
            return {"channel_name": params[0]}
        if "SELECT config_json FROM public.channel_configs" in text:
            return {"config_json": src_config} if src_config is not None else None
        raise AssertionError(f"unexpected query: {text}")

    def fake_execute(query, params=()):
        if "INSERT INTO public.channel_configs" in str(query):
            captured["config"] = params[1].obj
        return 1

    monkeypatch.setattr(channel_service, "fetch_all", fake_fetch_all)
    monkeypatch.setattr(channel_service, "fetch_one", fake_fetch_one)
    monkeypatch.setattr(channel_service, "execute", fake_execute)
    return captured


def test_create_channel_reuse_from_channel_copies_secret_and_config(monkeypatch):
    src_secret = {"installed": {"client_id": "src-client"}}
    src_config = {
        "TARGET_CATEGORY": "悬疑",
        "MAX_PROCESS_COUNT": 5,
        "YOUTUBE_CHANNEL_NAME": "src",
        "PROJECT_FLAG": "src",
        "YOUTUBE_UPLOAD_PROXIES": "socks5://old:1080",
        "AI_API_KEY": "global-key-should-be-dropped",
    }
    src_row = {"channel_name": "src", "display_name": "同名显示", "description": "同描述",
               "proxy": "socks5://1.2.3.4:1080", "has_client_secret": True}
    captured = _reuse_fakes(
        monkeypatch, src_secret=src_secret, src_config=src_config,
        dup_rows_by_field={"description": [src_row], "proxy": [src_row]},
    )

    row = channel_service.create_channel(
        "new_ch", display_name="新频道显示名", description="同描述",
        proxy="socks5://1.2.3.4:1080", reuse_from_channel="src",
    )

    assert row["channel_name"] == "new_ch"
    # channels 插入时沿用来源频道的 OAuth client_secret（Jsonb 位于第 4 个参数）
    assert captured["insert_params"][3].obj == src_secret
    cfg = captured["config"]
    assert cfg["TARGET_CATEGORY"] == "悬疑"
    assert cfg["MAX_PROCESS_COUNT"] == 5
    # 频道名 / 项目标记 / 代理自动绑定为新频道，不沿用来源频道
    assert cfg["YOUTUBE_CHANNEL_NAME"] == "new_ch"
    assert cfg["PROJECT_FLAG"] == "new_ch"
    assert cfg["YOUTUBE_UPLOAD_PROXIES"] == "socks5://1.2.3.4:1080"
    # 全局 Key 不写入频道配置
    assert "AI_API_KEY" not in cfg


def test_create_channel_reuse_keeps_explicit_client_secret(monkeypatch):
    src_secret = {"installed": {"client_id": "src-client"}}
    new_secret = {"installed": {"client_id": "new-client"}}
    captured = _reuse_fakes(monkeypatch, src_secret=src_secret, src_config={"MAX_PROCESS_COUNT": 3})

    channel_service.create_channel("new_ch", oauth_client_secret=new_secret, reuse_from_channel="src")

    assert captured["insert_params"][3].obj == new_secret


def test_create_channel_reuse_still_blocks_other_duplicate_channels(monkeypatch):
    src_row = {"channel_name": "src", "has_client_secret": False}
    other_row = {"channel_name": "other", "has_client_secret": False}
    _reuse_fakes(
        monkeypatch, src_secret=None, src_config=None,
        dup_rows_by_field={"display_name": [src_row], "description": [src_row],
                           "proxy": [src_row, other_row]},
    )

    with pytest.raises(channel_service.DuplicateChannelError) as exc_info:
        channel_service.create_channel(
            "new_ch", display_name="A", description="d",
            proxy="socks5://1.2.3.4:1080", reuse_from_channel="src",
        )

    dups = exc_info.value.duplicates
    # 来源频道本身不再拦截（描述/代理），但显示名不复用仍需确认；其他重复频道同样需 force 确认
    assert [c["channel_name"] for c in dups["proxy"]] == ["other"]
    assert [c["channel_name"] for c in dups["display_name"]] == ["src"]
    assert dups["description"] == []


def test_create_channel_reuse_still_blocks_duplicate_display_name_with_source(monkeypatch):
    """显示名不复用：即使复用来源频道，显示名与来源频道重复仍需 force 确认。"""
    src_row = {"channel_name": "src", "has_client_secret": False}
    _reuse_fakes(
        monkeypatch, src_secret=None, src_config=None,
        dup_rows_by_field={"display_name": [src_row], "description": [src_row],
                           "proxy": [src_row]},
    )

    with pytest.raises(channel_service.DuplicateChannelError) as exc_info:
        channel_service.create_channel(
            "new_ch", display_name="A", description="d",
            proxy="socks5://1.2.3.4:1080", reuse_from_channel="src",
        )

    dups = exc_info.value.duplicates
    assert [c["channel_name"] for c in dups["display_name"]] == ["src"]
    assert dups["description"] == [] and dups["proxy"] == []


def test_create_channel_reuse_source_without_config_falls_back_to_defaults(monkeypatch):
    captured = _reuse_fakes(monkeypatch, src_secret=None, src_config=None)
    monkeypatch.setattr(channel_service, "get_new_channel_defaults", lambda: {"MAX_PROCESS_COUNT": 7})

    channel_service.create_channel("new_ch", reuse_from_channel="src")

    cfg = captured["config"]
    assert cfg["YOUTUBE_CHANNEL_NAME"] == "new_ch"
    assert cfg["PROJECT_FLAG"] == "new_ch"
    assert cfg["MAX_PROCESS_COUNT"] == 7
    assert cfg["YOUTUBE_UPLOAD_PROXIES"] == ""
    assert captured["insert_params"][3] is None


def test_create_channel_reuse_source_missing_raises(monkeypatch):
    monkeypatch.setattr(channel_service, "fetch_one", lambda *a, **k: None)
    monkeypatch.setattr(channel_service, "fetch_all", lambda *a, **k: pytest.fail("不应查询重复"))

    with pytest.raises(ValueError) as exc_info:
        channel_service.create_channel("new_ch", reuse_from_channel="missing")

    assert not isinstance(exc_info.value, channel_service.DuplicateChannelError)
    assert "不存在" in str(exc_info.value)


def test_create_channel_reuse_self_rejected():
    with pytest.raises(ValueError) as exc_info:
        channel_service.create_channel("same", reuse_from_channel="same")
    assert "自身" in str(exc_info.value)


def test_create_channel_reuse_with_force_creates_directly(monkeypatch):
    """复用频道配置时前端自动带 force=true：即使显示名/代理与来源重复也直接创建，不再二次确认。"""
    src_row = {"channel_name": "src", "has_client_secret": False}
    _reuse_fakes(
        monkeypatch, src_secret=None, src_config={"MAX_PROCESS_COUNT": 3},
        dup_rows_by_field={"display_name": [src_row], "proxy": [src_row]},
    )
    monkeypatch.setattr(channel_service, "get_new_channel_defaults", lambda: {})

    row = channel_service.create_channel(
        "new_ch", display_name="同名显示", proxy="socks5://1.2.3.4:1080",
        reuse_from_channel="src", force=True,
    )
    assert row["channel_name"] == "new_ch"


# ── 频道名唯一性（不区分大小写、忽略首尾空格；force / 复用配置也不能绕过）──

def test_create_channel_rejects_existing_name_even_with_force(monkeypatch):
    monkeypatch.setattr(
        channel_service, "fetch_one",
        lambda query, params=(): {"channel_name": "Old_Ch"} if "lower(btrim(channel_name))" in str(query) else None,
    )
    monkeypatch.setattr(channel_service, "fetch_all", lambda *a, **k: pytest.fail("同名时不应继续检查重复配置"))

    with pytest.raises(ValueError) as exc_info:
        channel_service.create_channel("old_ch", force=True)

    assert not isinstance(exc_info.value, channel_service.DuplicateChannelError)
    assert "Old_Ch" in str(exc_info.value)
    assert "已存在" in str(exc_info.value) and "请换一个" in str(exc_info.value)


def test_create_channel_rejects_invalid_channel_name():
    with pytest.raises(ValueError):
        channel_service.create_channel("   ")
    with pytest.raises(ValueError):
        channel_service.create_channel("bad name")
    with pytest.raises(ValueError):
        channel_service.create_channel("bad/name")


def test_update_channel_rename_rejects_duplicate_name(monkeypatch):
    monkeypatch.setattr(
        channel_service, "fetch_one",
        lambda query, params=(): {"channel_name": "Other"} if "lower(btrim(channel_name))" in str(query) else None,
    )
    with pytest.raises(ValueError) as exc_info:
        channel_service.update_channel("cur", new_channel_name="other")
    assert "已存在" in str(exc_info.value) and "Other" in str(exc_info.value)


def test_api_create_channel_returns_409_with_swap_hint(monkeypatch):
    from fastapi import HTTPException
    from backend.api import channels as channels_api
    from backend.models.channel import ChannelCreate

    monkeypatch.setattr(
        channel_service, "find_channel_name_conflict",
        lambda name, exclude_channel=None: "my_ch",
    )
    with pytest.raises(HTTPException) as exc_info:
        channels_api.create_channel(ChannelCreate(channel_name="  MY_CH  "))

    assert exc_info.value.status_code == 409
    assert "my_ch" in exc_info.value.detail
    assert "已存在" in exc_info.value.detail and "请换一个" in exc_info.value.detail
