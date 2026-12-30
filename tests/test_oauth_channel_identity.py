"""授权后获取 YouTube 频道名、频道名校验与留空自动创建/去重逻辑测试。"""

from __future__ import annotations

import json
from types import SimpleNamespace

import pytest

from backend.services import oauth_service


# ── 纯函数：频道名匹配 / 规范化 ──────────────────────────────────────────────

def test_channel_titles_match_ignores_case_and_surrounding_spaces():
    assert oauth_service.channel_titles_match("雾隐书途", " 雾隐书途 ")
    assert oauth_service.channel_titles_match("MyChannel", "mychannel")
    assert not oauth_service.channel_titles_match("雾隐书途", "雾隐书图")


def test_derive_channel_name_keeps_valid_title():
    assert oauth_service.derive_channel_name_from_youtube_title("雾隐书途") == "雾隐书途"
    assert oauth_service.derive_channel_name_from_youtube_title("  MyChannel  ") == "MyChannel"
    assert oauth_service.derive_channel_name_from_youtube_title("") == ""


def test_derive_channel_name_sanitizes_spaces_and_slash():
    assert oauth_service.derive_channel_name_from_youtube_title("My Channel") == "My_Channel"
    assert oauth_service.derive_channel_name_from_youtube_title("  A   B  ") == "A_B"
    assert oauth_service.derive_channel_name_from_youtube_title("A/B") == "A-B"
    # 规范化后的名称必须通过系统频道名校验（无空白、无斜杠）
    assert oauth_service.validate_channel_name(
        oauth_service.derive_channel_name_from_youtube_title("My Audio / Book Channel")
    ) == "My_Audio_-_Book_Channel"


# ── 预授权发起：缺少 client_secret 时拒绝 ────────────────────────────────────

def test_start_pending_oauth_requires_client_secret(monkeypatch):
    monkeypatch.setattr(oauth_service, "get_channel", lambda name: None)
    monkeypatch.setattr(oauth_service, "get_oauth_client_secret", lambda name: None)
    with pytest.raises(ValueError) as exc_info:
        oauth_service.start_pending_oauth({"reuse_from_channel": "", "oauth_client_secret": None})
    assert "client_secret" in str(exc_info.value)


def test_start_pending_oauth_inherits_secret_from_reuse_source(monkeypatch):
    src_secret = {"installed": {"client_id": "cid", "client_secret": "sec"}}
    monkeypatch.setattr(
        oauth_service, "get_channel",
        lambda name: {"channel_name": name, "oauth_client_secret": src_secret} if name == "src" else None,
    )
    monkeypatch.setattr(oauth_service, "find_new_channel_duplicates", lambda **kwargs: {"display_name": [], "description": [], "proxy": []})
    inserted = []

    def fake_execute(query, params=()):
        inserted.append((str(query), params))
        return 1

    monkeypatch.setattr(oauth_service, "execute", fake_execute)
    monkeypatch.setattr(
        oauth_service, "_build_authorization_url",
        lambda secret, state: ("https://accounts.google.com/auth?state=" + state, "https://x/callback"),
    )

    res = oauth_service.start_pending_oauth({"reuse_from_channel": "src", "proxy": " socks5://127.0.0.1:1080 "})
    assert res["auth_url"].startswith("https://accounts.google.com/auth?state=")
    assert res["state"]
    assert inserted, "应写入 oauth_states"
    insert_params = inserted[0][1]
    assert insert_params[0] == res["state"]
    payload = insert_params[-1].obj
    assert payload["oauth_client_secret"] == src_secret
    assert payload["proxy"] == "socks5://127.0.0.1:1080"
    assert payload["force"] is False


def test_start_pending_oauth_rejects_duplicate_config_before_auth(monkeypatch):
    """显示名 / 描述 / 代理与其他频道重复时，应在发起授权前就抛出 DuplicateChannelError。"""
    from backend.services.channel_service import DuplicateChannelError

    secret = {"installed": {"client_id": "cid", "client_secret": "sec"}}
    dup_channel = {"channel_name": "已有频道", "proxy": "socks5h://127.0.0.1:1080"}
    monkeypatch.setattr(
        oauth_service, "find_new_channel_duplicates",
        lambda **kwargs: {"display_name": [], "description": [], "proxy": [dup_channel]},
    )
    executed = []
    monkeypatch.setattr(oauth_service, "execute", lambda *a, **k: executed.append(a) or 1)

    with pytest.raises(DuplicateChannelError) as exc_info:
        oauth_service.start_pending_oauth({
            "oauth_client_secret": secret,
            "proxy": "socks5h://127.0.0.1:1080",
        })
    assert "已有频道" in str(exc_info.value)
    assert exc_info.value.duplicates["proxy"][0]["channel_name"] == "已有频道"
    assert not executed, "重复配置未确认前不应写入 oauth_states"


def test_start_pending_oauth_force_allows_duplicate_config(monkeypatch):
    secret = {"installed": {"client_id": "cid", "client_secret": "sec"}}
    monkeypatch.setattr(
        oauth_service, "find_new_channel_duplicates",
        lambda **kwargs: {"display_name": [], "description": [], "proxy": [
            {"channel_name": "已有频道", "proxy": "socks5h://127.0.0.1:1080"}
        ]},
    )
    inserted = []
    monkeypatch.setattr(oauth_service, "execute", lambda query, params=(): inserted.append((str(query), params)) or 1)
    monkeypatch.setattr(
        oauth_service, "_build_authorization_url",
        lambda secret, state: ("https://accounts.google.com/auth?state=" + state, "https://x/callback"),
    )

    res = oauth_service.start_pending_oauth({
        "oauth_client_secret": secret,
        "proxy": "socks5h://127.0.0.1:1080",
        "force": True,
    })
    assert res["state"]
    assert inserted and inserted[0][1][-1].obj["force"] is True


def test_start_pending_oauth_rejects_malformed_proxy(monkeypatch):
    secret = {"installed": {"client_id": "cid", "client_secret": "sec"}}
    executed = []
    monkeypatch.setattr(oauth_service, "execute", lambda *a, **k: executed.append(a) or 1)
    with pytest.raises(ValueError) as exc_info:
        oauth_service.start_pending_oauth({
            "oauth_client_secret": secret,
            "proxy": "45.13.214.22:20302",
        })
    assert "代理地址格式" in str(exc_info.value)
    assert not executed


def test_validate_proxy_url_accepts_common_schemes():
    assert oauth_service.validate_proxy_url("") == ""
    assert oauth_service.validate_proxy_url(" socks5h://u:p@1.2.3.4:1080 ") == "socks5h://u:p@1.2.3.4:1080"
    assert oauth_service.validate_proxy_url("socks5://[2001:db8::1]:1080") == "socks5://[2001:db8::1]:1080"
    assert oauth_service.validate_proxy_url("http://127.0.0.1:7890") == "http://127.0.0.1:7890"
    with pytest.raises(ValueError):
        oauth_service.validate_proxy_url("socks5h://127.0.0.1")  # 缺端口
    with pytest.raises(ValueError):
        oauth_service.validate_proxy_url("127.0.0.1:1080")  # 缺协议


# ── pending 模式完成：自动创建 / 重复添加处理 ────────────────────────────────

class _FakeCredentials:
    def to_json(self):
        return json.dumps({"token": "access-token", "refresh_token": "refresh-token"})


class _FakeFlow:
    oauth2session = SimpleNamespace(proxies={})
    credentials = _FakeCredentials()

    @classmethod
    def from_client_config(cls, *args, **kwargs):
        return cls()

    def fetch_token(self, code=None):
        self.code = code


@pytest.fixture
def fake_flow(monkeypatch):
    import google_auth_oauthlib.flow as flow_mod

    monkeypatch.setattr(flow_mod, "Flow", _FakeFlow)
    return _FakeFlow


@pytest.fixture
def no_db(monkeypatch):
    """拦截凭证/状态写入与定时任务创建，避免测试触碰数据库。"""
    calls = {"upsert": [], "status": [], "ytid": [], "auto_task": []}
    monkeypatch.setattr(
        oauth_service, "_upsert_youtube_credentials",
        lambda name, token: calls["upsert"].append((name, token)),
    )
    monkeypatch.setattr(
        oauth_service, "update_oauth_status",
        lambda name, status: calls["status"].append((name, status)),
    )
    monkeypatch.setattr(
        oauth_service, "_save_youtube_channel_id",
        lambda name, ytid: calls["ytid"].append((name, ytid)),
    )
    from backend.services import scheduler_service

    monkeypatch.setattr(
        scheduler_service, "create_auto_task_for_channel",
        lambda name: calls["auto_task"].append(name) or {"schedule_id": 1},
    )
    return calls


def _pending_payload():
    return {
        "oauth_client_secret": {"installed": {"client_id": "cid"}},
        "reuse_from_channel": "",
        "proxy": "",
        "display_name": "",
        "description": "",
        "group_name": "",
    }


def test_pending_oauth_creates_channel_from_fetched_title(monkeypatch, fake_flow, no_db):
    monkeypatch.setattr(
        oauth_service, "_fetch_youtube_channel_identity",
        lambda token, proxy=None: {"channel_id": "UC123", "title": "雾隐书途"},
    )
    monkeypatch.setattr(oauth_service, "fetch_one", lambda query, params=(): None)
    monkeypatch.setattr(oauth_service, "find_channel_name_conflict", lambda name, exclude_channel=None: None)
    created = {}

    def fake_create(name, **kwargs):
        created["name"] = name
        created["kwargs"] = kwargs
        return {"channel_name": name}

    monkeypatch.setattr(oauth_service, "create_channel", fake_create)

    res = oauth_service._complete_pending_oauth("code-1", _pending_payload())
    assert res["created"] is True
    assert res["channel_name"] == "雾隐书途"
    assert res["actual_title"] == "雾隐书途"
    assert created["name"] == "雾隐书途"
    assert created["kwargs"]["proxy"] == ""
    assert no_db["upsert"] and no_db["upsert"][0][0] == "雾隐书途"
    assert no_db["status"] == [("雾隐书途", "authorized")]
    assert no_db["auto_task"] == ["雾隐书途"]


def test_pending_oauth_sanitizes_title_with_space(monkeypatch, fake_flow, no_db):
    monkeypatch.setattr(
        oauth_service, "_fetch_youtube_channel_identity",
        lambda token, proxy=None: {"channel_id": "UC777", "title": "My Story Channel"},
    )
    monkeypatch.setattr(oauth_service, "fetch_one", lambda query, params=(): None)
    monkeypatch.setattr(oauth_service, "find_channel_name_conflict", lambda name, exclude_channel=None: None)
    created = {}

    def fake_create(name, **kwargs):
        created["name"] = name
        created["kwargs"] = kwargs
        return {"channel_name": name}

    monkeypatch.setattr(oauth_service, "create_channel", fake_create)

    res = oauth_service._complete_pending_oauth("code-2", _pending_payload())
    assert res["created"] is True
    assert res["channel_name"] == "My_Story_Channel"
    assert created["name"] == "My_Story_Channel"
    # 标题被规范化时，显示名保留 YouTube 原始标题
    assert created["kwargs"]["display_name"] == "My Story Channel"
    assert "My_Story_Channel" in res["note"]


def test_pending_oauth_duplicate_same_youtube_channel_updates_existing(monkeypatch, fake_flow, no_db):
    monkeypatch.setattr(
        oauth_service, "_fetch_youtube_channel_identity",
        lambda token, proxy=None: {"channel_id": "UC123", "title": "雾隐书途"},
    )

    def fake_fetch_one(query, params=()):
        # 按 YouTube 频道 ID 查重无结果 → 走同名频道查重分支
        if "youtube_channel_id = %s" in str(query):
            return None
        return {"channel_name": "雾隐书途"}

    monkeypatch.setattr(oauth_service, "fetch_one", fake_fetch_one)
    monkeypatch.setattr(oauth_service, "find_channel_name_conflict", lambda name, exclude_channel=None: "雾隐书途")
    monkeypatch.setattr(oauth_service, "_resolve_existing_channel_identity", lambda name: "UC123")
    monkeypatch.setattr(oauth_service, "create_channel", lambda *a, **k: pytest.fail("重复添加不应创建新频道"))

    res = oauth_service._complete_pending_oauth("code-3", _pending_payload())
    assert res["created"] is False
    assert res["channel_name"] == "雾隐书途"
    assert "未重复创建" in res["note"]
    assert no_db["upsert"][0][0] == "雾隐书途"
    assert no_db["status"] == [("雾隐书途", "authorized")]
    assert no_db["auto_task"] == []


def test_pending_oauth_duplicate_by_youtube_id_with_different_name(monkeypatch, fake_flow, no_db):
    monkeypatch.setattr(
        oauth_service, "_fetch_youtube_channel_identity",
        lambda token, proxy=None: {"channel_id": "UC123", "title": "雾隐书途"},
    )

    def fake_fetch_one(query, params=()):
        if "youtube_channel_id = %s" in str(query):
            return {"channel_name": "old_name"}
        return None

    monkeypatch.setattr(oauth_service, "fetch_one", fake_fetch_one)
    monkeypatch.setattr(oauth_service, "find_channel_name_conflict", lambda name, exclude_channel=None: None)
    monkeypatch.setattr(oauth_service, "create_channel", lambda *a, **k: pytest.fail("同一 YouTube 频道不应重复创建"))

    res = oauth_service._complete_pending_oauth("code-4", _pending_payload())
    assert res["created"] is False
    assert res["channel_name"] == "old_name"
    assert no_db["upsert"][0][0] == "old_name"


def test_pending_oauth_same_name_different_youtube_channel_raises(monkeypatch, fake_flow, no_db):
    monkeypatch.setattr(
        oauth_service, "_fetch_youtube_channel_identity",
        lambda token, proxy=None: {"channel_id": "UC_NEW", "title": "雾隐书途"},
    )
    monkeypatch.setattr(oauth_service, "fetch_one", lambda query, params=(): None)
    monkeypatch.setattr(oauth_service, "find_channel_name_conflict", lambda name, exclude_channel=None: "雾隐书途")
    monkeypatch.setattr(oauth_service, "_resolve_existing_channel_identity", lambda name: "UC_OLD")
    monkeypatch.setattr(oauth_service, "create_channel", lambda *a, **k: pytest.fail("重名不同频道不应创建"))

    with pytest.raises(ValueError) as exc_info:
        oauth_service._complete_pending_oauth("code-5", _pending_payload())
    assert "重名" in str(exc_info.value)


def test_pending_oauth_reuses_cached_token_and_skips_code_exchange(monkeypatch, no_db):
    """payload 已缓存 token（上次重试前换取成功）时，不再用授权码重复换取。"""
    import google_auth_oauthlib.flow as flow_mod

    def fail_flow(*args, **kwargs):
        raise AssertionError("不应再次用授权码换取 token")

    monkeypatch.setattr(flow_mod, "Flow", type("_FailFlow", (), {"from_client_config": classmethod(fail_flow)}))
    payload = _pending_payload()
    payload["token"] = {"token": "cached-token", "refresh_token": "r-1"}
    seen = {}

    def fake_identity(token, proxy=None):
        seen["token"] = token
        return {"channel_id": "UC9", "title": "雾隐书途"}

    monkeypatch.setattr(oauth_service, "_fetch_youtube_channel_identity", fake_identity)
    monkeypatch.setattr(oauth_service, "fetch_one", lambda query, params=(): None)
    monkeypatch.setattr(oauth_service, "find_channel_name_conflict", lambda name, exclude_channel=None: None)
    monkeypatch.setattr(oauth_service, "create_channel", lambda name, **kwargs: {"channel_name": name})

    res = oauth_service._complete_pending_oauth("code-any", payload)
    assert res["created"] is True
    assert seen["token"]["token"] == "cached-token"


def test_pending_oauth_persists_state_until_success(monkeypatch, fake_flow, no_db):
    """换取 token 后写入 state；失败保留 state 便于重试，成功才删除。"""
    monkeypatch.setattr(
        oauth_service, "_fetch_youtube_channel_identity",
        lambda token, proxy=None: {"channel_id": "UC_NEW", "title": "雾隐书途"},
    )
    monkeypatch.setattr(oauth_service, "fetch_one", lambda query, params=(): None)
    monkeypatch.setattr(oauth_service, "find_channel_name_conflict", lambda name, exclude_channel=None: "雾隐书途")
    monkeypatch.setattr(oauth_service, "_resolve_existing_channel_identity", lambda name: "UC_OLD")
    saved = []
    monkeypatch.setattr(
        oauth_service, "_save_pending_state_payload",
        lambda state, payload: saved.append((state, payload)),
    )
    executed = []

    def fake_execute(query, params=()):
        executed.append((str(query), params))
        return 1

    monkeypatch.setattr(oauth_service, "execute", fake_execute)

    with pytest.raises(ValueError):
        oauth_service._complete_pending_oauth("code-x", _pending_payload(), state="st-1")
    assert saved and saved[0][0] == "st-1"
    assert saved[0][1]["token"]["token"] == "access-token"
    assert not any("DELETE" in query for query, _ in executed), "失败时不应删除 state"

    monkeypatch.setattr(oauth_service, "find_channel_name_conflict", lambda name, exclude_channel=None: None)
    monkeypatch.setattr(oauth_service, "create_channel", lambda name, **kwargs: {"channel_name": name})
    executed.clear()
    res = oauth_service._complete_pending_oauth("code-x", _pending_payload(), state="st-2")
    assert res["created"] is True
    assert any("DELETE FROM public.oauth_states" in query for query, _ in executed)
    assert executed[-1][1] == ("st-2",)


# ── channel 模式：授权后校验频道名 ───────────────────────────────────────────

def test_verify_channel_name_match_and_mismatch(monkeypatch):
    saved = []
    monkeypatch.setattr(
        oauth_service, "_fetch_youtube_channel_identity",
        lambda token, proxy=None: {"channel_id": "UC1", "title": "雾隐书途"},
    )
    monkeypatch.setattr(oauth_service, "_save_youtube_channel_id", lambda name, ytid: saved.append((name, ytid)))
    monkeypatch.setattr(oauth_service, "fetch_one", lambda query, params=(): None)
    monkeypatch.setattr(oauth_service, "find_channel_name_conflict", lambda name, exclude_channel=None: None)

    ok = oauth_service._verify_channel_name_against_youtube("雾隐书途", {"token": "t"}, {})
    assert ok["verified"] is True
    assert "name_mismatch" not in ok
    assert saved == [("雾隐书途", "UC1")]

    mismatch = oauth_service._verify_channel_name_against_youtube("雾隐书图", {"token": "t"}, {})
    assert mismatch["verified"] is False
    assert mismatch["name_mismatch"] is True
    assert mismatch["actual_title"] == "雾隐书途"
    assert mismatch["suggested_name"] == "雾隐书途"
    assert mismatch["conflict_channel"] == ""


def test_verify_channel_name_conflict_with_existing_channel(monkeypatch):
    monkeypatch.setattr(
        oauth_service, "_fetch_youtube_channel_identity",
        lambda token, proxy=None: {"channel_id": "UC1", "title": "雾隐书途"},
    )
    monkeypatch.setattr(oauth_service, "_save_youtube_channel_id", lambda name, ytid: None)
    monkeypatch.setattr(oauth_service, "fetch_one", lambda query, params=(): None)
    monkeypatch.setattr(oauth_service, "find_channel_name_conflict", lambda name, exclude_channel=None: "雾隐书途")

    res = oauth_service._verify_channel_name_against_youtube("雾隐书图", {"token": "t"}, {})
    assert res["name_mismatch"] is True
    assert res["suggested_name"] == ""
    assert res["conflict_channel"] == "雾隐书途"


def test_verify_channel_name_swallows_identity_fetch_error(monkeypatch):
    def boom(token, proxy=None):
        raise RuntimeError("network down")

    monkeypatch.setattr(oauth_service, "_fetch_youtube_channel_identity", boom)
    assert oauth_service._verify_channel_name_against_youtube("x", {"token": "t"}, {}) == {}


# ── 结果页跳转参数 ───────────────────────────────────────────────────────────

def test_result_redirect_url_carries_verification_params():
    from backend.api.oauth import _result_redirect_url

    url = _result_redirect_url({
        "channel_name": "雾隐书图",
        "verified": False,
        "name_mismatch": True,
        "actual_title": "雾隐书途",
        "suggested_name": "雾隐书途",
        "conflict_channel": "",
    })
    assert url.startswith("/oauth/success?")
    assert "channel=%E9%9B%BE%E9%9A%90%E4%B9%A6%E5%9B%BE" in url
    assert "name_mismatch=1" in url
    assert "suggested_name=" in url
    assert "verified=1" not in url

    created = _result_redirect_url({"channel_name": "新频道", "created": True, "verified": True, "note": "ok"})
    assert "created=1" in created and "verified=1" in created and "note=ok" in created
