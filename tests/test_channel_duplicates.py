"""频道新建 / 修改时的重复代理、重复描述检测测试。"""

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
    monkeypatch.setattr(channel_service, "fetch_one", lambda *a, **k: inserted.append(a))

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
    monkeypatch.setattr(channel_service, "fetch_one", lambda *a, **k: pytest.fail("不应插入"))

    with pytest.raises(channel_service.DuplicateChannelError) as exc_info:
        channel_service.create_channel("new_ch", description="same desc", proxy="")

    assert exc_info.value.duplicates["proxy"] == []
    assert exc_info.value.duplicates["description"][0]["channel_name"] == "old_desc"


def test_create_channel_force_bypasses_duplicate_error(monkeypatch):
    monkeypatch.setattr(channel_service, "fetch_all", lambda *a, **k: [{"channel_name": "old"}])
    monkeypatch.setattr(channel_service, "fetch_one", lambda *a, **k: {"channel_name": "new_ch"})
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
