"""频道管理 / 全局设置 一键导出与导入恢复测试。

覆盖：
  - 频道导出结构（频道 + 配置 + OAuth 密钥 + 凭证 + 运行时设置）
  - 频道导入去重：已存在同名频道跳过、文件内重复跳过、非法频道名失败、新频道恢复
  - 频道恢复时剔除全局配置 Key、补齐频道名/项目标记/代理、无凭证不标记已授权
  - 全局设置导出结构
  - 全局设置导入去重：文件内重复 key 以最后一项为准、覆盖已有值、未变化计数、非法项忽略
"""

from __future__ import annotations

from contextlib import contextmanager

import pytest

from backend.services import channel_service, config_service


# ---------------------------------------------------------------------------
# 频道导出
# ---------------------------------------------------------------------------

def test_export_all_channels_structure(monkeypatch):
    monkeypatch.setattr(channel_service, "fetch_all", lambda stmt, params=None: _export_rows(str(stmt)))

    data = channel_service.export_all_channels()

    assert data["format"] == channel_service.CHANNELS_BACKUP_FORMAT
    assert data["count"] == 2
    by_name = {c["channel_name"]: c for c in data["channels"]}
    ch = by_name["ch_a"]
    assert ch["display_name"] == "频道A"
    assert ch["description"] == "a@example.com"
    assert ch["group_name"] == "G1"
    assert ch["proxy"] == "socks5://1.2.3.4:1080"
    assert ch["is_active"] is True
    assert ch["oauth_status"] == "authorized"
    assert ch["last_auth_at"].startswith("2027-01-01T00:00:00")
    assert ch["oauth_client_secret"] == {"installed": {"client_id": "cid"}}
    assert ch["config"] == {"PROJECT_FLAG": "ch_a", "MAX_PROCESS_COUNT": 1}
    assert ch["credentials"] == {"refresh_token": "rt"}
    assert ch["runtime_settings"] == {"podcast_longform_show_playlist_id": "PL1"}
    # 无凭证/无配置的频道也要出现在导出里
    ch2 = by_name["ch_b"]
    assert ch2["credentials"] is None
    assert ch2["config"] == {}
    assert ch2["runtime_settings"] == {}


def _export_rows(sql_text: str):
    if "FROM public.channels" in sql_text:
        return [
            {
                "channel_name": "ch_a", "display_name": "频道A", "description": "a@example.com",
                "group_name": "G1", "proxy": "socks5://1.2.3.4:1080", "is_active": True,
                "oauth_status": "authorized", "last_auth_at": "2027-01-01T00:00:00+00:00",
                "youtube_channel_id": "UC1", "oauth_client_secret": {"installed": {"client_id": "cid"}},
            },
            {
                "channel_name": "ch_b", "display_name": "", "description": "",
                "group_name": "", "proxy": None, "is_active": False,
                "oauth_status": "pending", "last_auth_at": None,
                "youtube_channel_id": None, "oauth_client_secret": None,
            },
        ]
    if "FROM public.channel_configs" in sql_text:
        return [{"channel_name": "ch_a", "config_json": {"PROJECT_FLAG": "ch_a", "MAX_PROCESS_COUNT": 1}}]
    if "FROM public.youtube_credentials" in sql_text:
        return [{"channel_name": "ch_a", "token_json": {"refresh_token": "rt"}}]
    if "FROM public.channel_runtime_settings" in sql_text:
        return [{"channel_name": "ch_a", "setting_key": "podcast_longform_show_playlist_id", "setting_value": "PL1"}]
    return []


# ---------------------------------------------------------------------------
# 频道导入去重
# ---------------------------------------------------------------------------

def test_import_channels_dedup_and_restore(monkeypatch):
    existing = {"已存在频道"}
    restored = []

    monkeypatch.setattr(
        channel_service, "find_channel_name_conflict",
        lambda name, exclude_channel=None: name if name in existing else None,
    )
    monkeypatch.setattr(
        channel_service, "_restore_channel",
        lambda name, item: restored.append((name, item)),
    )

    payload = {
        "channels": [
            {"channel_name": "新频道1", "config": {}},
            {"channel_name": " 新频道1 "},           # 文件内重复（去空格后同名）
            {"channel_name": "已存在频道"},          # 数据库中已存在
            {"channel_name": "已存在频道"},          # 已存在 + 重复
            {"channel_name": "   "},                # 非法（空名）
            "not-a-dict",                           # 非法项
            {"channel_name": "新频道2"},
        ]
    }
    res = channel_service.import_channels(payload)

    assert [n for n, _ in restored] == ["新频道1", "新频道2"]
    assert res["total"] == 7
    assert res["imported"] == 2
    assert res["skipped_existing"] == 1
    assert res["skipped_duplicate"] == 2
    assert res["failed"] == 2
    assert res["skipped_existing_names"] == ["已存在频道"]
    assert res["skipped_duplicate_names"] == ["新频道1", "已存在频道"]
    assert {f["channel_name"] for f in res["failed_items"]} == {"#5", "#6"}


def test_import_channels_accepts_raw_list_and_rejects_bad_payload(monkeypatch):
    monkeypatch.setattr(channel_service, "find_channel_name_conflict", lambda *a, **k: None)
    restored = []
    monkeypatch.setattr(channel_service, "_restore_channel", lambda name, item: restored.append(name))

    res = channel_service.import_channels([{"channel_name": "裸数组频道"}])
    assert restored == ["裸数组频道"]
    assert res["imported"] == 1

    with pytest.raises(ValueError):
        channel_service.import_channels({"foo": "bar"})
    with pytest.raises(ValueError):
        channel_service.import_channels("not-json")


def test_import_channels_restore_failure_counted(monkeypatch):
    monkeypatch.setattr(channel_service, "find_channel_name_conflict", lambda *a, **k: None)

    def boom(name, item):
        raise RuntimeError("db down")

    monkeypatch.setattr(channel_service, "_restore_channel", boom)

    res = channel_service.import_channels({"channels": [{"channel_name": "ch_x"}]})
    assert res["imported"] == 0
    assert res["failed"] == 1
    assert res["failed_items"][0]["error"] == "db down"


class _FakeCursor:
    def __init__(self, log):
        self.log = log

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def execute(self, stmt, params=None):
        self.log.append((str(stmt), params))


class _FakeConn:
    def __init__(self, log):
        self.log = log

    def cursor(self):
        return _FakeCursor(self.log)


def _patch_fake_transaction(monkeypatch):
    log = []

    @contextmanager
    def fake_transaction():
        yield _FakeConn(log)

    monkeypatch.setattr(channel_service, "transaction", fake_transaction)
    monkeypatch.setattr(channel_service, "get_new_channel_defaults", lambda: {})
    return log


def test_restore_channel_strips_global_keys_and_fills_defaults(monkeypatch):
    log = _patch_fake_transaction(monkeypatch)

    channel_service._restore_channel("ch_x", {
        "channel_name": "ch_x",
        "display_name": "显示X",
        "description": "x@example.com",
        "proxy": " socks5://9.9.9.9:1080 ",
        "is_active": True,
        "oauth_status": "authorized",           # 但没有凭证 → 应回落 pending
        "config": {
            "MAX_PROCESS_COUNT": 3,             # 频道级 Key 保留
            "AI_API_KEY": "should-be-stripped", # 全局 Key 必须剔除
        },
        "credentials": None,
        "runtime_settings": {"podcast_longform_show_playlist_id": "PL9"},
    })

    assert len(log) == 3  # channels + channel_configs + runtime_settings（无凭证不插 credentials）
    ch_sql, ch_params = log[0]
    assert "INSERT INTO public.channels" in ch_sql
    assert ch_params[0] == "ch_x"
    assert ch_params[4] == "pending"
    assert ch_params[7] == "socks5://9.9.9.9:1080"

    cfg_sql, cfg_params = log[1]
    assert "INSERT INTO public.channel_configs" in cfg_sql
    cfg = cfg_params[1].obj if hasattr(cfg_params[1], "obj") else cfg_params[1]
    assert "AI_API_KEY" not in cfg
    assert cfg["MAX_PROCESS_COUNT"] == 3
    assert cfg["YOUTUBE_CHANNEL_NAME"] == "ch_x"
    assert cfg["PROJECT_FLAG"] == "ch_x"
    assert cfg["YOUTUBE_UPLOAD_PROXIES"] == "socks5://9.9.9.9:1080"

    rt_sql, rt_params = log[2]
    assert "channel_runtime_settings" in rt_sql
    assert rt_params == ("ch_x", "podcast_longform_show_playlist_id", "PL9")
    assert all("youtube_credentials" not in s for s, _ in log)


def test_restore_channel_with_credentials_and_empty_config(monkeypatch):
    log = _patch_fake_transaction(monkeypatch)

    channel_service._restore_channel("ch_y", {
        "channel_name": "ch_y",
        "oauth_status": "authorized",
        "config": {},
        "credentials": {"refresh_token": "rt-y"},
        "runtime_settings": {},
    })

    # channels + channel_configs（默认配置）+ youtube_credentials
    assert len(log) == 3
    assert log[0][1][4] == "authorized"
    cfg = log[1][1][1].obj if hasattr(log[1][1][1], "obj") else log[1][1][1]
    assert cfg["YOUTUBE_CHANNEL_NAME"] == "ch_y"
    assert "youtube_credentials" in log[2][0]


# ---------------------------------------------------------------------------
# 全局设置导出 / 导入
# ---------------------------------------------------------------------------

def test_export_global_settings_structure(monkeypatch):
    monkeypatch.setattr(config_service, "get_global_settings", lambda: [
        {"setting_key": "AI_API_KEY", "setting_value": "sk-1", "description": "AI Key", "is_secret": True},
        {"setting_key": "SKIP_EXISTING", "setting_value": "true", "description": None, "is_secret": False},
    ])

    data = config_service.export_global_settings()

    assert data["format"] == config_service.GLOBAL_SETTINGS_BACKUP_FORMAT
    assert data["count"] == 2
    assert data["settings"][0] == {"key": "AI_API_KEY", "value": "sk-1", "description": "AI Key", "is_secret": True}
    assert data["settings"][1] == {"key": "SKIP_EXISTING", "value": "true", "is_secret": False}


def test_import_global_settings_dedup_and_counts(monkeypatch):
    saved = []

    monkeypatch.setattr(config_service, "get_global_settings_map", lambda keys=None: {
        "SKIP_EXISTING": "true",
        "AI_TEXT_MODEL": "old-model",
    })
    monkeypatch.setattr(
        config_service, "save_global_setting",
        lambda key, value, description=None, is_secret=None: saved.append((key, value, description, is_secret)),
    )

    payload = {
        "settings": [
            {"key": "SKIP_EXISTING", "value": "true"},          # 未变化
            {"key": "AI_TEXT_MODEL", "value": "new-model"},     # 更新
            {"key": "NEW_KEY", "value": "1"},                   # 新增
            {"key": "NEW_KEY", "value": "2"},                   # 文件内重复 → 以最后一项为准
            {"key": "", "value": "x"},                          # 非法 → 忽略
            "bad-item",                                         # 非法 → 忽略
        ]
    }
    res = config_service.import_global_settings(payload)

    assert res["total"] == 6
    assert res["unique"] == 3
    assert res["created"] == 1
    assert res["updated"] == 1
    assert res["unchanged"] == 1
    assert res["skipped_invalid"] == 2
    assert res["imported"] == 2
    assert saved == [
        ("AI_TEXT_MODEL", "new-model", None, None),
        ("NEW_KEY", "2", None, None),
    ]


def test_import_global_settings_accepts_mapping_and_list(monkeypatch):
    saved = []
    monkeypatch.setattr(config_service, "get_global_settings_map", lambda keys=None: {})
    monkeypatch.setattr(
        config_service, "save_global_setting",
        lambda key, value, description=None, is_secret=None: saved.append((key, value)),
    )

    res = config_service.import_global_settings({"settings": {"A": "1", "B": 2}})
    assert res["created"] == 2
    assert ("A", "1") in saved and ("B", "2") in saved

    saved.clear()
    res2 = config_service.import_global_settings([{"key": "C", "value": "3"}])
    assert res2["created"] == 1
    assert saved == [("C", "3")]

    with pytest.raises(ValueError):
        config_service.import_global_settings({"nope": 1})


def test_import_global_settings_records_errors(monkeypatch):
    monkeypatch.setattr(config_service, "get_global_settings_map", lambda keys=None: {})

    def fail(key, value, description=None, is_secret=None):
        raise RuntimeError("boom")

    monkeypatch.setattr(config_service, "save_global_setting", fail)

    res = config_service.import_global_settings({"settings": [{"key": "X", "value": "1"}]})
    assert res["imported"] == 0
    assert res["errors"] == [{"key": "X", "error": "boom"}]
