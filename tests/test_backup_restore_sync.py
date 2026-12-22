"""备份/恢复与当前代码同步性的纯逻辑单测。"""

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
BACKUP_DIR = ROOT / "supabase_backup"
if str(BACKUP_DIR) not in sys.path:
    sys.path.insert(0, str(BACKUP_DIR))

import ops  # noqa: E402


def test_key_tables_include_recent_business_tables():
    assert "channel_runtime_settings" in ops.KEY_TABLES
    assert "channel_view_snapshots" in ops.KEY_TABLES
    assert "scheduled_tasks" in ops.KEY_TABLES
    assert "hf_worker_stats" in ops.KEY_TABLES
    # 新表异常为空时需要触发恢复后回滚保护
    assert "channel_runtime_settings" in ops.CRITICAL_TABLES
    assert "channel_view_snapshots" in ops.CRITICAL_TABLES


def test_config_backup_covers_schedule_and_env():
    assert "b2_schedule.json" in ops.CONFIG_BACKUP_NAMES
    assert ops.CONFIG_BACKUP_RELPATHS["b2_schedule.json"] == "backups/b2_schedule.json"
    assert set(ops.REQUIRED_ENV_KEYS) >= {
        "POSTGRES_PASSWORD", "SECRET_KEY", "APP_PASSWORD",
        "RELAY_API_KEY", "RELAY_WEB_PASSWORD",
    }


def test_merge_required_env_keeps_backup_and_fills_missing_from_current():
    backup = (
        b"POSTGRES_PASSWORD=new\nSECRET_KEY=abc\nAPP_PASSWORD=pwd\n"
        b"RELAY_API_KEY=\n"
    )
    current = (
        b"POSTGRES_PASSWORD=old\nSECRET_KEY=oldsec\nAPP_PASSWORD=oldpwd\n"
        b"RELAY_API_KEY=current_key\nRELAY_WEB_PASSWORD=current_relay_pwd\n"
    )
    merged, warnings = ops._merge_required_env(backup, current)
    text = merged.decode("utf-8")
    # 备份中已有的有效值不被覆盖
    assert "POSTGRES_PASSWORD=new" in text
    assert "SECRET_KEY=abc" in text
    # 缺失/为空的键用当前 VPS .env 补齐
    assert "RELAY_API_KEY=current_key" in text
    assert "RELAY_WEB_PASSWORD=current_relay_pwd" in text
    assert "RELAY_API_KEY=\n" not in text
    assert any("RELAY_API_KEY" in w for w in warnings)
    assert any("RELAY_WEB_PASSWORD" in w for w in warnings)


def test_merge_required_env_warns_when_nowhere_to_fill():
    backup = b"POSTGRES_PASSWORD=p\nSECRET_KEY=s\nAPP_PASSWORD=a\n"
    merged, warnings = ops._merge_required_env(backup, None)
    assert any("RELAY_API_KEY" in w for w in warnings)
    assert any("RELAY_WEB_PASSWORD" in w for w in warnings)
    # 不会凭空造值
    assert b"RELAY_API_KEY=" not in merged


def test_migration_compat_warnings():
    assert ops._migration_compat_warnings([], ["001_baseline"]) == []
    assert ops._migration_compat_warnings(
        ["001_baseline"], ["001_baseline", "002_channel_view_snapshots"]
    )
    warns = ops._migration_compat_warnings(
        ["001_baseline"], ["001_baseline", "002_channel_view_snapshots"]
    )
    assert any("002_channel_view_snapshots" in w for w in warns)
    warns2 = ops._migration_compat_warnings(
        ["001_baseline", "003_future"], ["001_baseline"]
    )
    assert any("003_future" in w for w in warns2)


def test_config_file_content_check_size_and_sha():
    data = b'{"enabled": true}\n'
    meta = {"size": len(data), "sha256": ops.sha256_bytes(data)}
    ok, detail = ops._config_file_content_check(meta, data)
    assert ok and "SHA256" in detail

    ok, detail = ops._config_file_content_check(
        {"size": len(data) + 1, "sha256": meta["sha256"]}, data
    )
    assert not ok and "大小" in detail

    ok, detail = ops._config_file_content_check(
        {"size": len(data), "sha256": "0" * 64}, data
    )
    assert not ok and "SHA256" in detail

    ok, _ = ops._config_file_content_check({"size": len(data)}, data)
    assert ok
    assert not ops._config_file_content_check(meta, None)[0]
