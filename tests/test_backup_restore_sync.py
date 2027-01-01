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


def test_config_backup_covers_runtime_env_keys():
    assert set(ops.REQUIRED_ENV_KEYS) >= {
        "BASE_URL", "WORKER_URLS", "COOKIE_SECURE",
    }


def test_merge_required_env_fills_runtime_env_keys():
    backup = (
        b"POSTGRES_PASSWORD=p\nSECRET_KEY=s\nAPP_PASSWORD=a\n"
        b"RELAY_API_KEY=r\nRELAY_WEB_PASSWORD=w\n"
    )
    current = (
        b"BASE_URL=http://1.2.3.4:59386\n"
        b"WORKER_URLS=https://a.hf.space,https://b.hf.space\n"
        b"COOKIE_SECURE=false\n"
    )
    merged, warnings = ops._merge_required_env(backup, current)
    text = merged.decode("utf-8")
    assert "BASE_URL=http://1.2.3.4:59386" in text
    assert "WORKER_URLS=https://a.hf.space,https://b.hf.space" in text
    assert "COOKIE_SECURE=false" in text
    for key in ("BASE_URL", "WORKER_URLS", "COOKIE_SECURE"):
        assert any(key in w for w in warnings)


def test_run_migrations_on_vps_returns_none_when_web_not_running(monkeypatch):
    monkeypatch.setattr(ops, "get_vps_web_container", lambda: "audiobook_web")
    monkeypatch.setattr(ops, "run_remote", lambda ssh, cmd, timeout=60: (0, "false", ""))
    assert ops._run_migrations_on_vps(object(), lambda *_: None) is None


def test_run_migrations_on_vps_returns_applied(monkeypatch):
    def fake_run_remote(ssh, cmd, timeout=60):
        if "docker inspect" in cmd:
            return 0, "true", ""
        return 0, 'MIGRATIONS_RESULT={"applied": ["007_oauth_auto_channel_name"], "total": 7}\n', ""

    monkeypatch.setattr(ops, "get_vps_web_container", lambda: "audiobook_web")
    monkeypatch.setattr(ops, "run_remote", fake_run_remote)
    applied = ops._run_migrations_on_vps(object(), lambda *_: None)
    assert applied == ["007_oauth_auto_channel_name"]


def test_run_migrations_on_vps_raises_on_failure(monkeypatch):
    def fake_run_remote(ssh, cmd, timeout=60):
        if "docker inspect" in cmd:
            return 0, "true", ""
        return 1, "", 'ERROR: duplicate key value violates unique constraint "uq_channels_channel_name_ci"'

    monkeypatch.setattr(ops, "get_vps_web_container", lambda: "audiobook_web")
    monkeypatch.setattr(ops, "run_remote", fake_run_remote)
    try:
        ops._run_migrations_on_vps(object(), lambda *_: None)
        assert False, "expected RuntimeError"
    except RuntimeError as e:
        assert "迁移失败" in str(e)
        assert "uq_channels_channel_name_ci" in str(e)


def test_run_migrations_on_vps_raises_when_result_missing(monkeypatch):
    def fake_run_remote(ssh, cmd, timeout=60):
        if "docker inspect" in cmd:
            return 0, "true", ""
        return 0, "", ""

    monkeypatch.setattr(ops, "get_vps_web_container", lambda: "audiobook_web")
    monkeypatch.setattr(ops, "run_remote", fake_run_remote)
    try:
        ops._run_migrations_on_vps(object(), lambda *_: None)
        assert False, "expected RuntimeError"
    except RuntimeError as e:
        assert "MIGRATIONS_RESULT" in str(e)


class _DummySSH:
    def close(self):
        pass


def _patch_restore_flow(monkeypatch, rollback_rc=0, rollback_err=""):
    """把 do_restore 的外部依赖全部替换为内存桩，返回记录到的 dump 恢复调用列表。"""
    calls = {"restore": []}
    sha = "a" * 64
    snap = "/root/audiobook_restore_snapshots/pre_restore_test.sql.gz"

    monkeypatch.setattr(ops, "_check_config", lambda log: None)
    monkeypatch.setattr(ops, "_resolve_folder", lambda folder, log, need_db=True: "20261229_075115")
    monkeypatch.setattr(ops, "_list_folder_objects", lambda folder: [
        {"key": f"{folder}/db_dump.sql.gz", "size": 10},
        {"key": f"{folder}/manifest.json", "size": 2},
    ])
    monkeypatch.setattr(ops, "download_from_b2", lambda key: b"{}")
    monkeypatch.setattr(ops, "parse_manifest", lambda data: {
        "db": {"applied_migrations": ["001_baseline"], "table_counts": {}},
        "dump": {"sha256": sha, "size": 10},
    })

    def fake_download(key, path):
        Path(path).write_bytes(b"x" * 10)
        return True

    monkeypatch.setattr(ops, "download_file_from_b2", fake_download)
    monkeypatch.setattr(ops, "inspect_dump_file", lambda path: {
        "ok": True, "sha256": sha, "size": 10, "tables": ["books"],
    })
    monkeypatch.setattr(ops, "ssh_connect", lambda: _DummySSH())
    monkeypatch.setattr(ops, "_count_active_tasks", lambda ssh, log: {"run_tasks": 0, "hf_jobs": 0})
    monkeypatch.setattr(ops, "_create_pre_restore_snapshot", lambda ssh, log: (snap, 1))
    monkeypatch.setattr(ops, "sftp_put_file", lambda *a, **k: None)
    monkeypatch.setattr(ops, "_remote_sha256", lambda ssh, path: sha)

    def fake_restore_dump(ssh, path):
        calls["restore"].append(path)
        if path.endswith("pre_restore_test.sql.gz"):
            return rollback_rc, "", rollback_err
        return 0, "", ""

    monkeypatch.setattr(ops, "_remote_restore_dump", fake_restore_dump)
    monkeypatch.setattr(ops, "_collect_db_summary", lambda ssh, log=None: {"table_counts": {}})

    def fail_migrate(ssh, log):
        raise RuntimeError("恢复后数据库迁移失败: duplicate key value violates unique constraint")

    monkeypatch.setattr(ops, "_run_migrations_on_vps", fail_migrate)
    monkeypatch.setattr(ops, "run_remote", lambda *a, **k: (0, "", ""))
    monkeypatch.setattr(ops, "_extract_sql_errors", lambda text: (text or "").strip() or "unknown")
    return calls


def test_restore_rolls_back_when_post_migration_fails(monkeypatch, tmp_path):
    import pytest

    calls = _patch_restore_flow(monkeypatch)
    with pytest.raises(RuntimeError) as ei:
        ops.do_restore(
            log=lambda *_: None, folder="20261229_075115",
            db_only=True, force=True, tmp_dir=str(tmp_path),
        )
    msg = str(ei.value)
    assert "迁移失败" in msg
    assert "已自动回滚到恢复前快照" in msg
    assert len(calls["restore"]) == 2
    assert calls["restore"][1].endswith("pre_restore_test.sql.gz")


def test_restore_reports_when_rollback_fails(monkeypatch, tmp_path):
    import pytest

    calls = _patch_restore_flow(monkeypatch, rollback_rc=1, rollback_err="ERROR: rollback boom")
    with pytest.raises(RuntimeError) as ei:
        ops.do_restore(
            log=lambda *_: None, folder="20261229_075115",
            db_only=True, force=True, tmp_dir=str(tmp_path),
        )
    msg = str(ei.value)
    assert "且自动回滚失败" in msg
    assert "pre_restore_test.sql.gz" in msg
    assert "rollback boom" in msg
    assert len(calls["restore"]) == 2


def test_cold_restore_writes_relay_public_host_for_new_vps():
    """冷恢复必须把中继 Actions Secrets 用的公网地址改成本机，否则会写旧 VPS IP 进 fork。"""
    script = (ROOT / "scripts" / "disaster_recovery" / "cold_restore.sh").read_text(encoding="utf-8")
    assert 'set_env_kv RELAY_PUBLIC_HOST "$PUBLIC_IP" ".env"' in script
    assert 'set_env_kv RELAY_PUBLIC_URL "http://${PUBLIC_IP}:38080" ".env"' in script
    # compose 必须用 ${VAR:-默认} 读取 .env，脚本写入的键才会生效
    compose = (ROOT / "docker-compose.yml").read_text(encoding="utf-8")
    assert "RELAY_PUBLIC_HOST=${RELAY_PUBLIC_HOST:-" in compose
    assert "RELAY_PUBLIC_URL=${RELAY_PUBLIC_URL:-" in compose
