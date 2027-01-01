"""配置拉取的容错与降级防线单测。

覆盖：
  - 中继短时不可用：请求重试后成功
  - 全部失败但有上次成功快照：使用快照并标记 _config_stale / CONFIG_DEGRADED
  - 全部失败且无快照：返回 _config_degraded，_pipeline_process_one_job 直接返回 requeued（不带着残缺默认配置跑）
  - CONFIG_DEGRADED 时 skip_and_delete_short_book 禁止删除书籍
"""

from __future__ import annotations

import importlib.util
import pathlib
import sys
from types import SimpleNamespace

import pytest

ROOT = pathlib.Path(__file__).resolve().parents[1]
WORKER_DIR = ROOT / "hf_workers" / "unified_worker"


@pytest.fixture(scope="module")
def worker_app():
    sys.path.insert(0, str(WORKER_DIR))
    try:
        spec = importlib.util.spec_from_file_location("unified_worker_cfg_resilience", WORKER_DIR / "app.py")
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
    finally:
        # Worker app 模块 import 时会把 unified_worker 目录插到 sys.path 首位并缓存 shared，
        # 这里恢复现场，避免同进程后续加载 vps_relay/app.py 时误用 worker 的 shared.py
        while str(WORKER_DIR) in sys.path:
            sys.path.remove(str(WORKER_DIR))
        sys.modules.pop("shared", None)
    return mod


class _Resp:
    def __init__(self, payload, status=200):
        self._payload = payload
        self.status_code = status

    def raise_for_status(self):
        if self.status_code >= 400:
            raise RuntimeError(f"HTTP {self.status_code}")

    def json(self):
        return self._payload


def _reset_worker(worker, tmp_path, monkeypatch, attempts=3):
    monkeypatch.setattr(worker, "VPS_RELAY_URL", "http://relay.test")
    monkeypatch.setattr(worker, "POSTGRES_DSN", "postgresql://u:p@h:5432/db")
    monkeypatch.setattr(worker, "OUTPUT_ROOT", "/tmp/out")
    monkeypatch.setattr(worker, "MUSIC_DIR", "/tmp/music")
    monkeypatch.setenv("PIPELINE_CONFIG_FETCH_ATTEMPTS", str(attempts))
    monkeypatch.setenv("PIPELINE_CONFIG_FETCH_BACKOFF_S", "0")
    monkeypatch.setattr(worker, "_cached_pipeline_config", None)
    monkeypatch.setattr(worker, "_cached_pipeline_config_ts", 0.0)
    snap = tmp_path / "snapshot.json"
    monkeypatch.setattr(worker, "_pipeline_config_snapshot_path", lambda channel: str(snap))
    return snap


def test_fetch_retries_then_succeeds(worker_app, tmp_path, monkeypatch):
    _reset_worker(worker_app, tmp_path, monkeypatch, attempts=3)
    calls = {"n": 0}

    def fake_get(url, **kw):
        calls["n"] += 1
        if calls["n"] < 3:
            raise ConnectionError("connection refused")
        return _Resp({"AI_TEXT_CHAIN": "agnes:agnes-3.0-flash", "MIN_BOOK_DURATION_SECONDS": 1200})

    monkeypatch.setattr(worker_app.requests, "get", fake_get)
    cfg = worker_app._fetch_pipeline_config("琥珀书厅")
    assert calls["n"] == 3
    assert cfg["AI_TEXT_CHAIN"] == "agnes:agnes-3.0-flash"
    assert cfg["MIN_BOOK_DURATION_SECONDS"] == 1200
    assert cfg.get("_config_degraded") is not True
    assert (tmp_path / "snapshot.json").exists()


def test_fetch_all_fail_uses_snapshot_and_marks_degraded(worker_app, tmp_path, monkeypatch):
    snap = _reset_worker(worker_app, tmp_path, monkeypatch, attempts=2)
    worker_app._save_pipeline_config_snapshot("琥珀书厅", {
        "_channel": "琥珀书厅", "_fetched_at": "2027-01-01 12:00:00",
        "AI_TEXT_CHAIN": "agnes:agnes-3.0-flash", "MIN_BOOK_DURATION_SECONDS": 1200,
    })
    monkeypatch.setattr(worker_app.requests, "get", lambda url, **kw: (_ for _ in ()).throw(ConnectionError("refused")))
    cfg = worker_app._fetch_pipeline_config("琥珀书厅")
    assert cfg["_config_stale"] is True
    assert cfg["CONFIG_DEGRADED"] is True
    assert cfg["AI_TEXT_CHAIN"] == "agnes:agnes-3.0-flash"
    assert cfg.get("_config_degraded") is not True


def test_fetch_all_fail_without_snapshot_marks_config_degraded(worker_app, tmp_path, monkeypatch):
    _reset_worker(worker_app, tmp_path, monkeypatch, attempts=1)
    monkeypatch.setattr(worker_app.requests, "get", lambda url, **kw: (_ for _ in ()).throw(ConnectionError("refused")))
    cfg = worker_app._fetch_pipeline_config("琥珀书厅")
    assert cfg["_config_degraded"] is True and cfg["CONFIG_DEGRADED"] is True
    assert "AI_TEXT_CHAIN" not in cfg and "AI_PROVIDERS" not in cfg


def test_job_returns_requeued_when_config_degraded(worker_app, monkeypatch):
    monkeypatch.setattr(worker_app, "_fetch_book_record", lambda book_id: {"book_id": book_id, "book_name": "测试书"})
    monkeypatch.setattr(worker_app, "_fetch_pipeline_config", lambda channel: {
        "_config_degraded": True, "CONFIG_DEGRADED": True, "YOUTUBE_CHANNEL_NAME": channel,
    })
    status, result, err = worker_app._pipeline_process_one_job({"job_id": 9001, "book_id": "30000001", "channel_name": "琥珀书厅"})
    assert status == "requeued"
    assert result["success"] is False and "回队" in err


def test_skip_and_delete_blocked_when_config_degraded(monkeypatch):
    from pipeline import pipeline as pl
    from pipeline import config as pcfg

    monkeypatch.setattr(pcfg, "CONFIG_DEGRADED", True, raising=False)

    def boom(*a, **kw):
        raise AssertionError("降级状态下不允许删除书籍")

    monkeypatch.setattr(pl, "_delete_book_from_database", boom)
    res = SimpleNamespace(estimated_total_duration_seconds=1780, error="", skipped=False)
    out = pl.skip_and_delete_short_book({"book_id": "30015406"}, res, "测试书")
    assert out is res and "禁止" in res.error and res.skipped is False
