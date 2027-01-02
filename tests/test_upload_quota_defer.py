"""YouTube 上传配额超限 → 延期续跑 单元测试。

覆盖：
- HttpError 响应体识别 uploadLimitExceeded / quotaExceeded（普通 400 不误判）
- 单本模式配额超限：pending_resume/deferred 标记并写入断点状态
- 分片模式配额超限：停止处理本书剩余分片，记录 deferred 与断点分片号
- 状态清理 SQL 对 pending_resume=true 的断点行豁免 TTL 过期清理
- 中继 seed-jobs：续跑断点书优先占投递名额，剩余名额才随机抽新书
"""

import importlib.util
import json
import os
import pathlib

import pytest
from googleapiclient.errors import HttpError

from pipeline import config as cfg
from pipeline import pipeline as pl
from pipeline.pipeline import BookResult, UploadQuotaExceededError
from pipeline.youtube import is_upload_quota_exceeded_error


class _FakeResp:
    def __init__(self, status):
        self.status = status
        self.reason = "Bad Request"


def _http_error(payload):
    return HttpError(_FakeResp(400), json.dumps(payload).encode("utf-8"))


def _quota_payload():
    return {
        "error": {
            "code": 400,
            "message": "The user has exceeded the number of videos they may upload.",
            "errors": [
                {
                    "message": "The user has exceeded the number of videos they may upload.",
                    "domain": "youtube.video",
                    "reason": "uploadLimitExceeded",
                }
            ],
        }
    }


def test_detect_upload_limit_exceeded_http_error():
    assert is_upload_quota_exceeded_error(_http_error(_quota_payload())) is True


def test_detect_quota_exceeded_http_error():
    payload = {"error": {"code": 403, "errors": [{"reason": "quotaExceeded"}]}}
    assert is_upload_quota_exceeded_error(_http_error(payload)) is True


def test_generic_400_not_treated_as_quota_error():
    payload = {"error": {"code": 400, "errors": [{"reason": "invalidTitle"}]}}
    assert is_upload_quota_exceeded_error(_http_error(payload)) is False


def test_detect_quota_from_exception_text():
    assert is_upload_quota_exceeded_error(
        RuntimeError('HTTP 400: {"reason": "uploadLimitExceeded"}')
    ) is True
    assert is_upload_quota_exceeded_error(RuntimeError("网络异常")) is False


def test_standard_quota_defer_marks_state(monkeypatch):
    captured = {}

    monkeypatch.setattr(
        pl,
        "load_split_processing_state",
        lambda record: {"mode": "standard_upload", "pending_resume": True, "last_stage": "standard_assets_ready"},
    )
    monkeypatch.setattr(
        pl,
        "save_split_processing_state",
        lambda record, state: captured.setdefault("state", state) and "postgres:book_processing_states:ch:1",
    )

    result = BookResult(book_id="b1", book_name="测试书")
    pl._mark_standard_quota_deferred_state({"book_id": "b1"}, result, "测试书", "配额超限")

    state = captured["state"]
    assert state["pending_resume"] is True
    assert state["last_stage"] == "standard_upload_deferred"
    assert state["deferred"]["reason"] == "uploadLimitExceeded"
    assert "配额超限" in state["last_error"]
    assert result.state_path == "postgres:book_processing_states:ch:1"


def test_split_book_stops_on_quota_error(monkeypatch):
    monkeypatch.setattr(cfg, "ENABLE_YOUTUBE_UPLOAD", True)
    monkeypatch.setattr(cfg, "YOUTUBE_CHANNEL_NAME", "测试频道")

    split_plan = {
        "split_mode": True,
        "estimated_total_seconds": 300,
        "parts": [
            {
                "part_index": i,
                "chapter_start_index": i - 1,
                "chapter_end_index": i - 1,
                "items": [{"chapter_id": f"c{i}"}],
                "estimated_duration_seconds": 100,
            }
            for i in (1, 2, 3)
        ],
    }
    state = {
        "mode": "split_upload",
        "status": "in_progress",
        "pending_resume": True,
        "parts": [
            {"part_index": i, "status": "pending", "error": ""} for i in (1, 2, 3)
        ],
    }

    monkeypatch.setattr(pl, "build_split_part_plans", lambda chapters: split_plan)
    monkeypatch.setattr(
        pl, "initialize_split_processing_state", lambda *a, **k: ("postgres:state", state)
    )
    monkeypatch.setattr(pl, "restore_split_shared_assets_from_state", lambda *a, **k: None)
    monkeypatch.setattr(pl, "prepare_book_cover_and_seo", lambda *a, **k: None)
    monkeypatch.setattr(pl, "persist_split_shared_assets_to_state", lambda *a, **k: "postgres:state")
    monkeypatch.setattr(pl, "reconcile_split_part_upload_states", lambda *a, **k: {"changed": False})
    monkeypatch.setattr(
        pl, "reload_split_processing_state", lambda *a, **k: state
    )
    monkeypatch.setattr(pl, "sync_result_from_split_state", lambda *a, **k: None)

    called_parts = []

    def fake_process_part(result, state_ref, state_obj, split_plan_obj, part_plan, *a, **k):
        called_parts.append(part_plan["part_index"])
        err = "分片 1/3 失败（阶段: upload_youtube）: quota"
        for part in state_obj["parts"]:
            if part["part_index"] == part_plan["part_index"]:
                part["status"] = "failed"
                part["error"] = err
        raise UploadQuotaExceededError(err)

    monkeypatch.setattr(pl, "process_split_part", fake_process_part)

    result = BookResult(book_id="b1", book_name="测试书", part_count=3)
    book_record = {"book_id": "b1", "book_name": "测试书", "category": "分类"}
    pl.process_split_book(
        result, book_record, {}, [{"id": 1}, {"id": 2}, {"id": 3}], str(pathlib.Path(".")), "safe", "测试书", "分类"
    )

    assert called_parts == [1], "配额超限后不应继续处理后续分片"
    assert result.deferred is True
    assert result.deferred_reason == "uploadLimitExceeded"
    assert result.deferred_part_index == 1
    assert result.error and "quota" in result.error


def test_state_cleanup_exempts_pending_resume_rows(monkeypatch):
    from backend.services import state_cleanup_service as cleanup

    captured = {}

    def fake_fetch_all(statement, params=()):
        captured["sql"] = statement.as_string(None)
        captured["params"] = params
        return []

    monkeypatch.setattr(cleanup, "fetch_all", fake_fetch_all)
    monkeypatch.setattr(cleanup, "execute", lambda *a, **k: 0)
    monkeypatch.setattr(cleanup, "get_global_setting", lambda key: None)

    cleanup.cleanup_stale_book_states(ttl_hours=24, dry_run=False)

    sql_text = captured["sql"]
    assert "pending_resume" in sql_text
    assert "COALESCE(s.pending_resume, false) = false" in sql_text
    assert captured["params"][0] == 24


def _load_relay_app():
    relay_path = pathlib.Path(__file__).resolve().parents[1] / "hf_workers" / "vps_relay" / "app.py"
    saved = {k: os.environ.get(k) for k in ("RELAY_CONFIG_FILE", "RELAY_API_KEY")}
    import tempfile

    os.environ["RELAY_CONFIG_FILE"] = str(pathlib.Path(tempfile.mkdtemp()) / "relay_cfg.json")
    os.environ["RELAY_API_KEY"] = "a" * 64
    try:
        spec = importlib.util.spec_from_file_location("relay_app_quota_resume_test", relay_path)
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        return mod
    finally:
        for k, v in saved.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v


def test_seed_jobs_prioritizes_resume_books():
    mod = _load_relay_app()
    inserted = []
    resume_row = {"book_id": "resume-1", "book_name": "断点书", "category": "分类", "status": "", "tags": []}
    new_rows = [
        {"book_id": f"new-{i}", "book_name": f"新书{i}", "category": "分类", "status": "", "tags": []}
        for i in range(1, 5)
    ]

    def fake_fetch_all(query, params=None):
        if "book_processing_states" in query:
            return [resume_row]
        return list(new_rows)

    mod._fetch_all = fake_fetch_all
    mod._fetch_channel_config = lambda channel: {"PROJECT_FLAG": "测试频道", "MAX_PROCESS_COUNT": 2}
    mod._fetch_global_setting = lambda key: None

    def fake_execute(query, params=None):
        inserted.append(params[0] if params else None)
        return 1

    mod._execute = fake_execute

    client = mod.app.test_client()
    resp = client.post(
        "/api/seed-jobs",
        json={"channel_name": "测试频道", "category": "分类"},
        headers={"X-Relay-Key": "a" * 64},
    )
    assert resp.status_code == 200
    data = resp.get_json()
    assert data["ok"] is True
    assert data["resume_candidates"] == 1
    # MAX_PROCESS_COUNT=2：断点书占 1 个名额，新书只应插 1 本
    assert len(inserted) == 2
    assert inserted[0] == "resume-1"
    assert inserted[1].startswith("new-")
