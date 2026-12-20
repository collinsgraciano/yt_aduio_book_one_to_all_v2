"""Worker 统一槽位池单测：默认 2、0=不限制、1~16 上限、流水线与测试共享容量。"""

import importlib.util
import os
import pathlib
import sys

import pytest

WORKER_DIR = pathlib.Path(__file__).resolve().parents[1] / "hf_workers" / "unified_worker"


@pytest.fixture(scope="module")
def worker_app():
    """加载 Worker 模块（清空槽位环境变量以验证默认值）。"""
    saved = os.environ.pop("WORKER_SLOTS", None)
    sys.path.insert(0, str(WORKER_DIR))
    try:
        spec = importlib.util.spec_from_file_location(
            "unified_worker_app_slot_test", WORKER_DIR / "app.py"
        )
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
    finally:
        if str(WORKER_DIR) in sys.path:
            sys.path.remove(str(WORKER_DIR))
        if saved is not None:
            os.environ["WORKER_SLOTS"] = saved
    return mod


def _reset_in_use(worker_app, pipeline=0, test=0):
    with worker_app._lock:
        worker_app._pipeline_slots_in_use = pipeline
        worker_app._test_slots_in_use = test


def test_worker_default_slots_are_two(worker_app):
    assert worker_app.WORKER_SLOTS == 2
    assert worker_app._slots_limit == 2


def test_apply_slot_limits_supports_zero_unlimited_and_caps(worker_app):
    try:
        # 0 = 不限制：永不占满
        assert worker_app._apply_slot_limits(0) == 0
        assert worker_app._slots_full(0, 999) is False
        assert worker_app._slots_full(0, 0) is False

        # 1~16 = 明确上限
        assert worker_app._apply_slot_limits(2) == 2
        assert worker_app._slots_full(2, 1) is False
        assert worker_app._slots_full(2, 2) is True
        assert worker_app._slots_full(3, 2) is False

        # 负数/非法值不修改当前设置
        assert worker_app._apply_slot_limits(-1) == 2
        assert worker_app._apply_slot_limits("bad") == 2
        assert worker_app._apply_slot_limits(None) == 2

        # 超过上限钳制到 16
        assert worker_app._apply_slot_limits(99) == 16
    finally:
        worker_app._apply_slot_limits(2)


def test_report_slots_marks_unlimited_with_total_zero(worker_app):
    assert worker_app._report_slots(0, 5) == (worker_app._UNLIMITED_FREE_REPORT, 0)
    assert worker_app._report_slots(2, 1) == (1, 2)
    assert worker_app._report_slots(2, 3) == (0, 2)


def test_shared_pool_limits_pipeline_and_test_together(worker_app, monkeypatch):
    monkeypatch.setattr(worker_app, "RELAY_API_KEY", "test-relay-key")
    client = worker_app.app.test_client()
    headers = {"X-Relay-Key": "test-relay-key"}
    try:
        worker_app._apply_slot_limits(2)
        _reset_in_use(worker_app, pipeline=1, test=0)
        data = client.get("/health").get_json()
        assert data["total_slots"] == 2 and data["free_slots"] == 1
        assert data["in_use_slots"] == 1
        assert data["pipeline_in_use_slots"] == 1 and data["test_in_use_slots"] == 0
        assert data["busy"] is False
        # 旧字段与统一池一致
        assert data["test_free_slots"] == 1 and data["test_total_slots"] == 2

        # 流水线占 1 + 测试占 1 = 池满：再触发流水线/测试都应 409
        _reset_in_use(worker_app, pipeline=1, test=1)
        data = client.get("/health").get_json()
        assert data["free_slots"] == 0 and data["in_use_slots"] == 2
        assert data["busy"] is True and data["test_busy"] is True

        resp = client.post("/process", headers=headers)
        assert resp.status_code == 409
        resp = client.post(
            "/run-sync",
            json={"job_type": "test_ai", "params": {}, "channel": ""},
            headers=headers,
        )
        assert resp.status_code == 409

        st = client.get("/status", headers=headers).get_json()
        assert st["pipeline"]["total_slots"] == 2 and st["pipeline"]["free_slots"] == 0
        assert st["pipeline"]["in_use_slots"] == 2
        assert st["pipeline"]["pipeline_in_use_slots"] == 1
        assert st["test"]["total_slots"] == 2 and st["test"]["free_slots"] == 0
        assert st["test"]["test_in_use_slots"] == 1
    finally:
        _reset_in_use(worker_app, pipeline=0, test=0)
        worker_app._apply_slot_limits(2)


def test_health_reports_unlimited(worker_app):
    client = worker_app.app.test_client()
    try:
        worker_app._apply_slot_limits(0)
        _reset_in_use(worker_app, pipeline=3, test=4)
        data = client.get("/health").get_json()
        assert data["total_slots"] == 0
        assert data["free_slots"] == worker_app._UNLIMITED_FREE_REPORT
        assert data["in_use_slots"] == 7
        assert data["pipeline_in_use_slots"] == 3 and data["test_in_use_slots"] == 4
        assert data["busy"] is False and data["test_busy"] is False
        assert data["test_total_slots"] == 0
        assert data["test_free_slots"] == worker_app._UNLIMITED_FREE_REPORT
    finally:
        _reset_in_use(worker_app, pipeline=0, test=0)
        worker_app._apply_slot_limits(2)
