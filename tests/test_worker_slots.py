"""Worker 槽位上限逻辑单测：默认 2、0=不限制、1~16 上限、/health 与 /status 汇报。"""

import importlib.util
import os
import pathlib
import sys

import pytest

WORKER_DIR = pathlib.Path(__file__).resolve().parents[1] / "hf_workers" / "unified_worker"


@pytest.fixture(scope="module")
def worker_app():
    """加载 Worker 模块（清空槽位环境变量以验证默认值）。"""
    saved = {k: os.environ.pop(k, None) for k in ("PIPELINE_SLOTS", "TEST_SLOTS")}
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
        for k, v in saved.items():
            if v is not None:
                os.environ[k] = v
    return mod


def test_worker_default_slots_are_two(worker_app):
    assert worker_app.PIPELINE_SLOTS == 2
    assert worker_app.TEST_SLOTS == 2
    assert worker_app._pipeline_slots_limit == 2
    assert worker_app._test_slots_limit == 2


def test_apply_slot_limits_supports_zero_unlimited_and_caps(worker_app):
    try:
        # 0 = 不限制：永不占满
        assert worker_app._apply_slot_limits(0, 0) == (0, 0)
        assert worker_app._slots_full(0, 999) is False
        assert worker_app._slots_full(0, 0) is False

        # 1~16 = 明确上限
        assert worker_app._apply_slot_limits(2, 3) == (2, 3)
        assert worker_app._slots_full(2, 1) is False
        assert worker_app._slots_full(2, 2) is True
        assert worker_app._slots_full(3, 2) is False

        # 负数/非法值不修改当前设置
        assert worker_app._apply_slot_limits(-1, "bad") == (2, 3)
        assert worker_app._apply_slot_limits(None, None) == (2, 3)

        # 超过上限钳制到 16
        assert worker_app._apply_slot_limits(99, 50) == (16, 16)
    finally:
        worker_app._apply_slot_limits(2, 2)


def test_report_slots_marks_unlimited_with_total_zero(worker_app):
    assert worker_app._report_slots(0, 5) == (worker_app._UNLIMITED_FREE_REPORT, 0)
    assert worker_app._report_slots(2, 1) == (1, 2)
    assert worker_app._report_slots(2, 3) == (0, 2)


def test_health_and_status_report_slots(worker_app, monkeypatch):
    monkeypatch.setattr(worker_app, "RELAY_API_KEY", "test-relay-key")
    client = worker_app.app.test_client()
    try:
        worker_app._apply_slot_limits(2, 2)
        data = client.get("/health").get_json()
        assert data["ok"] is True
        assert data["total_slots"] == 2 and data["free_slots"] == 2 and data["in_use_slots"] == 0
        assert data["test_total_slots"] == 2 and data["test_free_slots"] == 2

        worker_app._apply_slot_limits(0, 0)
        data = client.get("/health").get_json()
        assert data["total_slots"] == 0
        assert data["free_slots"] == worker_app._UNLIMITED_FREE_REPORT
        assert data["in_use_slots"] == 0
        assert data["test_total_slots"] == 0
        assert data["test_free_slots"] == worker_app._UNLIMITED_FREE_REPORT

        st = client.get("/status", headers={"X-Relay-Key": "test-relay-key"}).get_json()
        assert st["pipeline"]["total_slots"] == 0
        assert st["pipeline"]["free_slots"] == worker_app._UNLIMITED_FREE_REPORT
        assert st["pipeline"]["in_use_slots"] == 0
        assert st["test"]["total_slots"] == 0
        assert st["test"]["free_slots"] == worker_app._UNLIMITED_FREE_REPORT
    finally:
        worker_app._apply_slot_limits(2, 2)
        worker_app._pipeline_slots_in_use = 0
        worker_app._test_slots_in_use = 0
