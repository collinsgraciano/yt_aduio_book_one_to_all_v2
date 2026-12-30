"""VPS 中继请求重试单测：连接类异常/网关 5xx 退避重试，4xx 不重试，报错文案保持不变。"""

import pytest
import requests

import pipeline.config as cfg
from pipeline import youtube as yt


class _FakeResp:
    def __init__(self, status_code=200, payload=None):
        self.status_code = status_code
        self._payload = payload or {}
        self.text = str(self._payload)

    def json(self):
        return self._payload


def _no_sleep(monkeypatch):
    sleeps = []
    monkeypatch.setattr(yt.time, "sleep", lambda s: sleeps.append(s))
    return sleeps


def test_retries_connection_error_then_succeeds(monkeypatch):
    calls = {"n": 0}

    def fake_request(method, url, **kwargs):
        calls["n"] += 1
        if calls["n"] < 3:
            raise requests.exceptions.ConnectionError("Connection refused")
        return _FakeResp(200, {"success": True})

    monkeypatch.setattr(yt.requests, "request", fake_request)
    sleeps = _no_sleep(monkeypatch)

    resp = yt._relay_request_with_retry("GET", "http://relay/token", "[token中继] ", timeout=60)

    assert resp.status_code == 200
    assert calls["n"] == 3
    assert len(sleeps) == 2


def test_gives_up_after_max_attempts(monkeypatch):
    calls = {"n": 0}

    def fake_request(method, url, **kwargs):
        calls["n"] += 1
        raise requests.exceptions.ConnectionError("Connection refused")

    monkeypatch.setattr(yt.requests, "request", fake_request)
    _no_sleep(monkeypatch)

    with pytest.raises(requests.exceptions.ConnectionError):
        yt._relay_request_with_retry("GET", "http://relay/token", "[token中继] ", timeout=60)

    assert calls["n"] == yt.RELAY_REQUEST_MAX_ATTEMPTS


def test_retries_502_then_succeeds(monkeypatch):
    statuses = [502, 503, 200]
    calls = {"n": 0}

    def fake_request(method, url, **kwargs):
        code = statuses[calls["n"]]
        calls["n"] += 1
        return _FakeResp(code)

    monkeypatch.setattr(yt.requests, "request", fake_request)
    sleeps = _no_sleep(monkeypatch)

    resp = yt._relay_request_with_retry("GET", "http://relay/token", "[token中继] ", timeout=60)

    assert resp.status_code == 200
    assert calls["n"] == 3
    assert len(sleeps) == 2


def test_4xx_is_not_retried(monkeypatch):
    calls = {"n": 0}

    def fake_request(method, url, **kwargs):
        calls["n"] += 1
        return _FakeResp(401, {"success": False, "error": "unauthorized"})

    monkeypatch.setattr(yt.requests, "request", fake_request)
    sleeps = _no_sleep(monkeypatch)

    resp = yt._relay_request_with_retry("GET", "http://relay/token", "[token中继] ", timeout=60)

    assert resp.status_code == 401
    assert calls["n"] == 1
    assert sleeps == []


def test_token_relay_error_message_kept_when_retries_exhausted(monkeypatch):
    def fake_request(method, url, **kwargs):
        raise requests.exceptions.ConnectionError("Connection refused")

    monkeypatch.setattr(yt.requests, "request", fake_request)
    monkeypatch.setattr(cfg, "YOUTUBE_OAUTH_BASE", "http://127.0.0.1:1")
    _no_sleep(monkeypatch)

    with pytest.raises(RuntimeError, match="请求 token 中继异常"):
        yt._upload_via_youtube_relay(
            video_path="dummy.mp4",
            title="标题",
            description="描述",
            tags="标签",
            cover_path="",
            channel_name="竹影书廊",
        )
