"""三级取源（HF 数据集缓存 → TG 缓存 → 掌阅直链）行为单测。

覆盖：
- HF 直链构建
- HF 命中：不调用 TG / 直链，计入缓存（跳过 DeepFilter）
- HF 未命中(404) → TG 命中
- HF 未命中(404) + TG 失败 → 回退直链（不再整本失败）
- HF 下载报错 + 无 TG 缓存 → 回退直链
- HF 关闭 → 跳过 HF
- 三级全失败 → RuntimeError 且错误信息保留前级原因
- hf_audio 模块自身：404 不重试、200 写入成功、Authorization 头透传
"""

import os

import pytest

import pipeline.config as cfg
from pipeline import audio as audio_mod
from pipeline import hf_audio
from pipeline import tg_audio


ORIG_URL = "https://tingbk.example.com/ch1.mp3"


def _items(n=1):
    return [
        {
            "source_index": i + 1,
            "chapter": {"id": i + 1, "title": f"第{i + 1}章", "mp3Url": f"https://tingbk.example.com/ch{i + 1}.mp3"},
            "title": f"第{i + 1}章",
            "chapter_id": i + 1,
        }
        for i in range(n)
    ]


@pytest.fixture(autouse=True)
def _base_config():
    cfg.apply_runtime_config({
        "ENABLE_HF_AUDIO_CACHE": True,
        "HF_AUDIO_REPO": "PeterllTaylor/tg-aduio",
        "HF_AUDIO_REVISION": "main",
        "HF_AUDIO_TIMEOUT_SECONDS": 30,
        "DOWNLOAD_WORKERS": 2,
        "REQUEST_DELAY": 0,
        "MAX_RETRIES": 1,
        "ENABLE_DEEPFILTER": True,
    })
    yield
    cfg.apply_runtime_config({})


def _patch_tg(monkeypatch, cache_map, download_impl):
    """打桩 TG 模块：fetch_tg_cache_map / download_audio_from_telegram。"""
    calls = []

    def fake_fetch(book_id, audio_urls):
        return cache_map

    def fake_download(file_id, save_path, **kwargs):
        calls.append({"file_id": file_id, "save_path": save_path, **kwargs})
        return download_impl(file_id, save_path, **kwargs)

    monkeypatch.setattr(tg_audio, "fetch_tg_cache_map", fake_fetch)
    monkeypatch.setattr(tg_audio, "download_audio_from_telegram", fake_download)
    return calls


def test_build_hf_audio_url():
    url = hf_audio.build_hf_audio_url("30009772", 1)
    assert url == (
        "https://huggingface.co/datasets/PeterllTaylor/tg-aduio/resolve/main/"
        "audio/30009772/1.mp3"
    )
    url2 = hf_audio.build_hf_audio_url("30009772", "12", repo="someone/other", revision="v2")
    assert url2 == "https://huggingface.co/datasets/someone/other/resolve/v2/audio/30009772/12.mp3"


def test_hf_hit_skips_tg_and_direct(monkeypatch, tmp_path):
    hf_calls = []

    def fake_hf(book_id, chapter_id, save_path, max_retries=3):
        hf_calls.append((book_id, chapter_id, max_retries))
        with open(save_path, "wb") as f:
            f.write(b"hf-audio")
        return {"ok": True, "error": "", "file_size": 8, "not_found": False, "url": ""}

    monkeypatch.setattr(hf_audio, "download_audio_from_hf", fake_hf)
    tg_calls = _patch_tg(
        monkeypatch,
        cache_map={ORIG_URL: {"file_id": "tg-fid", "bot_id": 0, "bot_user_id": 111}},
        download_impl=lambda *a, **k: (_ for _ in ()).throw(AssertionError("TG 不应被调用")),
    )

    def direct_boom(*a, **k):
        raise AssertionError("直链不应被调用")

    monkeypatch.setattr(audio_mod, "download_audio_file", direct_boom)

    paths, cached = audio_mod.download_chapter_items(_items(1), str(tmp_path), book_id="30009772")

    assert len(paths) == 1 and os.path.exists(paths[0])
    assert cached == {1}
    assert hf_calls == [("30009772", 1, 1)]
    assert tg_calls == []


def test_hf_miss_then_tg_hit(monkeypatch, tmp_path):
    monkeypatch.setattr(
        hf_audio, "download_audio_from_hf",
        lambda book_id, chapter_id, save_path, max_retries=3: {
            "ok": False, "error": "HF 数据集中无此文件(404)", "file_size": 0, "not_found": True, "url": "",
        },
    )

    def fake_tg_download(file_id, save_path, **kwargs):
        with open(save_path, "wb") as f:
            f.write(b"tg-audio")
        return {"ok": True, "error": "", "file_size": 8}

    tg_calls = _patch_tg(
        monkeypatch,
        cache_map={ORIG_URL: {"file_id": "tg-fid", "bot_id": 3, "bot_user_id": 111}},
        download_impl=fake_tg_download,
    )
    monkeypatch.setattr(
        audio_mod, "download_audio_file",
        lambda *a, **k: (_ for _ in ()).throw(AssertionError("直链不应被调用")),
    )

    paths, cached = audio_mod.download_chapter_items(_items(1), str(tmp_path), book_id="30009772")

    assert len(paths) == 1
    assert cached == {1}
    assert len(tg_calls) == 1
    assert tg_calls[0]["file_id"] == "tg-fid"
    assert tg_calls[0]["bot_id"] == 3
    assert tg_calls[0]["bot_user_id"] == 111


def test_tg_failure_falls_back_to_direct(monkeypatch, tmp_path):
    """TG 命中但下载失败（如 >20MB 被 Bot API 拒绝）必须回退直链，而不是整本失败。"""
    monkeypatch.setattr(
        hf_audio, "download_audio_from_hf",
        lambda book_id, chapter_id, save_path, max_retries=3: {
            "ok": False, "error": "HF 数据集中无此文件(404)", "file_size": 0, "not_found": True, "url": "",
        },
    )
    _patch_tg(
        monkeypatch,
        cache_map={ORIG_URL: {"file_id": "tg-fid", "bot_id": 0, "bot_user_id": 111}},
        download_impl=lambda file_id, save_path, **k: {"ok": False, "error": "file is too big", "file_size": 0},
    )
    direct_calls = []

    def fake_direct(url, save_path, timeout_seconds=300):
        direct_calls.append(url)
        with open(save_path, "wb") as f:
            f.write(b"direct-audio")
        return {"ok": True, "attempts": 1, "elapsed_seconds": 0.1, "error": ""}

    monkeypatch.setattr(audio_mod, "download_audio_file", fake_direct)

    paths, cached = audio_mod.download_chapter_items(_items(1), str(tmp_path), book_id="30009772")

    assert len(paths) == 1 and os.path.exists(paths[0])
    assert cached == set()  # 直链音频未降噪，需要走 DeepFilter
    assert direct_calls == [ORIG_URL]


def test_hf_error_falls_back_to_direct(monkeypatch, tmp_path):
    monkeypatch.setattr(
        hf_audio, "download_audio_from_hf",
        lambda book_id, chapter_id, save_path, max_retries=3: {
            "ok": False, "error": "HTTP 503", "file_size": 0, "not_found": False, "url": "",
        },
    )
    _patch_tg(monkeypatch, cache_map={}, download_impl=lambda *a, **k: {"ok": False, "error": "unused"})

    def fake_direct(url, save_path, timeout_seconds=300):
        with open(save_path, "wb") as f:
            f.write(b"direct-audio")
        return {"ok": True, "attempts": 1, "elapsed_seconds": 0.1, "error": ""}

    monkeypatch.setattr(audio_mod, "download_audio_file", fake_direct)

    paths, cached = audio_mod.download_chapter_items(_items(1), str(tmp_path), book_id="30009772")
    assert len(paths) == 1
    assert cached == set()


def test_hf_disabled_skips_hf(monkeypatch, tmp_path):
    cfg.apply_runtime_config({
        "ENABLE_HF_AUDIO_CACHE": False,
        "HF_AUDIO_REPO": "PeterllTaylor/tg-aduio",
        "DOWNLOAD_WORKERS": 1,
        "REQUEST_DELAY": 0,
    })
    monkeypatch.setattr(
        hf_audio, "download_audio_from_hf",
        lambda *a, **k: (_ for _ in ()).throw(AssertionError("HF 应被跳过")),
    )
    _patch_tg(monkeypatch, cache_map={}, download_impl=lambda *a, **k: {"ok": False, "error": "unused"})

    def fake_direct(url, save_path, timeout_seconds=300):
        with open(save_path, "wb") as f:
            f.write(b"direct-audio")
        return {"ok": True, "attempts": 1, "elapsed_seconds": 0.1, "error": ""}

    monkeypatch.setattr(audio_mod, "download_audio_file", fake_direct)

    paths, cached = audio_mod.download_chapter_items(_items(1), str(tmp_path), book_id="30009772")
    assert len(paths) == 1 and cached == set()


def test_all_three_levels_fail_raises_with_prev_errors(monkeypatch, tmp_path):
    monkeypatch.setattr(
        hf_audio, "download_audio_from_hf",
        lambda book_id, chapter_id, save_path, max_retries=3: {
            "ok": False, "error": "HTTP 500", "file_size": 0, "not_found": False, "url": "",
        },
    )
    _patch_tg(
        monkeypatch,
        cache_map={ORIG_URL: {"file_id": "tg-fid", "bot_id": 0, "bot_user_id": 111}},
        download_impl=lambda *a, **k: {"ok": False, "error": "file_id 无效", "file_size": 0},
    )
    monkeypatch.setattr(
        audio_mod, "download_audio_file",
        lambda *a, **k: {"ok": False, "attempts": 2, "elapsed_seconds": 1.0, "error": "直链 404"},
    )

    with pytest.raises(RuntimeError) as exc_info:
        audio_mod.download_chapter_items(_items(1), str(tmp_path), book_id="30009772")

    msg = str(exc_info.value)
    assert "章节下载不完整" in msg
    assert "直链 404" in msg
    assert "HF: HTTP 500" in msg
    assert "TG: file_id 无效" in msg


# ── hf_audio 模块自身（打桩 requests） ──

class _FakeResponse:
    def __init__(self, status_code=200, body=b"", headers=None):
        self.status_code = status_code
        self._body = body
        self.headers = headers or {}
        self.content = body

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def iter_content(self, chunk_size=1):
        for i in range(0, len(self._body), chunk_size):
            yield self._body[i:i + chunk_size]


def test_hf_module_404_not_found_no_retry(monkeypatch, tmp_path):
    cfg.apply_runtime_config({"HF_AUDIO_REPO": "PeterllTaylor/tg-aduio", "HF_AUDIO_MAX_RETRIES": 3})
    calls = []

    def fake_get(url, headers=None, stream=False, timeout=None):
        calls.append({"url": url, "headers": headers})
        return _FakeResponse(404)

    monkeypatch.setattr(hf_audio.requests, "get", fake_get)
    monkeypatch.setattr(hf_audio, "_check_stop_requested", lambda: False)

    res = hf_audio.download_audio_from_hf("30009772", 9, str(tmp_path / "c9.mp3"), max_retries=3)
    assert res["ok"] is False
    assert res["not_found"] is True
    assert len(calls) == 1  # 404 不重试


def test_hf_module_200_writes_file_and_sends_token(monkeypatch, tmp_path):
    cfg.apply_runtime_config({
        "HF_AUDIO_REPO": "PeterllTaylor/tg-aduio",
        "HF_AUDIO_REVISION": "main",
        "HF_AUDIO_TOKEN": "hf_readtoken",
    })
    body = b"x" * 1024
    calls = []

    def fake_get(url, headers=None, stream=False, timeout=None):
        calls.append({"url": url, "headers": headers})
        return _FakeResponse(200, body=body, headers={"Content-Length": str(len(body))})

    monkeypatch.setattr(hf_audio.requests, "get", fake_get)
    monkeypatch.setattr(hf_audio, "_check_stop_requested", lambda: False)

    out = tmp_path / "c1.mp3"
    res = hf_audio.download_audio_from_hf("30009772", 1, str(out), max_retries=1)
    assert res["ok"] is True
    assert res["file_size"] == len(body)
    assert out.read_bytes() == body
    assert calls[0]["url"].endswith("/audio/30009772/1.mp3")
    assert calls[0]["headers"]["Authorization"] == "Bearer hf_readtoken"
    assert calls[0]["headers"]["Accept-Encoding"] == "identity"
