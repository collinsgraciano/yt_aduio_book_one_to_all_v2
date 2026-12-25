"""Hugging Face 数据集音频缓存模块（三级取源 · 第一级）。

数据来源：公开 dataset（默认 PeterllTaylor/tg-aduio），内容为旧项目 Telegram
音频缓存（已 DeepFilter 降噪）的镜像，key 布局与 audiobook_chapters 表的
book_id / chapter_id 一一对应：

    audio/<book_id>/<chapter_id>.mp3

直链形式：
    https://huggingface.co/datasets/<repo>/resolve/<revision>/audio/<book_id>/<chapter_id>.mp3

特点：匿名可下、支持 Range/206 断点续传、无 20MB 限制；Worker 运行在 HF Space 上，
与数据集同处 HF 基础设施，无需经 VPS /tg-api 中继转发。

三级取源顺序（见 pipeline/audio.py download_chapter_items）：
    1. HF 数据集缓存（本模块）→ 跳过原始下载与 DeepFilter
    2. Telegram 缓存（pipeline/tg_audio.py）→ 跳过原始下载与 DeepFilter
    3. 掌阅原始直链 + DeepFilter 降噪
"""

from __future__ import annotations

import os
import random
import shutil
import time
from urllib.parse import quote

import requests

from . import config as cfg
from .runtime import log

_DEFAULT_TIMEOUT_SECONDS = 300
_CHUNK_SIZE = 128 * 1024


# ============================================================================
# 配置读取
# ============================================================================

def _hf_repo_and_revision() -> tuple[str, str]:
    """返回 (repo, revision)，未配置时 repo 为空串。"""
    repo = str(getattr(cfg, "HF_AUDIO_REPO", "") or "").strip().strip("/")
    revision = str(getattr(cfg, "HF_AUDIO_REVISION", "") or "main").strip() or "main"
    return repo, revision


def _is_hf_cache_enabled() -> bool:
    """HF 音频缓存是否启用（开关打开且配置了数据集仓库）。"""
    if not bool(getattr(cfg, "ENABLE_HF_AUDIO_CACHE", True)):
        return False
    repo, _ = _hf_repo_and_revision()
    return bool(repo)


def _hf_timeout() -> tuple[float, float]:
    """返回 (connect_timeout, read_timeout)。"""
    try:
        total = float(getattr(cfg, "HF_AUDIO_TIMEOUT_SECONDS", _DEFAULT_TIMEOUT_SECONDS) or _DEFAULT_TIMEOUT_SECONDS)
    except (TypeError, ValueError):
        total = _DEFAULT_TIMEOUT_SECONDS
    total = max(10.0, total)
    return (min(30.0, total), total)


def _hf_headers() -> dict:
    """请求头：固定 UA + identity 编码，配置了只读 Token 时附带 Bearer。"""
    headers = {"User-Agent": "audiobook-pipeline/1.0", "Accept-Encoding": "identity"}
    token = str(getattr(cfg, "HF_AUDIO_TOKEN", "") or "").strip()
    if token:
        headers["Authorization"] = f"Bearer {token}"
    return headers


def _check_stop_requested() -> bool:
    """复用 pipeline 的停止标志检查（延迟导入避免循环依赖）。"""
    try:
        from .tg_audio import _check_stop_requested as _tg_check_stop
        return bool(_tg_check_stop())
    except Exception:
        return False


# ============================================================================
# URL 构建
# ============================================================================

def build_hf_audio_url(book_id, chapter_id, repo: str | None = None, revision: str | None = None) -> str:
    """构建章节音频在 HF 数据集中的直链。

    key 布局：audio/<book_id>/<chapter_id>.mp3（chapter_id 为章节序号 id，不补零）。
    """
    cfg_repo, cfg_revision = _hf_repo_and_revision()
    repo = str(repo if repo is not None else cfg_repo).strip().strip("/")
    revision = str(revision if revision is not None else cfg_revision).strip() or "main"
    return (
        f"https://huggingface.co/datasets/{repo}/resolve/{quote(revision, safe='')}"
        f"/audio/{quote(str(book_id).strip(), safe='')}/{quote(str(chapter_id).strip(), safe='')}.mp3"
    )


# ============================================================================
# 下载
# ============================================================================

def _stream_to_tmp(url: str, tmp_path: str, headers: dict, timeout: tuple[float, float]) -> dict:
    """向 tmp_path 下载一次（tmp 已存在时用 Range 断点续传）。

    返回 {"status": ..., "http": int, "size": int, "error": str}
    status 取值：
      ok        下载完成且大小校验通过
      not_found 404（HF 无此文件，非错误，调用方回退下一级）
      forbidden 401/403（鉴权/配置问题，调用方回退下一级）
      incomplete 传输中断 / 大小不符（可续传重试，保留 tmp）
      http_error 其它非 200/206 状态码
      network    连接/读取异常（可重试，保留 tmp）
    """
    offset = os.path.getsize(tmp_path) if os.path.exists(tmp_path) else 0
    req_headers = dict(headers)
    if offset > 0:
        req_headers["Range"] = f"bytes={offset}-"

    try:
        resp = requests.get(url, headers=req_headers, stream=True, timeout=timeout)
    except Exception as e:  # noqa: BLE001 - 网络异常统一归类重试
        return {"status": "network", "http": 0, "size": offset, "error": f"{type(e).__name__}: {e}"}

    with resp:
        code = resp.status_code
        if code == 404:
            return {"status": "not_found", "http": 404, "size": 0, "error": "HF 数据集中无此文件(404)"}
        if code in (401, 403):
            return {
                "status": "forbidden",
                "http": code,
                "size": 0,
                "error": f"HF 拒绝访问({code})，请检查 HF_AUDIO_REPO / HF_AUDIO_TOKEN",
            }
        if code == 416:
            # 续传偏移量不合法（多为 tmp 损坏或超长）：清掉重来
            try:
                os.remove(tmp_path)
            except OSError:
                pass
            return {"status": "incomplete", "http": 416, "size": 0, "error": "Range 416，已清理临时文件重试"}
        if code not in (200, 206):
            return {"status": "http_error", "http": code, "size": 0, "error": f"HTTP {code}"}

        append = code == 206 and offset > 0
        if code == 200:
            offset = 0

        # 期望总大小（用于完整性校验）
        expected: int | None = None
        if code == 206:
            content_range = resp.headers.get("Content-Range", "")
            # 形如 "bytes 100-199/200"
            if "/" in content_range:
                total_part = content_range.rsplit("/", 1)[-1].strip()
                if total_part.isdigit():
                    expected = int(total_part)
        else:
            content_length = (resp.headers.get("Content-Length") or "").strip()
            if content_length.isdigit():
                expected = int(content_length)

        mode = "ab" if append else "wb"
        size = offset
        try:
            with open(tmp_path, mode) as f:
                for chunk in resp.iter_content(chunk_size=_CHUNK_SIZE):
                    if chunk:
                        f.write(chunk)
                        size += len(chunk)
        except Exception as e:  # noqa: BLE001 - 传输中断保留 tmp 以便续传
            return {"status": "incomplete", "http": code, "size": size, "error": f"传输中断: {type(e).__name__}: {e}"}

        if size == 0:
            return {"status": "incomplete", "http": code, "size": 0, "error": "下载内容为空"}
        if expected is not None and size != expected:
            return {
                "status": "incomplete",
                "http": code,
                "size": size,
                "error": f"大小不符: 实得 {size} 字节，期望 {expected} 字节",
            }
        return {"status": "ok", "http": code, "size": size, "error": ""}


def download_audio_from_hf(book_id, chapter_id, save_path: str, max_retries: int = 3) -> dict:
    """从 HF 数据集下载已降噪章节音频到 save_path。

    返回 {"ok": bool, "error": str, "file_size": int, "not_found": bool, "url": str}
      - not_found=True 表示该章节不在 HF 缓存中（404），调用方应回退下一级，不视为错误；
      - 网络错误 / 大小不符按 max_retries 重试（利用断点续传）；
      - 401/403 立即返回失败（不重试），调用方回退下一级。
    """
    url = build_hf_audio_url(book_id, chapter_id)
    result = {"ok": False, "error": "", "file_size": 0, "not_found": False, "url": url}
    if not str(book_id or "").strip() or not str(chapter_id or "").strip():
        result["error"] = "book_id / chapter_id 为空"
        return result

    if os.path.exists(save_path) and os.path.getsize(save_path) > 0:
        result["ok"] = True
        result["file_size"] = os.path.getsize(save_path)
        return result

    os.makedirs(os.path.dirname(save_path) or ".", exist_ok=True)
    tmp_path = save_path + ".hftmp"
    headers = _hf_headers()
    timeout = _hf_timeout()
    attempts = max(1, int(max_retries or 1))
    last_error = ""

    for attempt in range(1, attempts + 1):
        if _check_stop_requested():
            result["error"] = "用户手动停止"
            return result

        r = _stream_to_tmp(url, tmp_path, headers, timeout)
        status = r["status"]

        if status == "ok":
            try:
                shutil.move(tmp_path, save_path)
            except OSError as e:
                result["error"] = f"保存文件失败: {e}"
                return result
            result["ok"] = True
            result["file_size"] = os.path.getsize(save_path)
            return result

        if status in ("not_found", "forbidden"):
            try:
                if os.path.exists(tmp_path):
                    os.remove(tmp_path)
            except OSError:
                pass
            result["not_found"] = status == "not_found"
            result["error"] = r["error"]
            return result

        last_error = r["error"]
        log.warning(
            "[HF缓存] 下载失败 (尝试 %d/%d) %s/%s: %s",
            attempt, attempts, book_id, chapter_id, last_error,
        )
        if attempt < attempts:
            delay = min(30.0, 2.0 * attempt) + random.uniform(0, 1.0)
            time.sleep(delay)

    result["error"] = last_error or "下载失败"
    return result


def probe_hf_audio(book_id, chapter_id, repo: str | None = None, revision: str | None = None) -> dict:
    """探测章节音频在 HF 数据集中是否可访问（HEAD，不下载正文），用于测试端点。"""
    url = build_hf_audio_url(book_id, chapter_id, repo=repo, revision=revision)
    info = {"url": url, "status": 0, "exists": False, "size": 0, "error": ""}
    try:
        resp = requests.head(url, headers=_hf_headers(), timeout=(10, 30), allow_redirects=True)
        info["status"] = resp.status_code
        if resp.status_code == 200:
            info["exists"] = True
            content_length = (resp.headers.get("Content-Length") or "").strip()
            if content_length.isdigit():
                info["size"] = int(content_length)
        elif resp.status_code == 404:
            info["error"] = "404：该章节不在 HF 数据集中"
        else:
            info["error"] = f"HTTP {resp.status_code}"
    except Exception as e:  # noqa: BLE001
        info["error"] = f"{type(e).__name__}: {e}"
    return info
