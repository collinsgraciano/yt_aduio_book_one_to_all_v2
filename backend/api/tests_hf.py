"""HF 外包测试实验转发层 — 轻量 HTTP 转发，零算力逻辑。

与轨道A 的 tests.py（重量级，直接跑 pipeline）形成对照：
- 选空闲测试 Worker → 转发请求 → 透传响应
- 不导入 pipeline，不获取串行锁，不消耗 VPS 算力

Worker 地址唯一数据源：VPS 中继 GET /api/worker-urls（由中继面板「Worker 地址」维护）。
仅在中继不可用时回退读取旧配置（global_settings.HF_TEST_WORKER_URLS / 环境变量），
避免与中继面板重复维护两份地址列表。

VPS 中继地址：
  1. global_settings 表的 VPS_RELAY_URL 键
  2. 环境变量 VPS_RELAY_URL
"""

from __future__ import annotations

import os
import logging
import threading
import time

import requests
from fastapi import APIRouter

from .shared import get_vps_relay_url as _get_vps_relay_url
from .shared import get_cached_external_status, relay_auth_headers
from .test_models import (
    AiTestRequest,
    UploadTestRequest,
    TgDownloadTestRequest,
    BgmDownloadRequest,
    BgmMixRequest,
)

router = APIRouter(prefix="/api/tests-hf", tags=["HF外包测试"])
logger = logging.getLogger(__name__)

# 测试 Worker HTTP 转发超时（秒）
_FORWARD_TIMEOUT = 300
_HEALTH_TIMEOUT = 8


# ═══════════════════════════════════════════════════════════
# 配置读取
# ═══════════════════════════════════════════════════════════

_worker_urls_cache: dict = {"urls": [], "ts": 0.0}
_worker_urls_lock = threading.Lock()
_WORKER_URLS_CACHE_TTL = 10.0


def _normalize_worker_urls(items) -> list[str]:
    urls: list[str] = []
    for item in items or []:
        url = str(item or "").strip().rstrip("/")
        if url and url not in urls:
            urls.append(url)
    return urls


def _get_test_worker_urls(force: bool = False) -> list[str]:
    """获取 Worker URL 列表（中继 /api/worker-urls 唯一数据源，短缓存）。"""
    now = time.monotonic()
    with _worker_urls_lock:
        if not force and (now - _worker_urls_cache["ts"]) < _WORKER_URLS_CACHE_TTL:
            return list(_worker_urls_cache["urls"])

    urls: list[str] = []
    relay_url = _get_vps_relay_url()
    if relay_url:
        try:
            resp = requests.get(
                f"{relay_url}/api/worker-urls",
                timeout=5,
                headers=relay_auth_headers(),
            )
            if resp.status_code == 200:
                data = resp.json()
                urls = _normalize_worker_urls(data.get("worker_urls") if isinstance(data, dict) else [])
        except Exception as e:
            logger.debug("从中继获取 Worker 地址失败: %s", e)

    if not urls:
        # 兼容旧部署兜底：仅在中继不可用/未返回时读取遗留配置
        raw = ""
        try:
            from ..services.config_service import get_global_setting
            raw = get_global_setting("HF_TEST_WORKER_URLS") or ""
        except Exception:
            pass
        if not raw:
            raw = os.environ.get("HF_TEST_WORKER_URLS", "")
        urls = _normalize_worker_urls(raw.split(",") if raw else [])

    with _worker_urls_lock:
        _worker_urls_cache["urls"] = list(urls)
        _worker_urls_cache["ts"] = time.monotonic()
    return list(urls)


# ═══════════════════════════════════════════════════════════
# Worker 选择
# ═══════════════════════════════════════════════════════════

def _check_worker_health(worker_url: str) -> dict | None:
    """检查测试 Worker 健康状态，返回 {ok, worker_id, busy} 或 None。"""
    try:
        resp = requests.get(f"{worker_url}/health", timeout=_HEALTH_TIMEOUT)
        if resp.status_code == 200:
            return resp.json()
    except Exception as e:
        logger.debug("测试 Worker 健康检查失败 %s: %s", worker_url, e)
    return None


def _pick_idle_test_worker() -> tuple[str | None, str]:
    """选取一个空闲的测试 Worker，返回 (worker_url, message)。"""
    urls = _get_test_worker_urls()
    if not urls:
        return None, "未配置 HF Worker 地址（请在中继面板维护 Worker 地址列表）"

    for url in urls:
        health = _check_worker_health(url)
        if not health or not health.get("ok"):
            continue
        if health.get("busy"):
            continue
        return url, ""

    return None, "所有测试 Worker 均忙碌或离线，请稍后重试（HF Space 冷启动可能需 30-60 秒）"


# ═══════════════════════════════════════════════════════════
# 转发端点
# ═══════════════════════════════════════════════════════════

@router.get("/workers")
def list_test_workers(force: bool = False):
    """查询所有测试 Worker 的健康状态（短缓存，避免每次页面加载同步探测外部 Worker）。"""
    urls = _get_test_worker_urls()
    if not urls:
        return {"workers": [], "total": 0, "online": 0, "idle": 0}

    def _fetch():
        workers = []
        for url in urls:
            health = _check_worker_health(url)
            ok = bool(health and health.get("ok"))
            # 统一槽位池：free_slots/total_slots 反映流水线+测试共享容量（total_slots=0 表示不限制）。
            # 流水线是否在跑参考 free_slots/in_use_slots（池内剩余或占用情况）。
            free_slots = health.get("free_slots") if ok else None
            total_slots = health.get("total_slots") if ok else None
            in_use_slots = health.get("in_use_slots") if ok else None
            if ok and total_slots == 0:
                # total_slots=0 表示不限制：只要当前有任务在跑就算忙
                pipeline_busy = (in_use_slots or 0) > 0
            else:
                pipeline_busy = (free_slots <= 0) if (ok and free_slots is not None) else None
            workers.append({
                "url": url,
                "ok": ok,
                "busy": health.get("busy", False) if health else None,
                "worker_id": health.get("worker_id", "") if health else "",
                "free_slots": free_slots,
                "total_slots": total_slots,
                "in_use_slots": in_use_slots,
                "pipeline_busy": pipeline_busy,
                "batch_running": bool(health.get("batch_running")) if ok else None,
            })
        return {
            "workers": workers,
            "total": len(workers),
            "online": sum(1 for w in workers if w["ok"]),
            "idle": sum(1 for w in workers if w["ok"] and not w["busy"]),
            "pipeline_idle": sum(1 for w in workers if w["ok"] and w["pipeline_busy"] is False),
            "pipeline_busy": sum(1 for w in workers if w["ok"] and w["pipeline_busy"]),
        }

    return get_cached_external_status(
        "test_workers:" + ",".join(urls), 30.0, _fetch, force=force,
    )


def _forward_run_sync(worker_url: str, job_type: str, params: dict, channel: str = "") -> dict:
    """调用 HF 测试 Worker 的 /run-sync 端点同步执行测试。

    测试 Worker 统一使用 /run-sync 接口，通过 job_type 区分测试类型。
    返回格式与本机 tests.py 一致（直接返回 result 内容）。
    """
    try:
        resp = requests.post(
            f"{worker_url}/run-sync",
            json={"job_type": job_type, "params": params, "channel": channel},
            timeout=_FORWARD_TIMEOUT,
            headers=relay_auth_headers(),
        )
        data = resp.json()
        if data.get("ok"):
            return data.get("result", data)
        # Worker 返回错误
        return {
            "success": False,
            "error": data.get("error", "Worker 返回未知错误"),
            "logs": data.get("traceback", ""),
        }
    except requests.exceptions.ConnectionError as e:
        return {"success": False, "error": f"连接 HF Worker 失败（可能正在冷启动）: {e}", "logs": ""}
    except Exception as e:
        return {"success": False, "error": f"转发异常: {type(e).__name__}: {e}", "logs": ""}


@router.post("/ai")
def test_ai_hf(body: AiTestRequest):
    """转发 AI 测试到 HF 测试 Worker。"""
    worker_url, msg = _pick_idle_test_worker()
    if not worker_url:
        return {"success": False, "error": msg, "logs": ""}
    return _forward_run_sync(worker_url, "test_ai", body.model_dump())


@router.post("/upload")
def test_upload_hf(body: UploadTestRequest):
    """转发 YouTube 上传测试到 HF 测试 Worker。"""
    channel_name = body.channel_name.strip()
    if not channel_name:
        from ..services.config_service import get_global_setting
        channel_name = get_global_setting("YOUTUBE_CHANNEL_NAME") or ""
    if not channel_name:
        return {"success": False, "error": "未指定频道名", "logs": ""}

    worker_url, msg = _pick_idle_test_worker()
    if not worker_url:
        return {"success": False, "error": msg, "logs": ""}
    return _forward_run_sync(worker_url, "test_upload", {"channel_name": channel_name}, channel=channel_name)


@router.post("/tg-download")
def test_tg_download_hf(body: TgDownloadTestRequest):
    """转发 TG 音频下载测试到 HF 测试 Worker。"""
    worker_url, msg = _pick_idle_test_worker()
    if not worker_url:
        return {"success": False, "error": msg, "logs": ""}
    return _forward_run_sync(worker_url, "test_tg_download", body.model_dump())


@router.post("/bgm/download")
def bgm_download_hf(body: BgmDownloadRequest):
    """转发 BGM 音频下载到 HF 测试 Worker。

    Worker 下载的文件保存在 Worker 本地，返回文件名列表。
    后续混音测试可使用返回的文件名作为 input_file。
    """
    worker_url, msg = _pick_idle_test_worker()
    if not worker_url:
        return {"success": False, "error": msg, "logs": ""}
    params = {"count": body.count, "book_id": body.book_id}
    result = _forward_run_sync(worker_url, "test_bgm", params)
    # 记录 Worker URL，供后续混音使用
    if isinstance(result, dict):
        result["_worker_url"] = worker_url
    return result


@router.post("/bgm/mix")
def bgm_mix_hf(body: BgmMixRequest):
    """转发 BGM 混音到 HF 测试 Worker（同步执行）。

    测试 Worker 的 /run-sync 为同步接口，混音完成后直接返回结果。
    input_file 应为之前 /bgm/download 返回的文件名。
    """
    worker_url, msg = _pick_idle_test_worker()
    if not worker_url:
        return {"success": False, "error": msg, "logs": ""}
    if not body.input_file:
        return {"success": False, "error": "请先下载音频并选择输入文件", "logs": ""}
    return _forward_run_sync(worker_url, "test_bgm", body.model_dump())
