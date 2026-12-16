"""API 共享工具 — tasks_hf.py 和 tests_hf.py 复用。"""

from __future__ import annotations

import os
import threading
import time


def get_vps_relay_url() -> str:
    """获取 VPS 中继地址。"""
    try:
        from ..services.config_service import get_global_setting
        url = get_global_setting("VPS_RELAY_URL") or ""
        if url:
            return url.rstrip("/")
    except Exception:
        pass
    return os.environ.get("VPS_RELAY_URL", "").rstrip("/")


# ═══════════════════════════════════════════════════════════
# 外部状态短缓存（stale-while-revalidate）
# ═══════════════════════════════════════════════════════════

_external_status_cache: dict[str, dict] = {}
_external_status_lock = threading.Lock()


def _refresh_external_status(key: str, fetch_fn) -> None:
    try:
        value = fetch_fn()
    except Exception as e:
        value = {"ok": False, "error": f"{type(e).__name__}: {e}"}
    with _external_status_lock:
        _external_status_cache[key] = {
            "value": value,
            "ts": time.monotonic(),
            "refreshing": False,
        }


def get_cached_external_status(key: str, ttl: float, fetch_fn, force: bool = False):
    """获取外部服务状态（带 TTL 缓存，过期时后台刷新）。

    - 无缓存或 force=True：同步调用 fetch_fn 并写入缓存；
    - 缓存未过期：直接返回缓存值；
    - 缓存已过期：先返回旧值，同时后台线程刷新，避免轮询请求卡在外部 HTTP 上。
    """
    now = time.monotonic()
    with _external_status_lock:
        entry = _external_status_cache.get(key)
        if entry is not None and not force:
            if now - entry["ts"] >= ttl and not entry["refreshing"]:
                entry["refreshing"] = True
                threading.Thread(
                    target=_refresh_external_status,
                    args=(key, fetch_fn),
                    daemon=True,
                    name=f"ext-status-{key[:24]}",
                ).start()
            return entry["value"]

    value = fetch_fn()
    with _external_status_lock:
        _external_status_cache[key] = {
            "value": value,
            "ts": time.monotonic(),
            "refreshing": False,
        }
    return value
