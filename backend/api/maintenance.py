"""运维维护 API — 残留状态清理（book_processing_states）。"""

from __future__ import annotations

from fastapi import APIRouter, HTTPException

from ..services import state_cleanup_service

router = APIRouter(prefix="/api/maintenance", tags=["运维维护"])


@router.get("/state-cleanup")
def get_state_cleanup_status():
    """查看残留状态清理配置与最近一次执行结果。"""
    return {
        "ttl_hours": state_cleanup_service.get_ttl_hours(),
        "interval_minutes": state_cleanup_service.INTERVAL_SECONDS // 60,
        "last_result": state_cleanup_service.get_last_result(),
    }


@router.post("/state-cleanup")
def run_state_cleanup(dry_run: bool = False, ttl_hours: int | None = None):
    """立即执行一次残留状态清理（dry_run=true 只统计不删除）。"""
    if ttl_hours is not None and not (0 <= int(ttl_hours) <= 720):
        raise HTTPException(status_code=400, detail="ttl_hours 必须在 0-720 之间")
    try:
        return state_cleanup_service.run_once(ttl_hours=ttl_hours, dry_run=dry_run)
    except Exception as e:  # noqa: BLE001
        raise HTTPException(status_code=500, detail=f"清理失败: {e}")
