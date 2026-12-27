"""频道播放量统计 API。"""

from __future__ import annotations

from fastapi import APIRouter, HTTPException, Query

from ..services import analytics_service

router = APIRouter(prefix="/api/analytics", tags=["播放量统计"])


@router.get("/overview")
def get_overview():
    """频道播放量汇总（只读快照表，不触发抓取）。"""
    rows = analytics_service.get_overview()
    latest = max((r["snapshot_date"] for r in rows if r.get("snapshot_date")), default=None)
    total_views = sum(r["total_views"] or 0 for r in rows)
    return {"channels": rows, "latest_date": latest, "total_views": total_views}


@router.get("/daily")
def get_daily(month: str | None = Query(default=None, description="月份 YYYY-MM，缺省为当前月（北京时间）")):
    """指定月份逐日播放量（日历视图与折线图共用同一份数据）。"""
    try:
        return analytics_service.get_daily_stats(month)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))


@router.post("/sync")
def sync_now():
    """手动刷新：立即重新抓取全部启用频道并覆盖今日快照。"""
    return analytics_service.sync_all(force=True)
