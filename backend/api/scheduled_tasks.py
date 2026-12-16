"""定时任务 API — 管理定时执行 HF 外包任务的调度规则。"""

from __future__ import annotations

import logging
from datetime import datetime, timezone

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel

from ..services import scheduler_service

router = APIRouter(prefix="/api/scheduled-tasks", tags=["定时任务"])
logger = logging.getLogger(__name__)


@router.get("/server-time")
def get_server_time():
    """获取服务器当前时间（用于前端显示倒计时参考）。"""
    now = datetime.now(timezone.utc)
    return {
        "utc": now.isoformat(),
        "local": now.astimezone().isoformat(),
        "timezone": now.astimezone().tzname(),
    }


class PreviewCronRequest(BaseModel):
    cron_expr: str
    count: int = 3


@router.post("/preview-cron")
def preview_cron(body: PreviewCronRequest):
    """校验 Cron 表达式并预览接下来 N 次执行时间（服务器本地时区）。

    供创建/编辑表单实时校验使用；校验逻辑与调度器共用 croniter，避免前后端判断不一致。
    """
    expr = (body.cron_expr or "").strip()
    if not expr:
        return {"valid": False, "error": "请输入 Cron 表达式", "next_runs": []}
    try:
        if not scheduler_service._validate_cron(expr):
            return {"valid": False, "error": f"无效的 Cron 表达式: {expr}", "next_runs": []}
    except Exception as e:
        return {"valid": False, "error": f"Cron 校验异常: {e}", "next_runs": []}

    count = max(1, min(int(body.count or 3), 5))
    try:
        from croniter import croniter
        it = croniter(expr, datetime.now(timezone.utc))
        runs = []
        for _ in range(count):
            dt = it.get_next(datetime).astimezone()
            runs.append({"iso": dt.isoformat(), "text": dt.strftime("%Y-%m-%d %H:%M")})
        return {
            "valid": True,
            "next_runs": runs,
            "server_now": datetime.now(timezone.utc).astimezone().isoformat(),
            "timezone": datetime.now().astimezone().tzname(),
        }
    except Exception as e:
        return {"valid": False, "error": f"Cron 解析失败: {e}", "next_runs": []}


class CreateScheduledTaskRequest(BaseModel):
    channel_name: str
    cron_expr: str
    name: str = ""
    category: str = ""
    group_name: str = ""
    config_overrides: dict | None = None
    is_enabled: bool = True


class BatchCreateScheduledTaskRequest(BaseModel):
    channel_names: list[str]
    cron_expr: str
    name: str = ""
    category: str = ""
    group_name: str = ""
    config_overrides: dict | None = None
    is_enabled: bool = True


class BatchDeleteScheduledTaskRequest(BaseModel):
    schedule_ids: list[int]


class UpdateScheduledTaskRequest(BaseModel):
    channel_name: str | None = None
    cron_expr: str | None = None
    name: str | None = None
    category: str | None = None
    group_name: str | None = None
    config_overrides: dict | None = None


@router.get("")
def list_scheduled_tasks(group_name: str = ""):
    """获取所有定时任务（可选按分组筛选）。"""
    tasks = scheduler_service.list_scheduled_tasks(group_name=group_name)
    return {"tasks": tasks, "total": len(tasks)}


@router.get("/groups")
def list_groups():
    """获取所有定时任务分组列表。"""
    groups = scheduler_service.list_groups()
    return {"groups": groups}


@router.post("")
def create_scheduled_task(body: CreateScheduledTaskRequest):
    """创建定时任务。"""
    try:
        task = scheduler_service.create_scheduled_task(
            channel_name=body.channel_name,
            cron_expr=body.cron_expr,
            name=body.name,
            category=body.category,
            group_name=body.group_name,
            config_overrides=body.config_overrides,
            is_enabled=body.is_enabled,
        )
        return {"ok": True, "task": task}
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))


@router.post("/batch-create")
def batch_create_scheduled_tasks(body: BatchCreateScheduledTaskRequest):
    """批量为多个频道创建相同的定时任务。"""
    if not body.channel_names:
        raise HTTPException(status_code=400, detail="请至少选择一个频道")
    results = scheduler_service.create_scheduled_tasks_batch(
        channel_names=body.channel_names,
        cron_expr=body.cron_expr,
        name=body.name,
        category=body.category,
        group_name=body.group_name,
        config_overrides=body.config_overrides,
        is_enabled=body.is_enabled,
    )
    succeeded = sum(1 for r in results if r["ok"])
    return {"ok": True, "results": results, "succeeded": succeeded, "failed": len(results) - succeeded}


@router.put("/{schedule_id}")
def update_scheduled_task(schedule_id: int, body: UpdateScheduledTaskRequest):
    """更新定时任务。"""
    try:
        task = scheduler_service.update_scheduled_task(
            schedule_id,
            channel_name=body.channel_name,
            cron_expr=body.cron_expr,
            name=body.name,
            category=body.category,
            group_name=body.group_name,
            config_overrides=body.config_overrides,
        )
        return {"ok": True, "task": task}
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))


@router.delete("/all")
def delete_all_scheduled_tasks():
    """删除所有定时任务。"""
    result = scheduler_service.delete_all_scheduled_tasks()
    return {"ok": True, "deleted": result["deleted"]}


@router.delete("/{schedule_id}")
def delete_scheduled_task(schedule_id: int):
    """删除定时任务。"""
    result = scheduler_service.delete_scheduled_task(schedule_id)
    if not result["deleted"]:
        raise HTTPException(status_code=404, detail="定时任务不存在")
    return {"ok": True, "deleted": True}


@router.post("/batch-delete")
def batch_delete_scheduled_tasks(body: BatchDeleteScheduledTaskRequest):
    """批量删除定时任务。"""
    if not body.schedule_ids:
        raise HTTPException(status_code=400, detail="请提供要删除的定时任务 ID 列表")
    result = scheduler_service.delete_scheduled_tasks(body.schedule_ids)
    return {"ok": True, "deleted": result["deleted"], "total": result["total"]}


@router.post("/{schedule_id}/toggle")
def toggle_scheduled_task(schedule_id: int):
    """启用/禁用定时任务。"""
    try:
        task = scheduler_service.toggle_scheduled_task(schedule_id)
        return {"ok": True, "task": task}
    except ValueError as e:
        raise HTTPException(status_code=404, detail=str(e))


@router.post("/{schedule_id}/run-now")
def run_scheduled_task_now(schedule_id: int):
    """手动触发定时任务（不影响下次调度时间）。"""
    try:
        result = scheduler_service.run_scheduled_task_now(schedule_id)
        return {"ok": True, "result": result}
    except ValueError as e:
        raise HTTPException(status_code=404, detail=str(e))
