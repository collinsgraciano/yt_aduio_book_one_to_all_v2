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
    cron_expr: str = ""
    count: int = 3
    # 调度方式：cron（固定 Cron）/ daily_random（约 24 小时一次 + 随机错峰，窗口用于首次/恢复打散）
    schedule_mode: str = "cron"
    random_start: str = ""
    random_end: str = ""


@router.post("/preview-cron")
def preview_cron(body: PreviewCronRequest):
    """校验调度规则并预览（服务器本地时区）。

    - cron 模式：校验 Cron 表达式并返回接下来 N 次执行时间（与调度器共用 croniter）；
    - daily_random 模式：校验错峰窗口，返回下一次窗口的最早/最晚可选时间（首次/长期停用恢复时在此窗口内随机打散，之后每次执行完约 24 小时一次、±30 分钟随机错峰）。
    """
    try:
        mode = scheduler_service.normalize_schedule_mode(body.schedule_mode)
    except ValueError as e:
        return {"valid": False, "error": str(e), "next_runs": []}

    if mode == scheduler_service.SCHEDULE_MODE_DAILY_RANDOM:
        try:
            sm, em = scheduler_service.validate_random_window(body.random_start, body.random_end)
            earliest, latest = scheduler_service.random_window_slots(body.random_start, body.random_end)
        except ValueError as e:
            return {"valid": False, "mode": mode, "error": str(e), "next_runs": []}
        return {
            "valid": True,
            "mode": mode,
            "random_start": scheduler_service._format_hhmm(sm),
            "random_end": scheduler_service._format_hhmm(em),
            "next_window": {
                "earliest": {"iso": earliest.isoformat(), "text": earliest.strftime("%Y-%m-%d %H:%M")},
                "latest": {"iso": latest.isoformat(), "text": latest.strftime("%Y-%m-%d %H:%M")},
            },
            "server_now": datetime.now(timezone.utc).astimezone().isoformat(),
            "timezone": datetime.now().astimezone().tzname(),
        }

    expr = (body.cron_expr or "").strip()
    if not expr:
        return {"valid": False, "mode": mode, "error": "请输入 Cron 表达式", "next_runs": []}
    try:
        if not scheduler_service._validate_cron(expr):
            return {"valid": False, "mode": mode, "error": f"无效的 Cron 表达式: {expr}", "next_runs": []}
    except Exception as e:
        return {"valid": False, "mode": mode, "error": f"Cron 校验异常: {e}", "next_runs": []}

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
            "mode": mode,
            "next_runs": runs,
            "server_now": datetime.now(timezone.utc).astimezone().isoformat(),
            "timezone": datetime.now().astimezone().tzname(),
        }
    except Exception as e:
        return {"valid": False, "mode": mode, "error": f"Cron 解析失败: {e}", "next_runs": []}


class CreateScheduledTaskRequest(BaseModel):
    channel_name: str
    cron_expr: str = ""
    name: str = ""
    category: str = ""
    group_name: str = ""
    config_overrides: dict | None = None
    is_enabled: bool = True
    schedule_mode: str = "cron"
    random_start: str = ""
    random_end: str = ""


class BatchCreateScheduledTaskRequest(BaseModel):
    channel_names: list[str]
    cron_expr: str = ""
    name: str = ""
    category: str = ""
    group_name: str = ""
    config_overrides: dict | None = None
    is_enabled: bool = True
    schedule_mode: str = "cron"
    random_start: str = ""
    random_end: str = ""


class BatchDeleteScheduledTaskRequest(BaseModel):
    schedule_ids: list[int]


class BatchScheduledIdsRequest(BaseModel):
    schedule_ids: list[int]


class BatchToggleScheduledTaskRequest(BaseModel):
    schedule_ids: list[int]
    enabled: bool


class BatchSetGroupRequest(BaseModel):
    schedule_ids: list[int]
    group_name: str = ""


class BatchSetOverridesRequest(BaseModel):
    schedule_ids: list[int]
    config_overrides: dict | None = None
    # merge：合并到各任务现有覆盖；replace：整体替换（空对象即清除全部覆盖）
    mode: str = "merge"


class UpdateScheduledTaskRequest(BaseModel):
    channel_name: str | None = None
    cron_expr: str | None = None
    name: str | None = None
    category: str | None = None
    group_name: str | None = None
    config_overrides: dict | None = None
    schedule_mode: str | None = None
    random_start: str | None = None
    random_end: str | None = None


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
            schedule_mode=body.schedule_mode,
            random_start=body.random_start,
            random_end=body.random_end,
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
        schedule_mode=body.schedule_mode,
        random_start=body.random_start,
        random_end=body.random_end,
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
            schedule_mode=body.schedule_mode,
            random_start=body.random_start,
            random_end=body.random_end,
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


class SkipTodayRequest(BaseModel):
    # 前端浏览器时区偏移（分钟，东八区 = 480）；不传则按服务器本地时区判断「今天」
    tz_offset_minutes: int | None = None


@router.post("/{schedule_id}/skip-today")
def skip_scheduled_task_today(schedule_id: int, body: SkipTodayRequest | None = None):
    """跳过该任务今天的定时执行（下次执行顺延到明天）。"""
    try:
        result = scheduler_service.skip_scheduled_task_today(
            schedule_id, tz_offset_minutes=body.tz_offset_minutes if body else None)
        return {"ok": True, **result}
    except ValueError as e:
        raise HTTPException(status_code=404, detail=str(e))


# ═══════════════════════════════════════════
# 批量操作（M1）
# ═══════════════════════════════════════════

def _require_ids(schedule_ids: list[int]) -> list[int]:
    if not schedule_ids:
        raise HTTPException(status_code=400, detail="请先选择至少一个定时任务")
    # 去重且保持顺序
    return list(dict.fromkeys(schedule_ids))


@router.post("/batch-toggle")
def batch_toggle_scheduled_tasks(body: BatchToggleScheduledTaskRequest):
    """批量启用/禁用定时任务；状态已一致的任务计入 skipped（不重算下次时间）。"""
    ids = _require_ids(body.schedule_ids)
    result = scheduler_service.batch_set_scheduled_tasks_enabled(ids, body.enabled)
    return {"ok": True, **result}


@router.post("/batch-set-group")
def batch_set_scheduled_tasks_group(body: BatchSetGroupRequest):
    """批量修改定时任务分组（留空 = 清除分组）。"""
    ids = _require_ids(body.schedule_ids)
    result = scheduler_service.batch_set_scheduled_tasks_group(ids, body.group_name)
    return {"ok": True, **result}


@router.post("/batch-set-overrides")
def batch_set_scheduled_tasks_overrides(body: BatchSetOverridesRequest):
    """批量修改定时任务的运行配置覆盖（支持 merge 合并 / replace 替换）。"""
    ids = _require_ids(body.schedule_ids)
    try:
        result = scheduler_service.batch_set_scheduled_tasks_overrides(
            ids, body.config_overrides, body.mode,
        )
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    return {"ok": True, **result}


@router.post("/batch-run-now")
def batch_run_scheduled_tasks_now(body: BatchScheduledIdsRequest):
    """批量立即执行定时任务（单次最多 20 个）。"""
    ids = _require_ids(body.schedule_ids)
    result = scheduler_service.batch_run_scheduled_tasks_now(ids)
    return {"ok": True, **result}


class BatchSkipTodayRequest(BaseModel):
    schedule_ids: list[int]
    tz_offset_minutes: int | None = None


@router.post("/batch-skip-today")
def batch_skip_scheduled_tasks_today(body: BatchSkipTodayRequest):
    """批量跳过今天的定时执行（下次执行顺延到明天）。"""
    ids = _require_ids(body.schedule_ids)
    result = scheduler_service.batch_skip_scheduled_tasks_today(
        ids, tz_offset_minutes=body.tz_offset_minutes)
    return {"ok": True, **result}


@router.post("/batch-clone")
def batch_clone_scheduled_tasks(body: BatchScheduledIdsRequest):
    """批量克隆定时任务（副本默认禁用，单次最多 20 个）。"""
    ids = _require_ids(body.schedule_ids)
    result = scheduler_service.clone_scheduled_tasks(ids)
    return {"ok": True, **result}
