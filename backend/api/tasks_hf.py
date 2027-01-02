"""HF 外包任务转发层 — 流水线任务的 HF 外包入口。

轨道B 入口：把符合条件的 TG 缓存完整书写入 hf_jobs 队列，
由 VPS 中继调度器自动派发给 HF 流水线 Worker 处理。

与轨道A 的 tasks.py（本机直跑 pipeline）形成对照：
- 不启动后台线程跑 pipeline
- 不获取串行锁
- 仅写入 hf_jobs 队列 + 查询状态 + 控制 VPS 调度器

VPS 中继地址配置：
  1. global_settings 表的 VPS_RELAY_URL 键
  2. 环境变量 VPS_RELAY_URL
"""

from __future__ import annotations

import os
import logging

import requests
from fastapi import APIRouter
from pydantic import BaseModel
from psycopg import sql

from ..database import fetch_one, fetch_all, execute as db_execute
from .shared import get_vps_relay_url as _get_vps_relay_url
from .shared import get_cached_external_status, relay_auth_headers

router = APIRouter(prefix="/api/tasks-hf", tags=["HF外包任务"])
logger = logging.getLogger(__name__)

_RELAY_TIMEOUT = 30


# ═══════════════════════════════════════════════════════════
# 请求模型
# ═══════════════════════════════════════════════════════════

class SeedJobsRequest(BaseModel):
    channel_name: str
    category: str = ""  # 可选分类筛选
    config_overrides: dict | None = None  # 定时任务自定义运行配置覆盖


class BatchDeleteJobsRequest(BaseModel):
    job_ids: list[int]


# ═══════════════════════════════════════════════════════════
# 任务投递
# ═══════════════════════════════════════════════════════════

@router.post("/seed")
def seed_jobs(body: SeedJobsRequest):
    """筛选 TG 缓存完整书并写入 hf_jobs 队列。

    调用 VPS 中继的 /api/seed-jobs 端点完成筛选 + 入队。
    调度器会自动派发给空闲的 HF 流水线 Worker。
    """
    relay_url = _get_vps_relay_url()
    if not relay_url:
        return {"ok": False, "error": "未配置 VPS_RELAY_URL（请在全局设置中配置）"}

    try:
        seed_payload = {"channel_name": body.channel_name, "category": body.category}
        if body.config_overrides:
            seed_payload["config_overrides"] = body.config_overrides
        resp = requests.post(
            f"{relay_url}/api/seed-jobs",
            json=seed_payload,
            timeout=_RELAY_TIMEOUT,
            headers=relay_auth_headers(),
        )
        return resp.json()
    except requests.exceptions.ConnectionError as e:
        return {"ok": False, "error": f"连接 VPS 中继失败: {e}"}
    except Exception as e:
        return {"ok": False, "error": f"转发异常: {type(e).__name__}: {e}"}


@router.post("/seed-direct")
def seed_jobs_direct(body: SeedJobsRequest):
    """写入 hf_jobs 队列（保留的旧端点，行为与 /seed 完全一致）。

    筛选逻辑只保留 VPS 中继 /api/seed-jobs 一份实现（按频道维度去重 +
    ON CONFLICT DO NOTHING 幂等插入），本端点直接转发，避免两套 SQL 漂移。
    """
    return seed_jobs(body)


# ═══════════════════════════════════════════════════════════
# 状态查询
# ═══════════════════════════════════════════════════════════

@router.get("/status")
def get_hf_status():
    """查询 HF 外包任务全局状态（直接读数据库）。"""
    row = fetch_one(
        sql.SQL("""
            SELECT
                COUNT(*) FILTER (WHERE job_type = 'tg_cache_pipeline' AND status = 'pending')    AS pending,
                COUNT(*) FILTER (WHERE job_type = 'tg_cache_pipeline' AND status = 'processing') AS processing,
                COUNT(*) FILTER (WHERE job_type = 'tg_cache_pipeline' AND status = 'done')       AS done,
                COUNT(*) FILTER (WHERE job_type = 'tg_cache_pipeline' AND status = 'failed')     AS failed
            FROM public.hf_jobs
        """)
    )
    stats = {
        key: int(row[key]) if row else 0
        for key in ("pending", "processing", "done", "failed")
    }

    recent_jobs = fetch_all(
        sql.SQL(
            "SELECT job_id, job_type, book_id, channel_name, status, worker_id, "
            "created_at, finished_at, error_message "
            "FROM public.hf_jobs ORDER BY created_at DESC LIMIT 30"
        )
    )

    return {
        "stats": stats,
        "recent_jobs": recent_jobs,
    }


@router.get("/jobs")
def list_hf_jobs(
    status: str = "",
    channel_name: str = "",
    channel_q: str = "",
    page: int = 1,
    page_size: int = 20,
):
    """分页查询 HF 外包任务列表。

    - channel_name：频道名精确匹配（兼容旧调用）
    - channel_q：频道名关键词模糊搜索（不区分大小写，可匹配部分频道名）
    """
    page = max(1, page)
    page_size = max(1, min(page_size, 100))
    offset = (page - 1) * page_size

    conditions = []
    params = []
    if status:
        conditions.append("status = %s")
        params.append(status)
    if channel_name:
        conditions.append("channel_name = %s")
        params.append(channel_name)
    channel_q = (channel_q or "").strip()
    if channel_q:
        # 转义 LIKE 通配符，避免用户输入的 % / _ 被当成通配符
        escaped = (
            channel_q.replace("\\", "\\\\")
            .replace("%", "\\%")
            .replace("_", "\\_")
        )
        conditions.append("channel_name ILIKE %s ESCAPE '\\'")
        params.append(f"%{escaped}%")

    where_clause = (" WHERE " + " AND ".join(conditions)) if conditions else ""

    rows = fetch_all(
        sql.SQL(
            f"SELECT job_id, job_type, book_id, channel_name, status, worker_id, "
            f"result, error_message, retry_count, created_at, claimed_at, finished_at "
            f"FROM public.hf_jobs{where_clause} "
            f"ORDER BY created_at DESC LIMIT %s OFFSET %s"
        ),
        params + [page_size, offset],
    )

    count_row = fetch_one(sql.SQL(f"SELECT COUNT(*) AS cnt FROM public.hf_jobs{where_clause}"), params)
    total = count_row["cnt"] if count_row else 0

    return {
        "jobs": rows,
        "total": total,
        "page": page,
        "page_size": page_size,
    }


@router.get("/channels")
def list_hf_job_channels():
    """列出 hf_jobs 中出现过的频道及其任务数（含已删除频道的残留任务）。

    用于前端「搜索频道任务」的输入建议，按任务数倒序。
    """
    rows = fetch_all(
        sql.SQL(
            "SELECT channel_name, COUNT(*) AS total, "
            "COUNT(*) FILTER (WHERE status = 'pending') AS pending, "
            "COUNT(*) FILTER (WHERE status = 'processing') AS processing, "
            "COUNT(*) FILTER (WHERE status = 'done') AS done, "
            "COUNT(*) FILTER (WHERE status = 'failed') AS failed "
            "FROM public.hf_jobs "
            "WHERE channel_name IS NOT NULL AND channel_name <> '' "
            "GROUP BY channel_name ORDER BY total DESC, channel_name ASC"
        )
    )
    return {"channels": rows, "total": len(rows)}


@router.post("/jobs/batch-delete")
def batch_delete_hf_jobs(body: BatchDeleteJobsRequest):
    """批量删除选中的 HF 外包任务（直接操作 hf_jobs 表，VPS 调度器读取同一数据库）。"""
    job_ids = list(dict.fromkeys(int(i) for i in (body.job_ids or [])))
    if not job_ids:
        return {"ok": False, "error": "请先选择要删除的任务"}
    try:
        deleted = db_execute(
            sql.SQL("DELETE FROM public.hf_jobs WHERE job_id = ANY(%s)"),
            (job_ids,),
        )
        logger.info(
            "[HF外包] 批量删除任务完成: 请求 %d 个, 实际删除 %s 个, ids=%s",
            len(job_ids), deleted, job_ids[:50],
        )
        return {"ok": True, "deleted": deleted or 0, "requested": len(job_ids)}
    except Exception as e:
        logger.error("[HF外包] 批量删除任务失败: %s", e)
        return {"ok": False, "error": str(e)}


@router.get("/jobs/{job_id}")
def get_hf_job(job_id: int):
    """查询单个 HF 外包任务详情。"""
    row = fetch_one(
        sql.SQL("SELECT * FROM public.hf_jobs WHERE job_id = %s"),
        (job_id,),
    )
    if not row:
        return {"ok": False, "error": f"任务 {job_id} 不存在"}
    # 频道对应的邮箱保存在 channels.description（频道管理中「描述」字段即邮箱）
    channel_email = ""
    channel_name = (row.get("channel_name") or "").strip()
    if channel_name:
        ch_row = fetch_one(
            sql.SQL("SELECT description FROM public.channels WHERE channel_name = %s"),
            (channel_name,),
        )
        channel_email = ((ch_row or {}).get("description") or "").strip()
    return {"ok": True, "job": row, "channel_email": channel_email}


# ═══════════════════════════════════════════════════════════
# 调度器控制（转发到 VPS 中继）
# ═══════════════════════════════════════════════════════════

@router.post("/scheduler/start")
def scheduler_start():
    """启动 VPS 中继调度器。"""
    relay_url = _get_vps_relay_url()
    if not relay_url:
        return {"ok": False, "error": "未配置 VPS_RELAY_URL"}
    try:
        resp = requests.post(f"{relay_url}/api/scheduler/start", timeout=_RELAY_TIMEOUT, headers=relay_auth_headers())
        return resp.json()
    except Exception as e:
        return {"ok": False, "error": str(e)}


@router.post("/scheduler/stop")
def scheduler_stop():
    """停止 VPS 中继调度器。"""
    relay_url = _get_vps_relay_url()
    if not relay_url:
        return {"ok": False, "error": "未配置 VPS_RELAY_URL"}
    try:
        resp = requests.post(f"{relay_url}/api/scheduler/stop", timeout=_RELAY_TIMEOUT, headers=relay_auth_headers())
        return resp.json()
    except Exception as e:
        return {"ok": False, "error": str(e)}


@router.post("/reset-stuck")
def reset_stuck():
    """重置卡住的 HF 外包任务（转发到 VPS 中继）。"""
    relay_url = _get_vps_relay_url()
    if not relay_url:
        return {"ok": False, "error": "未配置 VPS_RELAY_URL"}
    try:
        resp = requests.post(f"{relay_url}/api/reset-stuck", timeout=_RELAY_TIMEOUT, headers=relay_auth_headers())
        return resp.json()
    except Exception as e:
        return {"ok": False, "error": str(e)}


@router.delete("/jobs/{job_id}")
def delete_hf_job(job_id: int):
    """单项删除 HF 外包任务（直接操作 hf_jobs 表，VPS 调度器读取同一数据库）。"""
    try:
        row = fetch_one(
            sql.SQL("SELECT job_id, status, job_type, book_id FROM public.hf_jobs WHERE job_id = %s"),
            (job_id,),
        )
        if not row:
            return {"ok": False, "error": f"任务 #{job_id} 不存在"}
        deleted = db_execute(
            sql.SQL("DELETE FROM public.hf_jobs WHERE job_id = %s"),
            (job_id,),
        )
        if not deleted:
            return {"ok": False, "error": f"任务 #{job_id} 删除失败"}
        logger.info("[HF外包] 已单项删除任务 #%s status=%s book_id=%s", job_id, row.get("status"), row.get("book_id"))
        return {"ok": True, "deleted": deleted, "job_id": job_id}
    except Exception as e:
        logger.error("[HF外包] 单项删除任务 #%s 失败: %s", job_id, e)
        return {"ok": False, "error": str(e)}


@router.post("/clear-jobs")
def clear_hf_jobs(status: str = ""):
    """一键清空 HF 外包任务。

    status 为空：清空 hf_jobs 全部任务；
    status 非空（如 pending/done/failed）：仅清空该状态的任务。
    """
    try:
        if status:
            deleted = db_execute(
                sql.SQL("DELETE FROM public.hf_jobs WHERE status = %s"),
                (status,),
            )
        else:
            deleted = db_execute(sql.SQL("DELETE FROM public.hf_jobs"))
        logger.info("[HF外包] 一键清空任务完成: status=%s deleted=%s", status or "(all)", deleted)
        return {"ok": True, "deleted": deleted or 0, "status": status}
    except Exception as e:
        logger.error("[HF外包] 一键清空任务失败: %s", e)
        return {"ok": False, "error": str(e)}


@router.post("/delete-pending")
def delete_pending(channel_name: str = ""):
    """删除所有待处理（pending）的 HF 外包任务。

    可选参数 channel_name 限定频道，不传则删除所有频道。
    优先转发到 VPS 中继，中继不可用时直接操作数据库。
    """
    relay_url = _get_vps_relay_url()
    if relay_url:
        try:
            resp = requests.post(
                f"{relay_url}/api/delete-pending",
                json={"channel_name": channel_name} if channel_name else {},
                timeout=_RELAY_TIMEOUT,
                headers=relay_auth_headers(),
            )
            return resp.json()
        except Exception as e:
            logger.warning("转发删除 pending 失败，尝试直接操作数据库: %s", e)

    # 直接操作数据库（中继不可用时的降级方案）
    try:
        if channel_name:
            count = db_execute(
                sql.SQL("DELETE FROM public.hf_jobs WHERE job_type = 'tg_cache_pipeline' AND status = 'pending' AND channel_name = %s"),
                (channel_name,),
            )
        else:
            count = db_execute(
                sql.SQL("DELETE FROM public.hf_jobs WHERE job_type = 'tg_cache_pipeline' AND status = 'pending'"),
            )
        return {"ok": True, "deleted": count}
    except Exception as e:
        return {"ok": False, "error": str(e)}


@router.get("/relay-status")
def relay_status(force: bool = False):
    """查询 VPS 中继全局状态（外部 HTTP 结果短缓存，避免页面轮询同步阻塞）。

    force=1 时忽略缓存立即重新请求中继（用于调度器启停等操作后的状态刷新）。
    """
    relay_url = _get_vps_relay_url()
    if not relay_url:
        return {"ok": False, "error": "未配置 VPS_RELAY_URL"}

    def _fetch():
        try:
            resp = requests.get(f"{relay_url}/api/status", timeout=_RELAY_TIMEOUT, headers=relay_auth_headers())
            return resp.json()
        except Exception as e:
            return {"ok": False, "error": str(e)}

    return get_cached_external_status(
        f"relay:{relay_url}", 15.0, _fetch, force=force,
    )


@router.post("/trigger")
def trigger_worker(worker_url: str = ""):
    """手动触发指定流水线 Worker 认领任务。"""
    relay_url = _get_vps_relay_url()
    if not relay_url:
        return {"ok": False, "error": "未配置 VPS_RELAY_URL"}
    try:
        resp = requests.post(
            f"{relay_url}/api/trigger",
            json={"worker_url": worker_url},
            timeout=_RELAY_TIMEOUT,
            headers=relay_auth_headers(),
        )
        return resp.json()
    except Exception as e:
        return {"ok": False, "error": str(e)}
