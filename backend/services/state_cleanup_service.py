"""book_processing_states 残留状态定时清理。

背景：状态表里每行 state_json 内嵌了封面图的 base64（约 1 MB/行），
这些行是断点续跑用的；书一旦处理完、或失败后不再重试，就永远不会被用到，
但会永久留在库里（并进入 B2 备份）。

清理规则（满足任意一条即删除，两条都会在日志/接口里分别计数）：
  A. 已处理成功：books.status 的逗号分隔频道列表里包含该行的 project_flag
     （精确 token 匹配，不是子串匹配）→ 不需要等待 TTL，直接删。
  B. 过期：updated_at 超过 TTL（默认 24 小时）没有更新，且该行不是待续跑断点
     （pending_resume=false）→ 失败 / 中断 / 放弃的任务。

保护：
  - hf_jobs 里该书存在 pending / processing 任务时一律跳过（可能马上要续跑）。
  - pending_resume=true 的待续跑断点（如 YouTube 上传配额超限延期、长音频分片）
    不受 TTL 过期清理，保留到续跑完成（books.status 写入频道后按规则 A 删除）
    或流水线续跑成功后自行删除。
  - TTL 由 global_settings.STATE_CLEANUP_TTL_HOURS 控制，设为 0 关闭定时清理。

由 main.py lifespan 启动后台线程（start_state_cleanup），每小时跑一次。
"""

from __future__ import annotations

import logging
import re
import threading
import time
from datetime import datetime

from psycopg import sql

from ..database import fetch_all, execute
from .config_service import get_global_setting

logger = logging.getLogger(__name__)

# books.status 的频道分隔符（形如 "知了有声,梧叶秋书,页间有声"）
_STATUS_SEP_PATTERN = r"\s*,\s*"
_TABLE_NAME_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")

DEFAULT_TTL_HOURS = 24
INTERVAL_SECONDS = 3600
_BATCH_LIMIT = 5000

_stop_event = threading.Event()
_thread: threading.Thread | None = None
_last_result: dict | None = None


def get_ttl_hours() -> int:
    """读取 TTL 配置（小时）。0 表示关闭定时清理。"""
    raw = ""
    try:
        raw = str(get_global_setting("STATE_CLEANUP_TTL_HOURS") or "").strip()
    except Exception as e:  # noqa: BLE001
        logger.warning("[状态清理] 读取 TTL 配置失败，使用默认值 %s: %s", DEFAULT_TTL_HOURS, e)
    try:
        value = int(raw) if raw != "" else DEFAULT_TTL_HOURS
    except (TypeError, ValueError):
        value = DEFAULT_TTL_HOURS
    return max(0, min(value, 720))


def _state_table():
    """状态表标识符（只允许合法表名，防止注入）。"""
    name = ""
    try:
        name = str(get_global_setting("BOOK_STATE_TABLE") or "").strip()
    except Exception:  # noqa: BLE001
        name = ""
    if not _TABLE_NAME_RE.match(name or ""):
        name = "book_processing_states"
    return sql.Identifier("public", name)


def cleanup_stale_book_states(ttl_hours: int = DEFAULT_TTL_HOURS,
                              dry_run: bool = False,
                              limit: int = _BATCH_LIMIT) -> dict:
    """删除残留状态行，返回统计结果。

    参数:
      ttl_hours: 超过多少小时未更新视为过期
      dry_run:   True 时只统计不删除
      limit:     单次最多处理的行数（防止一次锁太久）
    """
    started = time.time()
    table = _state_table()
    ttl = max(0, int(ttl_hours))

    select_stmt = sql.SQL(
        """
        SELECT s.book_id,
               s.project_flag,
               s.state_status,
               s.pending_resume,
               s.updated_at,
               pg_column_size(s.state_json) AS bytes,
               (s.updated_at < now() - make_interval(hours => %s)) AS expired,
               (b.book_id IS NOT NULL AND s.project_flag = ANY(
                    regexp_split_to_array(btrim(COALESCE(b.status, '')), %s)
               )) AS processed
        FROM {tbl} AS s
        LEFT JOIN public.books AS b ON b.book_id = s.book_id
        WHERE NOT EXISTS (
                SELECT 1 FROM public.hf_jobs AS j
                WHERE j.book_id = s.book_id AND j.status IN ('pending', 'processing')
              )
          AND (
                (b.book_id IS NOT NULL AND s.project_flag = ANY(
                     regexp_split_to_array(btrim(COALESCE(b.status, '')), %s)
                ))
                OR (%s > 0 AND s.updated_at < now() - make_interval(hours => %s)
                    AND COALESCE(s.pending_resume, false) = false)
              )
        ORDER BY s.updated_at ASC
        LIMIT %s
        """
    ).format(tbl=table)

    rows = fetch_all(
        select_stmt,
        (ttl, _STATUS_SEP_PATTERN, _STATUS_SEP_PATTERN, ttl, ttl, limit),
    )

    processed_rows = [r for r in rows if r.get("processed")]
    expired_rows = [r for r in rows if not r.get("processed") and r.get("expired")]
    total_bytes = sum(int(r.get("bytes") or 0) for r in rows)

    deleted = 0
    if rows and not dry_run:
        book_ids = [str(r["book_id"]) for r in rows]
        flags = [str(r["project_flag"]) for r in rows]
        delete_stmt = sql.SQL(
            """
            DELETE FROM {tbl} AS s
            USING unnest(%s::text[], %s::text[]) AS t(book_id, project_flag)
            WHERE s.book_id = t.book_id AND s.project_flag = t.project_flag
            """
        ).format(tbl=table)
        deleted = execute(delete_stmt, (book_ids, flags))

    result = {
        "ttl_hours": ttl,
        "dry_run": bool(dry_run),
        "scanned": len(rows),
        "deleted": deleted,
        "processed": len(processed_rows),
        "expired": len(expired_rows),
        "freed_bytes": total_bytes,
        "freed_mb": round(total_bytes / 1048576, 2),
        "duration_seconds": round(time.time() - started, 2),
        "finished_at": datetime.now().isoformat(timespec="seconds"),
    }
    return result


def run_once(ttl_hours: int | None = None, dry_run: bool = False) -> dict:
    """执行一次清理并记录最近结果（供接口/日志复用）。"""
    global _last_result
    ttl = get_ttl_hours() if ttl_hours is None else max(0, int(ttl_hours))
    result = cleanup_stale_book_states(ttl_hours=ttl, dry_run=dry_run)
    _last_result = result
    return result


def get_last_result() -> dict | None:
    return _last_result


def _loop():
    # 启动后稍等，避开启动迁移/种子化的数据库访问高峰
    if _stop_event.wait(30):
        return
    while not _stop_event.is_set():
        try:
            ttl = get_ttl_hours()
            if ttl > 0:
                res = run_once(ttl_hours=ttl)
                if res["deleted"]:
                    logger.info(
                        "[状态清理] 删除 %d 行残留状态（约 %.1f MB；已处理 %d 行 / 过期 %d 行，TTL=%dh）",
                        res["deleted"], res["freed_mb"], res["processed"], res["expired"], ttl,
                    )
            else:
                logger.info("[状态清理] TTL=0，定时清理已关闭")
        except Exception as e:  # noqa: BLE001
            logger.warning("[状态清理] 定时清理失败: %s", e)
        if _stop_event.wait(INTERVAL_SECONDS):
            break


def start_state_cleanup() -> None:
    global _thread
    if _thread is not None and _thread.is_alive():
        return
    _stop_event.clear()
    _thread = threading.Thread(target=_loop, daemon=True, name="book-state-cleanup")
    _thread.start()
    logger.info("残留状态定时清理线程已启动（每 %d 分钟，TTL 默认 %d 小时）",
                INTERVAL_SECONDS // 60, DEFAULT_TTL_HOURS)


def stop_state_cleanup() -> None:
    global _thread
    _stop_event.set()
    if _thread is not None:
        _thread.join(timeout=5)
        _thread = None
