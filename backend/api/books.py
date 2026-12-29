"""书籍管理 API。"""

from __future__ import annotations

import json
import os
import logging

from fastapi import APIRouter, HTTPException, Query
from psycopg import sql, connect as pg_connect
from psycopg.types.json import Jsonb

from ..database import fetch_all, fetch_one, execute
from ..models.book import BookBatchDelete, BookCategoryDelete, BookCreate, BookUpdate, BookTagsUpdate
from ..settings import get_dsn

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/books", tags=["书籍管理"])

# ── book_data JSON 中章节列表的可能键名 ──
# 用于 total_chapters 为空时从 book_data JSON 回退提取章节数
_CHAPTER_LIST_KEYS = (
    "chapters_data", "tingChapterList", "chapterList", "chapters",
    "list", "tingChapters", "sectionList",
)


def _count_chapters_from_book_data(book_data: dict) -> int:
    """从 book_data JSON 中计算章节数。"""
    if not isinstance(book_data, dict):
        return 0
    for key in _CHAPTER_LIST_KEYS:
        val = book_data.get(key)
        if isinstance(val, list) and val:
            return len(val)
    book_info = book_data.get("bookInfo")
    if isinstance(book_info, dict):
        for key in _CHAPTER_LIST_KEYS:
            val = book_info.get(key)
            if isinstance(val, list) and val:
                return len(val)
    return 0


def _query_book_page(
    *,
    deleted: bool,
    page: int,
    page_size: int,
    category: str | None = None,
    search: str | None = None,
    book_status: str | None = None,
) -> dict:
    """分页查询书籍（deleted=False 查正常列表，True 查回收站）。

    回收站书籍仅靠 deleted_at 标记，原书籍信息完整保留。
    """
    conditions = ["b.deleted_at IS NOT NULL" if deleted else "b.deleted_at IS NULL"]
    params: list = []
    if category:
        conditions.append("b.category = %s")
        params.append(category)
    if search:
        conditions.append("(b.book_name ILIKE %s OR b.author ILIKE %s OR b.book_id ILIKE %s)")
        params.extend([f"%{search}%"] * 3)
    if book_status:
        conditions.append("b.book_status = %s")
        params.append(book_status)

    where_clause = " WHERE " + " AND ".join(conditions)
    offset = (page - 1) * page_size
    order_by = "p.deleted_at DESC NULLS LAST, p.created_at DESC" if deleted else "p.created_at DESC"

    count_row = fetch_one(
        sql.SQL(f"SELECT COUNT(*) AS cnt FROM public.books b{where_clause}"),
        tuple(params),
    )
    total = count_row["cnt"] if count_row else 0

    # 先对当前页书籍做分页，再只对当前页的 book_id 聚合章节统计。
    # 避免每次都把 audiobook_chapters（数十万行）整表 GROUP BY 后再分页。
    rows = fetch_all(
        sql.SQL(f"""
            WITH page AS (
                SELECT b.book_id, b.book_name, b.author, b.category, b.total_chapters,
                       b.tags, b.status, b.book_status, b.note,
                       b.created_at, b.updated_at, b.deleted_at
                FROM public.books b
                {where_clause}
                ORDER BY b.{"deleted_at DESC NULLS LAST, b.created_at DESC" if deleted else "created_at DESC"}
                LIMIT %s OFFSET %s
            )
            SELECT p.book_id, p.book_name, p.author, p.category, p.total_chapters,
                   p.tags, p.status, p.book_status, p.note,
                   p.created_at, p.updated_at, p.deleted_at,
                   COALESCE(ch.ch_total, 0)       AS ch_total,
                   COALESCE(ch.ch_uploaded, 0)    AS ch_uploaded,
                   COALESCE(ch.ch_failed, 0)      AS ch_failed,
                   COALESCE(ch.ch_has_bot_uid, 0) AS ch_has_bot_uid
            FROM page p
            LEFT JOIN LATERAL (
                SELECT COUNT(*)                                          AS ch_total,
                       COUNT(*) FILTER (WHERE upload_status = 'uploaded') AS ch_uploaded,
                       COUNT(*) FILTER (WHERE upload_status = 'failed')   AS ch_failed,
                       COUNT(*) FILTER (WHERE telegram_bot_user_id IS NOT NULL) AS ch_has_bot_uid
                FROM public.audiobook_chapters c
                WHERE c.book_id = p.book_id
            ) ch ON true
            ORDER BY {order_by}
        """),
        tuple(params) + (page_size, offset),
    )
    # 仅对 total_chapters 为空的当前页记录单独取 book_data 回退提取，
    # 列表查询不再随行携带大 JSONB 字段。
    missing_ids = [row["book_id"] for row in rows if not row.get("total_chapters")]
    if missing_ids:
        bd_rows = fetch_all(
            sql.SQL("SELECT book_id, book_data FROM public.books WHERE book_id = ANY(%s)"),
            (missing_ids,),
        )
        book_data_map = {r["book_id"]: r.get("book_data") for r in bd_rows}
        for row in rows:
            if row.get("total_chapters"):
                continue
            raw = book_data_map.get(row["book_id"])
            if raw:
                bd = json.loads(raw) if isinstance(raw, str) else raw
                if isinstance(bd, dict):
                    row["total_chapters"] = _count_chapters_from_book_data(bd)
    return {"books": rows, "total": total, "page": page, "page_size": page_size}


@router.get("")
def list_books(
    page: int = Query(1, ge=1),
    page_size: int = Query(20, ge=1, le=200),
    category: str = Query(None),
    search: str = Query(None),
    book_status: str = Query(None),
):
    """获取书籍列表（分页，仅正常列表，不含回收站；含 TG 缓存章节统计）。

    分类直接查 category 顶层列（迁移后的数据已有真实顶层列，无需 COALESCE JSON 回退）。
    """
    result = _query_book_page(
        deleted=False,
        page=page,
        page_size=page_size,
        category=category,
        search=search,
        book_status=book_status,
    )
    recycle_row = fetch_one(
        sql.SQL("SELECT COUNT(*) AS cnt FROM public.books WHERE deleted_at IS NOT NULL")
    )
    result["recycle_total"] = recycle_row["cnt"] if recycle_row else 0
    return result


@router.get("/recycle")
def list_deleted_books(
    page: int = Query(1, ge=1),
    page_size: int = Query(20, ge=1, le=200),
    search: str = Query(None),
):
    """获取回收站列表（已软删除书籍，按删除时间倒序）。"""
    result = _query_book_page(
        deleted=True,
        page=page,
        page_size=page_size,
        search=search,
    )
    result["recycle_total"] = result["total"]
    return result


@router.get("/categories")
def list_categories():
    """获取书籍分类列表（不含回收站书籍）。

    直接查 category 顶层列（迁移后的数据已有真实顶层列，无需 COALESCE JSON 回退）。
    """
    rows = fetch_all(
        sql.SQL("""
            SELECT category, COUNT(*) AS cnt
            FROM public.books
            WHERE category IS NOT NULL AND category != ''
              AND deleted_at IS NULL
            GROUP BY category
            ORDER BY cnt DESC
        """)
    )
    categories = [{"category": r["category"], "count": r["cnt"]} for r in rows]
    return {"categories": categories}


@router.post("/sync-book-status")
def sync_book_status():
    """同步章节上传状态到书籍完成标记。

    扫描 audiobook_chapters 表，找出所有章节都已成功上传到 Telegram 的书籍
    （所有章节 upload_status='uploaded'），将其 books.book_status 标记为 'success'。

    - 不影响 books.status 列（项目处理标记/频道防重复标记）
    - 只更新 book_status 仍为 'pending' 但章节已全部上传完成的书
    """
    result_row = fetch_one(
        sql.SQL("""
            WITH updated AS (
                UPDATE public.books
                SET book_status = 'success', updated_at = now()
                WHERE book_id IN (
                    SELECT book_id
                    FROM public.audiobook_chapters
                    GROUP BY book_id
                    HAVING COUNT(*) > 0
                       AND COUNT(*) = COUNT(CASE WHEN upload_status = 'uploaded' THEN 1 END)
                )
                AND book_status != 'success'
                AND deleted_at IS NULL
                RETURNING book_id
            )
            SELECT COUNT(*) AS updated_cnt FROM updated
        """)
    )
    updated_cnt = result_row["updated_cnt"] if result_row else 0

    # 统计同步后的状态分布（仅统计正常列表书籍，不含回收站）
    verify_row = fetch_one(
        sql.SQL("""
            SELECT
                COUNT(*) AS total_books,
                COUNT(*) FILTER (WHERE book_status = 'success') AS success_books,
                COUNT(*) FILTER (WHERE book_status = 'pending')  AS pending_books
            FROM public.books
            WHERE deleted_at IS NULL
        """)
    )

    return {
        "message": f"同步完成：{updated_cnt} 本书标记为已完成（book_status=success）",
        "updated": updated_cnt,
        "total_books": verify_row["total_books"] if verify_row else 0,
        "success_books": verify_row["success_books"] if verify_row else 0,
        "pending_books": verify_row["pending_books"] if verify_row else 0,
    }


@router.post("/sync-chapters-from-remote")
def sync_chapters_from_remote():
    """从远程 audiobook_pipeline 数据库拉取已上传章节信息到本地。

    连接远程库，读取 audiobook_chapters 表中 upload_status='uploaded' 的章节，
    批量更新到本地 audiobook_chapters 表。

    同步字段: telegram_file_id, telegram_message_id, telegram_bot_id,
              telegram_bot_user_id, upload_status, uploaded_at, error_message

    远程库 DSN 优先从 global_settings 表的 REMOTE_DATABASE_URL 读取，
    未配置时回退到环境变量或内置默认值。
    """
    # 1. 获取远程库 DSN（global_settings → 环境变量 → 默认值）
    remote_row = fetch_one(
        sql.SQL("SELECT setting_value FROM public.global_settings WHERE setting_key = %s"),
        ("REMOTE_DATABASE_URL",),
    )
    remote_dsn = ""
    if remote_row and remote_row.get("setting_value"):
        remote_dsn = remote_row["setting_value"]
    if not remote_dsn:
        remote_dsn = os.environ.get("REMOTE_DATABASE_URL", "")
    if not remote_dsn:
        raise HTTPException(
            status_code=400,
            detail="未配置 REMOTE_DATABASE_URL（global_settings 或环境变量），无法同步远程章节",
        )

    safe_host = remote_dsn.split("@")[-1].split("/")[0] if "@" in remote_dsn else "unknown"
    logger.info("开始从远程库拉取已上传章节: %s", safe_host)

    # 2. 同步前的本地章节统计
    local_stats_before = fetch_one(
        sql.SQL("""
            SELECT 
                COUNT(*) AS total,
                COUNT(*) FILTER (WHERE upload_status = 'uploaded') AS uploaded,
                COUNT(*) FILTER (WHERE upload_status = 'failed')  AS failed,
                COUNT(*) FILTER (WHERE upload_status = 'pending')  AS pending
            FROM public.audiobook_chapters
        """)
    )

    # 3. 连接远程库（server-side cursor 流式拉取：全量 fetchall 遇 66 万行会把内存撑到 1GB+ 触发 OOM 重启）
    try:
        remote_conn = pg_connect(remote_dsn, autocommit=False, connect_timeout=15)
    except Exception as e:
        logger.error("连接远程数据库失败: %s", e)
        raise HTTPException(
            status_code=502,
            detail=f"无法连接远程数据库 ({safe_host}): {type(e).__name__}: {str(e)[:200]}",
        )

    try:
        local_conn = pg_connect(get_dsn(), autocommit=False, connect_timeout=15)
    except Exception as e:
        remote_conn.close()
        logger.error("连接本地数据库失败: %s", e)
        raise HTTPException(
            status_code=503,
            detail=f"连接本地数据库失败: {type(e).__name__}: {str(e)[:200]}",
        )

    # 4. 流式拉取远程章节并分批写入本地库（upsert: 不存在则插入，存在则合并 TG 缓存字段）
    BATCH_SIZE = 5000
    total_synced = 0

    REMOTE_SELECT_SQL = """
        SELECT book_id, chapter_id, book_name, chapter_name,
               audio_url, telegram_file_id, telegram_message_id,
               telegram_bot_id, telegram_bot_user_id,
               upload_status, uploaded_at, worker_id, claimed_at,
               error_message
        FROM audiobook_chapters
        WHERE upload_status = 'uploaded'
        ORDER BY book_id, chapter_id
    """

    UPSERT_SQL = """
        INSERT INTO public.audiobook_chapters (
            book_id, chapter_id, book_name, chapter_name, audio_url,
            telegram_file_id, telegram_message_id, telegram_bot_id, telegram_bot_user_id,
            upload_status, uploaded_at, worker_id, claimed_at, error_message
        ) VALUES (
            %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s
        )
        ON CONFLICT (book_id, chapter_id) DO UPDATE SET
            telegram_file_id     = COALESCE(EXCLUDED.telegram_file_id,     audiobook_chapters.telegram_file_id),
            telegram_message_id  = COALESCE(EXCLUDED.telegram_message_id,  audiobook_chapters.telegram_message_id),
            telegram_bot_id      = COALESCE(EXCLUDED.telegram_bot_id,      audiobook_chapters.telegram_bot_id),
            telegram_bot_user_id = COALESCE(EXCLUDED.telegram_bot_user_id, audiobook_chapters.telegram_bot_user_id),
            upload_status        = EXCLUDED.upload_status,
            uploaded_at          = COALESCE(EXCLUDED.uploaded_at,          audiobook_chapters.uploaded_at),
            book_name            = COALESCE(EXCLUDED.book_name,            audiobook_chapters.book_name),
            chapter_name         = COALESCE(EXCLUDED.chapter_name,         audiobook_chapters.chapter_name),
            audio_url            = COALESCE(EXCLUDED.audio_url,            audiobook_chapters.audio_url),
            worker_id            = COALESCE(EXCLUDED.worker_id,            audiobook_chapters.worker_id),
            claimed_at           = COALESCE(EXCLUDED.claimed_at,           audiobook_chapters.claimed_at),
            error_message        = COALESCE(EXCLUDED.error_message,        audiobook_chapters.error_message)
    """

    try:
        with remote_conn.cursor(name="remote_sync_cursor") as remote_cur:
            remote_cur.itersize = BATCH_SIZE
            remote_cur.execute(REMOTE_SELECT_SQL)
            with local_conn.cursor() as local_cur:
                while True:
                    rows = remote_cur.fetchmany(BATCH_SIZE)
                    if not rows:
                        break
                    # fetchmany 返回的元组列顺序与 UPSERT_SQL 列顺序完全一致
                    local_cur.executemany(UPSERT_SQL, rows)
                    local_conn.commit()
                    total_synced += len(rows)
                    if total_synced % (BATCH_SIZE * 5) == 0:
                        logger.info("已同步 %d 条章节到本地库", total_synced)
        logger.info("远程库已上传章节流式同步完成: %d 条", total_synced)
    except Exception as e:
        local_conn.rollback()
        remote_conn.rollback()
        logger.error("同步过程中出错: %s", e)
        return {
            "message": f"同步过程中出错（已同步 {total_synced} 条）: "
                       f"{type(e).__name__}: {str(e)[:200]}",
            "remote_host": safe_host,
            "remote_uploaded": total_synced,
            "synced": total_synced,
            "error": f"{type(e).__name__}: {str(e)[:200]}",
            "local_stats_before": {
                "total": local_stats_before["total"] if local_stats_before else 0,
                "uploaded": local_stats_before["uploaded"] if local_stats_before else 0,
                "failed": local_stats_before["failed"] if local_stats_before else 0,
                "pending": local_stats_before["pending"] if local_stats_before else 0,
            },
        }
    finally:
        remote_conn.close()
        local_conn.close()

    if total_synced == 0:
        return {
            "message": f"远程库 ({safe_host}) 无已上传章节，无需同步",
            "remote_host": safe_host,
            "remote_uploaded": 0,
            "synced": 0,
            "local_stats_before": {
                "total": local_stats_before["total"] if local_stats_before else 0,
                "uploaded": local_stats_before["uploaded"] if local_stats_before else 0,
                "failed": local_stats_before["failed"] if local_stats_before else 0,
                "pending": local_stats_before["pending"] if local_stats_before else 0,
            },
        }

    # 5. 同步后的本地章节统计
    local_stats_after = fetch_one(
        sql.SQL("""
            SELECT 
                COUNT(*) AS total,
                COUNT(*) FILTER (WHERE upload_status = 'uploaded') AS uploaded,
                COUNT(*) FILTER (WHERE upload_status = 'failed')  AS failed,
                COUNT(*) FILTER (WHERE upload_status = 'pending')  AS pending
            FROM public.audiobook_chapters
        """)
    )

    logger.info("同步完成: 从远程库 %s 拉取 %d 条章节到本地", safe_host, total_synced)

    # 6. 自动同步书籍完成状态（所有章节已 uploaded 的书标记为 success）
    status_row = fetch_one(
        sql.SQL("""
            WITH updated AS (
                UPDATE public.books
                SET book_status = 'success', updated_at = now()
                WHERE book_id IN (
                    SELECT book_id
                    FROM public.audiobook_chapters
                    GROUP BY book_id
                    HAVING COUNT(*) > 0
                       AND COUNT(*) = COUNT(CASE WHEN upload_status = 'uploaded' THEN 1 END)
                )
                AND book_status != 'success'
                AND deleted_at IS NULL
                RETURNING book_id
            )
            SELECT COUNT(*) AS updated_cnt FROM updated
        """)
    )
    books_updated = status_row["updated_cnt"] if status_row else 0
    if books_updated > 0:
        logger.info("自动同步书籍状态: %d 本书标记为已完成", books_updated)

    msg = f"同步完成：从远程库 ({safe_host}) 拉取 {total_synced} 条已上传章节到本地"
    if books_updated > 0:
        msg += f"，{books_updated} 本书标记为已完成"

    return {
        "message": msg,
        "remote_host": safe_host,
        "remote_uploaded": total_synced,
        "synced": total_synced,
        "books_status_updated": books_updated,
        "local_stats_before": {
            "total": local_stats_before["total"] if local_stats_before else 0,
            "uploaded": local_stats_before["uploaded"] if local_stats_before else 0,
            "failed": local_stats_before["failed"] if local_stats_before else 0,
            "pending": local_stats_before["pending"] if local_stats_before else 0,
        },
        "local_stats_after": {
            "total": local_stats_after["total"] if local_stats_after else 0,
            "uploaded": local_stats_after["uploaded"] if local_stats_after else 0,
            "failed": local_stats_after["failed"] if local_stats_after else 0,
            "pending": local_stats_after["pending"] if local_stats_after else 0,
        },
    }


@router.get("/{book_id}")
def get_book(book_id: str):
    """获取单本书详情（含章节统计与 book_data，供在线查看）。"""
    row = fetch_one(
        sql.SQL("SELECT * FROM public.books WHERE book_id = %s"),
        (book_id,),
    )
    if not row:
        raise HTTPException(status_code=404, detail="书籍不存在")
    stats = fetch_one(
        sql.SQL("""
            SELECT COUNT(*) AS total,
                   COUNT(*) FILTER (WHERE upload_status = 'uploaded') AS uploaded,
                   COUNT(*) FILTER (WHERE upload_status = 'failed') AS failed,
                   COUNT(*) FILTER (WHERE telegram_bot_user_id IS NOT NULL) AS has_bot_uid
            FROM public.audiobook_chapters
            WHERE book_id = %s
        """),
        (book_id,),
    )
    row["chapter_stats"] = {
        "total": stats["total"] if stats else 0,
        "uploaded": stats["uploaded"] if stats else 0,
        "failed": stats["failed"] if stats else 0,
        "has_bot_uid": stats["has_bot_uid"] if stats else 0,
    }
    return row


@router.post("")
def create_book(body: BookCreate):
    """新增书籍。"""
    book_id = body.book_id.strip()
    book_name = (body.book_name or "").strip()
    if not book_id:
        raise HTTPException(status_code=400, detail="book_id 不能为空")
    if not book_name:
        raise HTTPException(status_code=400, detail="书名不能为空")

    existing = fetch_one(
        sql.SQL("SELECT book_id, deleted_at FROM public.books WHERE book_id = %s"),
        (book_id,),
    )
    if existing:
        if existing.get("deleted_at") is not None:
            raise HTTPException(status_code=409, detail="该 book_id 已存在于回收站中，请先还原或更换 book_id")
        raise HTTPException(status_code=409, detail="book_id 已存在")

    row = fetch_one(
        sql.SQL("""
            INSERT INTO public.books (book_id, book_name, author, category, total_chapters, book_data, tags, note)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
            RETURNING *
        """),
        (book_id, book_name, body.author, body.category,
         body.total_chapters, Jsonb(body.book_data) if body.book_data else None,
         body.tags, body.note),
    )
    return {"message": "书籍添加成功", "book": row}


@router.put("/{book_id}")
def update_book(book_id: str, body: BookUpdate):
    """更新书籍信息（仅正常列表中的书籍，回收站书籍需先还原）。"""
    updates = body.model_dump(exclude_unset=True)

    if "book_name" in updates:
        name = (updates["book_name"] or "").strip()
        if not name:
            raise HTTPException(status_code=400, detail="书名不能为空")
        updates["book_name"] = name
    if "total_chapters" in updates and updates["total_chapters"] is not None and updates["total_chapters"] < 0:
        raise HTTPException(status_code=400, detail="总章节数不能为负数")
    if "tags" in updates:
        tags = updates["tags"]
        if tags is None:
            tags = []
        if not isinstance(tags, list):
            raise HTTPException(status_code=400, detail="标签格式不正确")
        updates["tags"] = list(dict.fromkeys(str(t).strip() for t in tags if str(t).strip()))
    if "book_data" in updates and updates["book_data"] is not None:
        updates["book_data"] = Jsonb(updates["book_data"])

    if not updates:
        return {"message": "无更新"}

    set_parts = sql.SQL(", ").join(
        sql.SQL("{} = {}").format(sql.Identifier(k), sql.Placeholder())
        for k in updates.keys()
    )
    row = fetch_one(
        sql.SQL(
            "UPDATE public.books SET {}, updated_at = now() "
            "WHERE book_id = %s AND deleted_at IS NULL RETURNING *"
        ).format(set_parts),
        tuple(updates.values()) + (book_id,),
    )
    if not row:
        existing = fetch_one(
            sql.SQL("SELECT deleted_at FROM public.books WHERE book_id = %s"),
            (book_id,),
        )
        if existing and existing.get("deleted_at") is not None:
            raise HTTPException(status_code=409, detail="书籍已在回收站中，请先还原后再编辑")
        raise HTTPException(status_code=404, detail="书籍不存在")
    return {"message": "保存成功", "book": row}


@router.put("/{book_id}/tags")
def update_book_tags(book_id: str, body: BookTagsUpdate):
    """更新书籍标签（仅正常列表中的书籍）。"""
    count = execute(
        sql.SQL(
            "UPDATE public.books SET tags = %s, updated_at = now() "
            "WHERE book_id = %s AND deleted_at IS NULL"
        ),
        (body.tags, book_id),
    )
    if count == 0:
        existing = fetch_one(
            sql.SQL("SELECT deleted_at FROM public.books WHERE book_id = %s"),
            (book_id,),
        )
        if existing and existing.get("deleted_at") is not None:
            raise HTTPException(status_code=409, detail="书籍已在回收站中，请先还原后再编辑")
        raise HTTPException(status_code=404, detail="书籍不存在")
    return {"message": "标签已更新"}


@router.post("/batch-delete")
def batch_delete_books(body: BookBatchDelete):
    """批量删除书籍：软删除移入回收站，保留原书籍信息。"""
    book_ids: list[str] = []
    seen: set[str] = set()
    for raw in body.book_ids or []:
        bid = str(raw or "").strip()
        if bid and bid not in seen:
            seen.add(bid)
            book_ids.append(bid)
    if not book_ids:
        raise HTTPException(status_code=400, detail="请先选择要删除的书籍")

    rows = fetch_all(
        sql.SQL(
            "UPDATE public.books SET deleted_at = now() "
            "WHERE book_id = ANY(%s) AND deleted_at IS NULL "
            "RETURNING book_id, book_name"
        ),
        (book_ids,),
    )
    deleted_ids = [r["book_id"] for r in rows]
    skipped_ids = [bid for bid in book_ids if bid not in set(deleted_ids)]
    message = f"已删除 {len(deleted_ids)} 本书，已移入回收站"
    if skipped_ids:
        message += f"（跳过 {len(skipped_ids)} 本：不存在或已在回收站）"
    return {
        "ok": True,
        "deleted": len(deleted_ids),
        "deleted_ids": deleted_ids,
        "skipped": len(skipped_ids),
        "skipped_ids": skipped_ids,
        "message": message,
    }


@router.post("/delete-category")
def delete_books_by_category(body: BookCategoryDelete):
    """一键删除某个分类下的全部书籍：软删除移入回收站，保留原书籍信息。"""
    category = (body.category or "").strip()
    if not category:
        raise HTTPException(status_code=400, detail="请先选择要删除的分类")
    count = execute(
        sql.SQL(
            "UPDATE public.books SET deleted_at = now() "
            "WHERE category = %s AND deleted_at IS NULL"
        ),
        (category,),
    )
    if count == 0:
        return {
            "ok": True,
            "deleted": 0,
            "category": category,
            "message": f"分类「{category}」下没有可删除的书籍",
        }
    return {
        "ok": True,
        "deleted": count,
        "category": category,
        "message": f"已将分类「{category}」下的 {count} 本书移入回收站",
    }


@router.post("/recycle/clear")
def clear_recycle_bin():
    """一键清空回收站：彻底删除回收站中的全部书籍（不可恢复）。"""
    count = execute(sql.SQL("DELETE FROM public.books WHERE deleted_at IS NOT NULL"))
    if count == 0:
        return {"ok": True, "purged": 0, "message": "回收站已为空，无需清空"}
    return {
        "ok": True,
        "purged": count,
        "message": f"回收站已清空，共彻底删除 {count} 本书",
    }


@router.delete("/{book_id}/permanent")
def permanently_delete_book(book_id: str):
    """彻底删除回收站中的单本书籍（不可恢复；仅允许删除已在回收站的书籍）。"""
    row = fetch_one(
        sql.SQL(
            "DELETE FROM public.books WHERE book_id = %s AND deleted_at IS NOT NULL "
            "RETURNING book_id, book_name"
        ),
        (book_id,),
    )
    if not row:
        existing = fetch_one(
            sql.SQL("SELECT deleted_at FROM public.books WHERE book_id = %s"),
            (book_id,),
        )
        if not existing:
            raise HTTPException(status_code=404, detail="书籍不存在")
        raise HTTPException(status_code=409, detail="仅回收站中的书籍可以彻底删除，请先将书籍移入回收站")
    name = row.get("book_name") or row["book_id"]
    return {
        "ok": True,
        "purged": 1,
        "message": f"《{name}》已彻底删除，不可恢复",
        "book": row,
    }


@router.post("/{book_id}/restore")
def restore_book(book_id: str):
    """从回收站还原书籍到正常列表。"""
    row = fetch_one(
        sql.SQL(
            "UPDATE public.books SET deleted_at = NULL "
            "WHERE book_id = %s AND deleted_at IS NOT NULL "
            "RETURNING book_id, book_name"
        ),
        (book_id,),
    )
    if not row:
        existing = fetch_one(
            sql.SQL("SELECT deleted_at FROM public.books WHERE book_id = %s"),
            (book_id,),
        )
        if not existing:
            raise HTTPException(status_code=404, detail="书籍不存在，无法还原")
        raise HTTPException(status_code=409, detail="书籍不在回收站中，无需还原")
    return {
        "message": f"《{row.get('book_name') or row['book_id']}》已还原到书籍列表",
        "book": row,
    }


@router.delete("/{book_id}")
def delete_book(book_id: str):
    """删除书籍：移入回收站（软删除，不物理删除，保留原书籍信息）。"""
    row = fetch_one(
        sql.SQL(
            "UPDATE public.books SET deleted_at = now() "
            "WHERE book_id = %s AND deleted_at IS NULL "
            "RETURNING book_id, book_name, deleted_at"
        ),
        (book_id,),
    )
    if not row:
        existing = fetch_one(
            sql.SQL("SELECT deleted_at FROM public.books WHERE book_id = %s"),
            (book_id,),
        )
        if existing and existing.get("deleted_at") is not None:
            raise HTTPException(status_code=409, detail="书籍已在回收站中")
        raise HTTPException(status_code=404, detail="书籍不存在")
    name = row.get("book_name") or row["book_id"]
    return {
        "message": f"《{name}》已移入回收站",
        "ok": True,
        "deleted": 1,
        "book": row,
    }
