"""运行核心：PostgreSQL / 数据库操作。

对应原 runtime_core.py:
- get_postgres_dsn（行 134-138）
- get_public_table_identifier（行 141-145）
- execute_postgres_fetchone / fetchall / execute / fetchval（行 148-188）
- get_book_state_table_name（行 1426-1427）
- get_cloud_runtime_settings_table_name（行 1434-1435）
- get_shared_cloud_runtime_scope_key（行 1438-1439）
- load/save/delete cloud_runtime_setting_from_supabase（行 1538-1643）
- resolve_cloud_text_setting（行 1645-1672）
- apply_cloud_runtime_overrides（行 2615-2644）
- _podcast_load_channel_setting / _podcast_save_channel_setting（行 8373-8430）
- _fetch_books_page_from_database / _update_book_status_* / _delete_book_*（行 7971-8009）

依赖：config（cfg.X 读配置, cfg.set_config 回写），runtime（log, make_json_compatible）。
"""

from __future__ import annotations

import json
import time
import datetime as dt_module

from psycopg import InterfaceError, OperationalError, connect, sql
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from . import config as cfg
from .runtime import log, make_json_compatible, parse_category_filter, runtime_console_print


# ============================================================================
# PostgreSQL 连接与基础查询
# ============================================================================

# 连接池（惰性初始化）— 复用 TCP 连接，避免每次查询都新建/销毁连接。
# pipeline 运行在 backend 进程的子线程中，使用独立连接池（max=3），
# 与 backend 的连接池（max=5）合计不超过 PostgreSQL max_connections=20。
_pool = None
_POOL_MIN = 1
_POOL_MAX = 3
# 取连接的等待超时。原 10 秒过短：PostgreSQL 重启/容器重建通常需要 20~40 秒，
# 10 秒内拿不到连接就会把正在执行的流水线任务直接打失败，因此放宽到 45 秒。
_POOL_TIMEOUT = 45

# 连接级故障的兜底重试：最多 3 次尝试（首次 + 2 次重试），退避间隔按序取用。
_DB_OPERATION_MAX_ATTEMPTS = 3
_DB_RETRY_BACKOFF_SECONDS = (2.0, 5.0)

# libpq TCP keepalive 参数：Worker 经公网/NAT 直连 VPS PostgreSQL 时，
# 空闲长连接可能被中间网络静默丢弃，启用 keepalive 后可在约 30~60 秒内发现失效连接，
# 避免下次 execute 长时间卡在 TCP 重传直到超时才报 "server closed the connection unexpectedly"。
_LIBPQ_KEEPALIVE_PARAMS = (
    ("keepalives", "1"),
    ("keepalives_idle", "30"),
    ("keepalives_interval", "10"),
    ("keepalives_count", "3"),
)

# 连接级故障：可丢弃旧连接后重试一次；非连接类错误（约束冲突、SQL 错误、语句超时等）不重试。
_RETRYABLE_SQLSTATES = {"57P01", "57P02", "57P03"}


def ensure_libpq_keepalives(dsn):
    """为 PostgreSQL DSN 补齐 libpq keepalive 参数（保留已有设置，不覆盖用户显式配置）。"""
    text = str(dsn or "").strip()
    if not text:
        return text

    if text.startswith(("postgresql://", "postgres://")):
        from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

        parts = urlsplit(text)
        query = dict(parse_qsl(parts.query, keep_blank_values=True))
        changed = False
        for key, value in _LIBPQ_KEEPALIVE_PARAMS:
            if key not in query:
                query[key] = value
                changed = True
        if not changed:
            return text
        return urlunsplit((parts.scheme, parts.netloc, parts.path, urlencode(query), parts.fragment))

    import re

    existing_keys = set(re.findall(r"(?:^|\s)([A-Za-z_][A-Za-z0-9_]*)\s*=", text))
    extras = [f"{key}={value}" for key, value in _LIBPQ_KEEPALIVE_PARAMS if key not in existing_keys]
    if not extras:
        return text
    return f"{text} {' '.join(extras)}"


def _is_pool_timeout_error(exc):
    """是否为 psycopg_pool 取连接超时（PoolTimeout）。"""
    try:
        from psycopg_pool import PoolTimeout
    except Exception:
        return exc.__class__.__name__ == "PoolTimeout"
    return isinstance(exc, PoolTimeout)


def _is_transient_connection_error(exc):
    """判断异常是否为连接级故障（网络断开/服务端终止连接/连接已关闭/取连接超时），值得换连接重试。"""
    # 取连接超时说明数据库短暂不可用（如重启中），属于可重试的基础设施瞬断。
    if _is_pool_timeout_error(exc):
        return True
    if not isinstance(exc, (OperationalError, InterfaceError)):
        return False
    sqlstate = getattr(exc, "sqlstate", None)
    if sqlstate:
        code = str(sqlstate)
        if not (code.startswith("08") or code in _RETRYABLE_SQLSTATES):
            return False
    return True


def _run_db_operation(dsn, operation):
    """取出连接执行 operation(conn)，连接级故障时丢弃旧连接并退避重试（最多 3 次尝试）。

    重试时重新从连接池取连接（失效连接在归还时会被连接池丢弃/校验拦截）；
    若未启用连接池则每次新建直连。非连接类错误（约束冲突、SQL 错误、语句超时等）不重试。
    """
    for attempt in range(_DB_OPERATION_MAX_ATTEMPTS):
        try:
            pool = _get_pool()
            if pool is not None:
                with pool.connection() as conn:
                    try:
                        return operation(conn)
                    except Exception as exc:
                        if _is_transient_connection_error(exc):
                            try:
                                if not conn.closed:
                                    conn.close()
                            except Exception:
                                pass
                        raise
            with connect(dsn, autocommit=True, row_factory=dict_row) as conn:
                return operation(conn)
        except Exception as exc:
            is_last = attempt >= _DB_OPERATION_MAX_ATTEMPTS - 1
            if is_last or not _is_transient_connection_error(exc):
                raise
            delay = _DB_RETRY_BACKOFF_SECONDS[min(attempt, len(_DB_RETRY_BACKOFF_SECONDS) - 1)]
            log.warning(
                "PostgreSQL 连接级故障，已丢弃旧连接，%.1f 秒后重试（第 %d/%d 次尝试）: %s",
                delay,
                attempt + 2,
                _DB_OPERATION_MAX_ATTEMPTS,
                exc,
            )
            time.sleep(delay)


def _get_pool():
    """获取或创建全局连接池（惰性初始化）。

    DSN 来源于 cfg.POSTGRES_DSN（由 apply_runtime_config 注入）。
    若 psycopg_pool 未安装则返回 None，调用方回退到直连模式。
    """
    global _pool
    if _pool is not None:
        return _pool

    try:
        from psycopg_pool import ConnectionPool
    except ImportError:
        return None

    dsn = get_postgres_dsn(optional=True)
    if not dsn:
        return None

    _pool = ConnectionPool(
        conninfo=dsn,
        min_size=_POOL_MIN,
        max_size=_POOL_MAX,
        timeout=_POOL_TIMEOUT,
        # psycopg_pool 默认 check=None（不做探活），会把已失效连接直接交给调用方；
        # 启用取出探活（SELECT 1），失效连接自动丢弃并换新。
        check=ConnectionPool.check_connection,
        kwargs={
            "autocommit": True,
            "row_factory": dict_row,
        },
        open=True,
    )
    return _pool


def close_pool():
    """关闭连接池（应用退出时调用）。"""
    global _pool
    if _pool is not None:
        try:
            _pool.close()
        except Exception:
            pass
        _pool = None


def get_postgres_dsn(optional=False):
    dsn = str(getattr(cfg, "POSTGRES_DSN", "") or "").strip()
    if not dsn and not optional:
        raise RuntimeError("POSTGRES_DSN 未初始化，请先配置 PostgreSQL 连接串。")
    return ensure_libpq_keepalives(dsn)


def get_public_table_identifier(table_name):
    normalized_name = str(table_name or "").strip()
    if not normalized_name:
        raise RuntimeError("数据库表名不能为空。")
    return sql.Identifier(cfg.POSTGRES_SCHEMA, normalized_name)


def execute_postgres_fetchone(statement, params=None, optional=False):
    dsn = get_postgres_dsn(optional=optional)
    if not dsn:
        return None

    def _op(conn):
        with conn.cursor() as cur:
            cur.execute(statement, params or ())
            row = cur.fetchone()
            return dict(row) if row else None

    return _run_db_operation(dsn, _op)


def execute_postgres_fetchall(statement, params=None, optional=False):
    dsn = get_postgres_dsn(optional=optional)
    if not dsn:
        return []

    def _op(conn):
        with conn.cursor() as cur:
            cur.execute(statement, params or ())
            rows = cur.fetchall() or []
            return [dict(row) for row in rows]

    return _run_db_operation(dsn, _op)


def execute_postgres(statement, params=None, optional=False):
    dsn = get_postgres_dsn(optional=optional)
    if not dsn:
        return 0

    def _op(conn):
        with conn.cursor() as cur:
            cur.execute(statement, params or ())
            return cur.rowcount

    return _run_db_operation(dsn, _op)


def execute_postgres_fetchval(statement, params=None, optional=False):
    row = execute_postgres_fetchone(statement, params=params, optional=optional)
    if not row:
        return None
    return next(iter(row.values()))


# ============================================================================
# 表名辅助（原文件行 1426-1439）
# ============================================================================

def get_book_state_table_name():
    return str(getattr(cfg, "BOOK_STATE_TABLE", "") or "book_processing_states").strip() or "book_processing_states"


def get_cloud_runtime_settings_table_name():
    return str(getattr(cfg, "CLOUD_RUNTIME_SETTINGS_TABLE", "") or "channel_runtime_settings").strip() or "channel_runtime_settings"


def get_shared_cloud_runtime_scope_key():
    return "__shared__"


# ============================================================================
# 云端运行设置读写（原文件行 1538-1643）
# ============================================================================

def load_cloud_runtime_setting_from_supabase(channel_name, setting_key):
    key = str(setting_key or "").strip()
    channel = str(channel_name or getattr(cfg, "YOUTUBE_CHANNEL_NAME", "") or "").strip()
    shared_scope = get_shared_cloud_runtime_scope_key()
    if not key:
        return ""

    table_name = get_cloud_runtime_settings_table_name()
    table_sql = get_public_table_identifier(table_name)

    try:
        shared_row = execute_postgres_fetchone(
            sql.SQL(
                """
                SELECT setting_value
                FROM {}
                WHERE channel_name = %s AND setting_key = %s
                LIMIT 1
                """
            ).format(table_sql),
            (shared_scope, key),
        )
        if shared_row:
            return str(shared_row.get("setting_value") or "")

        if channel:
            legacy_row = execute_postgres_fetchone(
                sql.SQL(
                    """
                    SELECT setting_value
                    FROM {}
                    WHERE channel_name = %s AND setting_key = %s
                    LIMIT 1
                    """
                ).format(table_sql),
                (channel, key),
            )
            if legacy_row:
                return str(legacy_row.get("setting_value") or "")

        fallback_row = execute_postgres_fetchone(
            sql.SQL(
                """
                SELECT setting_value
                FROM {}
                WHERE setting_key = %s
                ORDER BY updated_at DESC
                LIMIT 1
                """
            ).format(table_sql),
            (key,),
        )
        if fallback_row:
            return str(fallback_row.get("setting_value") or "")
        return ""
    except Exception as e:
        raise RuntimeError(f"从数据库读取云端运行配置 {key} 失败，请检查表 {table_name}: {e}")


def save_cloud_runtime_setting_to_supabase(channel_name, setting_key, setting_value):
    key = str(setting_key or "").strip()
    value = str(setting_value or "")
    table_name = get_cloud_runtime_settings_table_name()
    shared_scope = get_shared_cloud_runtime_scope_key()
    table_sql = get_public_table_identifier(table_name)

    if not key:
        raise RuntimeError("setting_key 为空，无法将云端运行配置写入数据库")

    try:
        execute_postgres(
            sql.SQL(
                """
                INSERT INTO {} (channel_name, setting_key, setting_value, updated_at)
                VALUES (%s, %s, %s, %s)
                ON CONFLICT (channel_name, setting_key)
                DO UPDATE SET
                  setting_value = EXCLUDED.setting_value,
                  updated_at = EXCLUDED.updated_at
                """
            ).format(table_sql),
            (shared_scope, key, value, dt_module.datetime.now().isoformat()),
        )
    except Exception as e:
        raise RuntimeError(f"写入数据库云端运行配置 {key} 失败，请检查表 {table_name}: {e}")

    return f"postgres:{table_name}:{shared_scope}:{key}"


def delete_cloud_runtime_setting_from_supabase(channel_name, setting_key):
    key = str(setting_key or "").strip()
    shared_scope = get_shared_cloud_runtime_scope_key()
    if not key:
        return False

    table_name = get_cloud_runtime_settings_table_name()
    table_sql = get_public_table_identifier(table_name)
    try:
        execute_postgres(
            sql.SQL("DELETE FROM {} WHERE channel_name = %s AND setting_key = %s").format(table_sql),
            (shared_scope, key),
        )
        return True
    except Exception as e:
        raise RuntimeError(f"删除数据库云端运行配置 {key} 失败，请检查表 {table_name}: {e}")


# ============================================================================
# 配置解析（原文件行 1645-1719 / 2615-2644）
# ============================================================================

def resolve_cloud_text_setting(setting_key, local_value="", source="database", channel_name=None):
    mode = cfg.normalize_runtime_source(source, default="database")
    local_text = str(local_value or "")

    if mode not in {"database", "local"}:
        raise RuntimeError(f"{setting_key} 的来源配置只能是 'database' 或 'local'")

    if mode == "local":
        return local_text

    try:
        cloud_value = load_cloud_runtime_setting_from_supabase(channel_name, setting_key)
    except Exception as e:
        log.warning("读取数据库运行配置 %s 失败，当前回退到本地值: %s", setting_key, e)
        return local_text

    if str(cloud_value).strip():
        log.info("已从数据库读取全局共享云端配置 %s", setting_key)
        return str(cloud_value)

    if str(local_text).strip():
        log.warning(
            "数据库中未找到全局共享云端配置 %s，当前运行临时回退到本地值；如需持久保存，请手动开启云端运行配置同步单元",
            setting_key,
        )
        return local_text

    return local_text




def _podcast_load_channel_setting(channel_name, setting_key):
    normalized_channel = str(channel_name or "").strip()
    normalized_key = str(setting_key or "").strip()
    if not normalized_channel or not normalized_key:
        return ""

    table_sql = get_public_table_identifier(get_cloud_runtime_settings_table_name())
    row = execute_postgres_fetchone(
        sql.SQL(
            """
            SELECT setting_value
            FROM {}
            WHERE channel_name = %s AND setting_key = %s
            ORDER BY updated_at DESC
            LIMIT 1
            """
        ).format(table_sql),
        (normalized_channel, normalized_key),
        optional=True,
    )
    return str((row or {}).get("setting_value") or "").strip()


def _podcast_save_channel_setting(channel_name, setting_key, setting_value):
    normalized_channel = str(channel_name or "").strip()
    normalized_key = str(setting_key or "").strip()
    if not normalized_channel or not normalized_key:
        return False

    now = dt_module.datetime.now().isoformat()
    table_sql = get_public_table_identifier(get_cloud_runtime_settings_table_name())
    execute_postgres(
        sql.SQL(
            """
            INSERT INTO {} (
              channel_name,
              setting_key,
              setting_value,
              created_at,
              updated_at
            )
            VALUES (%s, %s, %s, %s, %s)
            ON CONFLICT (channel_name, setting_key)
            DO UPDATE SET
              setting_value = EXCLUDED.setting_value,
              updated_at = EXCLUDED.updated_at
            """
        ).format(table_sql),
        (
            normalized_channel,
            normalized_key,
            str(setting_value or "").strip(),
            now,
            now,
        ),
        optional=True,
    )
    return True


# ============================================================================
# Books 表 CRUD（原文件行 7971-8009）
# ============================================================================

def _fetch_books_page_from_database(offset, page_size, target_category=""):
    table_sql = get_public_table_identifier("books")
    statement = sql.SQL(
        """
        SELECT book_id, book_name, category, book_data, status, tags
        FROM {}
        """
    ).format(table_sql)
    params = []
    categories = parse_category_filter(target_category)
    # 回收站中的书籍（deleted_at 非空）不再参与流水线处理
    conditions = ["deleted_at IS NULL"]
    if categories:
        # 直接查 category 顶层列（迁移后的数据已有真实顶层列）
        # TARGET_CATEGORY 支持多分类（逗号/顿号/分号分隔），为空则不过滤
        conditions.append("category = ANY(%s)")
        params.append(categories)
    statement += sql.SQL(" WHERE " + " AND ".join(conditions))
    statement += sql.SQL(" ORDER BY book_id LIMIT %s OFFSET %s")
    params.extend([page_size, offset])
    return execute_postgres_fetchall(statement, tuple(params))


def _update_book_status_in_database(book_id, status_value):
    table_sql = get_public_table_identifier("books")
    execute_postgres(
        sql.SQL("UPDATE {} SET status = %s WHERE book_id = %s").format(table_sql),
        (status_value, str(book_id)),
    )


def append_book_status_flag_atomic(book_id, flag):
    """原子地把 flag 追加到 books.status（逗号分隔的标志集合）。

    用单条 UPDATE 完成“判断是否已存在 + 追加”，避免读出-追加-写回在并发下丢失更新。
    返回追加后的 status；若 flag 已存在则返回当前 status。
    """
    flag = str(flag or "").strip()
    if not flag:
        return ""
    table_sql = get_public_table_identifier("books")
    row = execute_postgres_fetchone(
        sql.SQL(
            "UPDATE {tbl} SET status = CASE WHEN status IS NULL OR btrim(status) = '' "
            "THEN %s ELSE status || ',' || %s END, updated_at = now() "
            "WHERE book_id = %s AND (status IS NULL OR btrim(status) = '' "
            "OR position(',' || %s || ',' in ',' || status || ',') = 0) "
            "RETURNING status"
        ).format(tbl=table_sql),
        (flag, flag, str(book_id), flag),
    )
    if row and row.get("status") is not None:
        return row["status"]
    current = execute_postgres_fetchone(
        sql.SQL("SELECT status FROM {} WHERE book_id = %s").format(table_sql),
        (str(book_id),),
    )
    return (current or {}).get("status") or ""


def _update_book_tags_in_database(book_id, tags_value):
    table_sql = get_public_table_identifier("books")
    execute_postgres(
        sql.SQL("UPDATE {} SET tags = %s WHERE book_id = %s").format(table_sql),
        (tags_value, str(book_id)),
    )


def _delete_book_from_database(book_id):
    table_sql = get_public_table_identifier("books")
    execute_postgres(
        sql.SQL("DELETE FROM {} WHERE book_id = %s").format(table_sql),
        (str(book_id),),
    )