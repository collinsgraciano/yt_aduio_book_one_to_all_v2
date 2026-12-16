"""版本化数据库迁移执行器。

规则：
  - 迁移文件位于仓库根目录 migrations/，命名 NNN_<name>.sql，按文件名排序依次执行
  - 已执行的迁移记录在 public.schema_migrations(version, filename, checksum, applied_at)
  - 每个迁移文件在一个事务内执行：文件 SQL + 写入 schema_migrations 同时提交；
    失败则回滚并抛出异常，由调用方终止应用启动（不再带着不完整表结构继续运行）
  - 已应用的迁移文件视为不可变：内容校验和变化时只告警，不重复执行
  - 迁移 SQL 必须自身幂等（CREATE ... IF NOT EXISTS 等），以兼容旧库（无迁移记录但表已存在）
"""

from __future__ import annotations

import hashlib
import logging
from pathlib import Path

from psycopg import connect

from .settings import get_dsn

logger = logging.getLogger(__name__)

MIGRATIONS_DIR = Path(__file__).resolve().parent.parent / "migrations"


def _schema_migrations_ddl() -> str:
    return """
        CREATE TABLE IF NOT EXISTS public.schema_migrations (
            version    text PRIMARY KEY,
            filename   text NOT NULL,
            checksum   text NOT NULL,
            applied_at timestamptz NOT NULL DEFAULT now()
        )
    """


def list_migration_files() -> list[Path]:
    """返回按文件名排序的迁移文件列表。"""
    if not MIGRATIONS_DIR.is_dir():
        return []
    return sorted(
        p for p in MIGRATIONS_DIR.glob("*.sql")
        if p.is_file() and not p.name.startswith("_")
    )


def run_migrations() -> dict:
    """执行所有未应用的迁移。任何迁移失败都会抛出异常，由调用方终止启动。"""
    dsn = get_dsn()
    if not dsn:
        raise RuntimeError("数据库连接串未配置（DATABASE_URL），无法执行迁移")

    files = list_migration_files()
    if not files:
        logger.warning("未找到迁移文件目录或目录为空: %s", MIGRATIONS_DIR)
        return {"applied": [], "total": 0}

    applied_now: list[str] = []
    conn = connect(dsn, autocommit=False)
    try:
        with conn.cursor() as cur:
            cur.execute(_schema_migrations_ddl())
            cur.execute("SELECT version, checksum FROM public.schema_migrations")
            done = {row[0]: row[1] for row in cur.fetchall()}
        conn.commit()

        for path in files:
            version = path.stem
            sql_text = path.read_text(encoding="utf-8")
            checksum = hashlib.sha256(sql_text.encode("utf-8")).hexdigest()

            if version in done:
                if done[version] != checksum:
                    logger.warning(
                        "迁移 %s 已应用但文件内容已变化（校验和不一致）；已应用迁移应视为不可变，请新增迁移文件",
                        version,
                    )
                continue

            logger.info("应用数据库迁移: %s", version)
            try:
                with conn.cursor() as cur:
                    # psycopg3 在无参数时使用简单查询协议，可一次执行多条语句
                    cur.execute(sql_text)
                    cur.execute(
                        "INSERT INTO public.schema_migrations (version, filename, checksum) "
                        "VALUES (%s, %s, %s)",
                        (version, path.name, checksum),
                    )
                conn.commit()
                applied_now.append(version)
            except Exception as exc:
                conn.rollback()
                logger.error("数据库迁移失败（已回滚）: %s -> %s", version, exc)
                raise RuntimeError(f"数据库迁移 {version} 失败: {exc}") from exc
    finally:
        conn.close()

    logger.info(
        "数据库迁移完成：本次应用 %d 个（%s），共 %d 个迁移文件",
        len(applied_now), ", ".join(applied_now) or "无", len(files),
    )
    return {"applied": applied_now, "total": len(files)}
