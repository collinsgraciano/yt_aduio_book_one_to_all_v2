"""FastAPI 应用入口 — 使用 Jinja2 服务端渲染（替代 Vue）。"""

from __future__ import annotations

import os
import logging
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, Request, Form
from fastapi.middleware.gzip import GZipMiddleware
from fastapi.responses import HTMLResponse, RedirectResponse
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates

from .settings import settings as app_settings
from .auth import AuthMiddleware, COOKIE_NAME, COOKIE_MAX_AGE, create_auth_cookie_value
from .api import channels, oauth, tasks, books, config, settings as system_api, tests, tests_hf, tasks_hf, scheduled_tasks, b2_backup

# ─── 日志配置 ───
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger(__name__)

# ─── 创建 FastAPI 应用 ───

@asynccontextmanager
async def lifespan(app: FastAPI):
    """应用生命周期管理 — 替代已废弃的 @app.on_event 装饰器。"""
    # ── 启动 ──
    logger.info("应用启动中...")
    os.makedirs(app_settings.output_root, exist_ok=True)
    os.makedirs(app_settings.music_dir, exist_ok=True)
    logger.info(f"输出目录: {app_settings.output_root}")
    logger.info(f"音乐目录: {app_settings.music_dir}")
    logger.info(f"基础 URL: {app_settings.base_url}")

    # 启动时种子化 global_settings（将 DEFAULT_CONFIG 写入数据库，幂等）
    try:
        from .services.config_service import seed_global_settings
        result = seed_global_settings()
        logger.info(f"global_settings 种子化完成: {result}")
    except Exception as e:
        logger.warning(f"global_settings 种子化失败（非致命）: {e}")

    # 启动时执行数据库结构迁移（幂等，兼容已存在的表）
    try:
        from .database import execute as db_execute
        from psycopg import sql as pg_sql
        # 1. run_tasks 表添加 updated_at 列
        db_execute(pg_sql.SQL(
            "ALTER TABLE public.run_tasks ADD COLUMN IF NOT EXISTS updated_at timestamptz NOT NULL DEFAULT now()"
        ))
        # 2. global_settings 表的 is_secret 列改为可空（支持 COALESCE 保留已有值）
        db_execute(pg_sql.SQL(
            "ALTER TABLE public.global_settings ALTER COLUMN is_secret DROP NOT NULL"
        ))
        # 3. books 表补充可能缺失的列（init-db.sql 仅在首次建库时执行，已存在的库需手动迁移）
        db_execute(pg_sql.SQL("ALTER TABLE public.books ADD COLUMN IF NOT EXISTS category text"))
        db_execute(pg_sql.SQL("ALTER TABLE public.books ADD COLUMN IF NOT EXISTS total_chapters integer"))
        db_execute(pg_sql.SQL("ALTER TABLE public.books ADD COLUMN IF NOT EXISTS note text"))
        db_execute(pg_sql.SQL("ALTER TABLE public.books ADD COLUMN IF NOT EXISTS book_status varchar(50) DEFAULT 'pending'"))
        # 4. audiobook_chapters 表补充可能缺失的列（TG 缓存 + Worker 认领机制）
        db_execute(pg_sql.SQL("ALTER TABLE public.audiobook_chapters ADD COLUMN IF NOT EXISTS telegram_file_id text"))
        db_execute(pg_sql.SQL("ALTER TABLE public.audiobook_chapters ADD COLUMN IF NOT EXISTS telegram_message_id bigint"))
        db_execute(pg_sql.SQL("ALTER TABLE public.audiobook_chapters ADD COLUMN IF NOT EXISTS upload_status varchar(50) DEFAULT 'pending'"))
        db_execute(pg_sql.SQL("ALTER TABLE public.audiobook_chapters ADD COLUMN IF NOT EXISTS uploaded_at timestamptz"))
        db_execute(pg_sql.SQL("ALTER TABLE public.audiobook_chapters ADD COLUMN IF NOT EXISTS telegram_bot_id integer"))
        db_execute(pg_sql.SQL("ALTER TABLE public.audiobook_chapters ADD COLUMN IF NOT EXISTS telegram_bot_user_id bigint"))
        db_execute(pg_sql.SQL("ALTER TABLE public.audiobook_chapters ADD COLUMN IF NOT EXISTS worker_id varchar(100)"))
        db_execute(pg_sql.SQL("ALTER TABLE public.audiobook_chapters ADD COLUMN IF NOT EXISTS claimed_at timestamptz"))
        db_execute(pg_sql.SQL("ALTER TABLE public.audiobook_chapters ADD COLUMN IF NOT EXISTS error_message text"))
        # 5. channels 表补充 proxy 列
        db_execute(pg_sql.SQL("ALTER TABLE public.channels ADD COLUMN IF NOT EXISTS proxy text"))
        db_execute(pg_sql.SQL("ALTER TABLE public.channels ADD COLUMN IF NOT EXISTS group_name text NOT NULL DEFAULT ''"))
        # 6. 补充索引
        db_execute(pg_sql.SQL("CREATE INDEX IF NOT EXISTS idx_audiobook_chapters_book_id ON public.audiobook_chapters(book_id)"))
        db_execute(pg_sql.SQL("CREATE INDEX IF NOT EXISTS idx_audiobook_chapters_upload_status ON public.audiobook_chapters(upload_status)"))
        db_execute(pg_sql.SQL("CREATE INDEX IF NOT EXISTS idx_chapters_book_status ON public.audiobook_chapters(book_id, upload_status)"))
        db_execute(pg_sql.SQL("CREATE INDEX IF NOT EXISTS idx_books_category ON public.books(category)"))
        db_execute(pg_sql.SQL("CREATE INDEX IF NOT EXISTS idx_books_book_status ON public.books(book_status)"))
        # 书籍列表按 created_at 排序分页；章节统计按 book_id 走覆盖索引（仅索引扫描）
        db_execute(pg_sql.SQL("CREATE INDEX IF NOT EXISTS idx_books_created_at ON public.books(created_at DESC)"))
        db_execute(pg_sql.SQL("CREATE INDEX IF NOT EXISTS idx_chapters_book_stats ON public.audiobook_chapters(book_id) INCLUDE (upload_status, telegram_bot_user_id)"))
        # 增量日志轮询按 (task_id, id) 定位 after_id 之后的行
        db_execute(pg_sql.SQL("CREATE INDEX IF NOT EXISTS idx_run_task_logs_task_id_id ON public.run_task_logs(task_id, id)"))
        # 6. HF 外包任务队列（hf_workers/ 使用，幂等创建）
        db_execute(pg_sql.SQL("""
            CREATE TABLE IF NOT EXISTS public.hf_jobs (
                job_id        serial PRIMARY KEY,
                job_type      varchar(50) NOT NULL,
                book_id       text,
                channel_name  text,
                status        varchar(50) DEFAULT 'pending',
                worker_id     varchar(100),
                claimed_at    timestamptz,
                result        jsonb,
                error_message text,
                retry_count   integer NOT NULL DEFAULT 0,
                created_at    timestamptz NOT NULL DEFAULT now(),
                finished_at   timestamptz
            )
        """))
        # hf_jobs 补充 params 列（测试任务参数传递）
        db_execute(pg_sql.SQL("ALTER TABLE public.hf_jobs ADD COLUMN IF NOT EXISTS params jsonb"))
        db_execute(pg_sql.SQL("CREATE INDEX IF NOT EXISTS idx_hf_jobs_status ON public.hf_jobs(status)"))
        db_execute(pg_sql.SQL("CREATE INDEX IF NOT EXISTS idx_hf_jobs_type_status ON public.hf_jobs(job_type, status)"))
        db_execute(pg_sql.SQL("CREATE INDEX IF NOT EXISTS idx_hf_jobs_channel ON public.hf_jobs(channel_name)"))
        db_execute(pg_sql.SQL("""
            CREATE TABLE IF NOT EXISTS public.hf_worker_stats (
                worker_id      varchar(100) PRIMARY KEY,
                worker_type    varchar(50),
                total_jobs     integer NOT NULL DEFAULT 0,
                success_jobs   integer NOT NULL DEFAULT 0,
                failed_jobs    integer NOT NULL DEFAULT 0,
                total_seconds  bigint NOT NULL DEFAULT 0,
                last_job_at    timestamptz,
                last_seen_at   timestamptz,
                created_at     timestamptz NOT NULL DEFAULT now(),
                updated_at     timestamptz NOT NULL DEFAULT now()
            )
        """))
        # 7. 定时任务表（定时执行 HF 外包任务）
        db_execute(pg_sql.SQL("""
            CREATE TABLE IF NOT EXISTS public.scheduled_tasks (
                schedule_id     serial PRIMARY KEY,
                name            text NOT NULL DEFAULT '',
                channel_name    text NOT NULL,
                cron_expr       text NOT NULL,
                category        text NOT NULL DEFAULT '',
                is_enabled      boolean NOT NULL DEFAULT true,
                last_run_at     timestamptz,
                last_run_status varchar(50),
                last_run_message text,
                next_run_at     timestamptz,
                schedule_mode   varchar(20) NOT NULL DEFAULT 'cron',
                random_start    varchar(5) NOT NULL DEFAULT '',
                random_end      varchar(5) NOT NULL DEFAULT '',
                created_at      timestamptz NOT NULL DEFAULT now(),
                updated_at      timestamptz NOT NULL DEFAULT now()
            )
        """))
        db_execute(pg_sql.SQL("CREATE INDEX IF NOT EXISTS idx_scheduled_tasks_next_run ON public.scheduled_tasks(next_run_at) WHERE is_enabled = true"))
        db_execute(pg_sql.SQL("CREATE INDEX IF NOT EXISTS idx_scheduled_tasks_channel ON public.scheduled_tasks(channel_name)"))
        # scheduled_tasks 补充 config_overrides 列（定时任务自定义运行配置覆盖）
        db_execute(pg_sql.SQL("ALTER TABLE public.scheduled_tasks ADD COLUMN IF NOT EXISTS config_overrides jsonb"))
        db_execute(pg_sql.SQL("ALTER TABLE public.scheduled_tasks ADD COLUMN IF NOT EXISTS group_name text NOT NULL DEFAULT ''"))
        # scheduled_tasks 补充调度模式列：cron（固定 Cron）/ daily_random（每天在窗口内随机一个时间点）
        db_execute(pg_sql.SQL("ALTER TABLE public.scheduled_tasks ADD COLUMN IF NOT EXISTS schedule_mode varchar(20) NOT NULL DEFAULT 'cron'"))
        db_execute(pg_sql.SQL("ALTER TABLE public.scheduled_tasks ADD COLUMN IF NOT EXISTS random_start varchar(5) NOT NULL DEFAULT ''"))
        db_execute(pg_sql.SQL("ALTER TABLE public.scheduled_tasks ADD COLUMN IF NOT EXISTS random_end varchar(5) NOT NULL DEFAULT ''"))
        logger.info("数据库迁移完成: run_tasks + global_settings + books + channels + audiobook_chapters + hf_jobs + scheduled_tasks 列/索引补全")
    except Exception as e:
        logger.warning(f"数据库迁移失败（非致命）: {e}")

    # 启动时执行一次清理
    try:
        from .services.task_service import cleanup_old_tasks
        cleanup_old_tasks()
        logger.info("启动清理完成")
    except Exception as e:
        logger.warning(f"启动清理失败（非致命）: {e}")

    # 启动定时任务调度器
    try:
        from .services.scheduler_service import refresh_next_run_times, start_scheduler
        refresh_next_run_times()
        start_scheduler()
        logger.info("定时任务调度器已启动")
    except Exception as e:
        logger.warning(f"定时任务调度器启动失败（非致命）: {e}")

    # 启动 B2 备份定时调度器
    try:
        from .api.b2_backup import start_scheduler as start_b2_scheduler
        start_b2_scheduler()
    except Exception as e:
        logger.warning(f"B2备份调度器启动失败（非致命）: {e}")

    yield

    # ── 关闭 ──
    # 停止定时任务调度器
    try:
        from .services.scheduler_service import stop_scheduler
        stop_scheduler()
    except Exception:
        pass

    # 停止 B2 备份调度器
    try:
        from .api.b2_backup import stop_scheduler as stop_b2_scheduler
        stop_b2_scheduler()
    except Exception:
        pass
    # 关闭 backend 数据库连接池
    try:
        from .database import close_pool
        close_pool()
    except Exception:
        pass
    # 关闭 pipeline 数据库连接池
    try:
        from pipeline.db import close_pool as close_pipeline_pool
        close_pipeline_pool()
    except Exception:
        pass
    logger.info("应用关闭")


app = FastAPI(
    title="有声书 YouTube 频道管理系统",
    description="多频道管理、视频上传、配置管理",
    version="2.0.0",
    docs_url="/api/docs",
    redoc_url="/api/redoc",
    lifespan=lifespan,
)

# ─── 认证中间件 ───
app.add_middleware(AuthMiddleware)

# ─── 响应压缩（JSON/HTML/CSS/JS 超过 500 字节自动 gzip）───
app.add_middleware(GZipMiddleware, minimum_size=500)


# ─── 本地静态资源（Bootstrap / Icons），不依赖外链 CDN ───
class StaticCacheFiles(StaticFiles):
    """静态文件服务：为浏览器增加长期缓存头。"""

    async def get_response(self, path, scope):
        response = await super().get_response(path, scope)
        if response.status_code == 200:
            response.headers.setdefault("Cache-Control", "public, max-age=86400")
        return response


app.mount(
    "/static",
    StaticCacheFiles(directory=str(Path(__file__).parent / "static")),
    name="static",
)

# ─── 注册 API 路由 ───
app.include_router(channels.router)
app.include_router(oauth.router)
app.include_router(tasks.router)
app.include_router(books.router)
app.include_router(config.router)
app.include_router(system_api.router)
app.include_router(tests.router)
app.include_router(tests_hf.router)
app.include_router(tasks_hf.router)
app.include_router(scheduled_tasks.router)
app.include_router(b2_backup.router)

# ─── Jinja2 模板 ───
templates_dir = Path(__file__).parent / "templates"
templates = Jinja2Templates(directory=str(templates_dir))


# ═══════════════════════════════════════════════════
# 登录 / 登出
# ═══════════════════════════════════════════════════

@app.get("/login", response_class=HTMLResponse)
async def page_login(request: Request):
    """登录页。"""
    return templates.TemplateResponse("login.html", {"request": request})


@app.post("/login")
async def do_login(request: Request, password: str = Form(...)):
    """处理登录表单提交。"""
    if password == app_settings.app_password:
        resp = RedirectResponse(url="/", status_code=302)
        resp.set_cookie(
            key=COOKIE_NAME,
            value=create_auth_cookie_value(),
            max_age=COOKIE_MAX_AGE,
            httponly=True,
            samesite="lax",
        )
        logger.info("用户登录成功")
        return resp

    return templates.TemplateResponse("login.html", {
        "request": request,
        "error": "密码错误，请重试",
    })


@app.get("/logout")
async def do_logout():
    """登出 — 清除 Cookie。"""
    resp = RedirectResponse(url="/login", status_code=302)
    resp.delete_cookie(COOKIE_NAME)
    return resp


# ═══════════════════════════════════════════════════
# 页面路由（服务端渲染）
# ═══════════════════════════════════════════════════

@app.get("/", response_class=HTMLResponse)
async def page_dashboard(request: Request):
    """仪表盘。"""
    return templates.TemplateResponse("dashboard.html", {"request": request})


@app.get("/channels", response_class=HTMLResponse)
async def page_channels(request: Request):
    """频道列表。"""
    return templates.TemplateResponse("channels.html", {"request": request})


@app.get("/channels/{channel_name}", response_class=HTMLResponse)
async def page_channel_detail(request: Request, channel_name: str):
    """频道详情。"""
    return templates.TemplateResponse("channel_detail.html", {
        "request": request, "channel_name": channel_name,
    })


@app.get("/tasks", response_class=HTMLResponse)
async def page_tasks(request: Request):
    """任务列表。"""
    return templates.TemplateResponse("tasks.html", {"request": request})


@app.get("/hf-jobs", response_class=HTMLResponse)
async def page_hf_jobs(request: Request):
    """HF 外包任务队列监控。"""
    return templates.TemplateResponse("hf_jobs.html", {"request": request})


@app.get("/tasks/{task_id}", response_class=HTMLResponse)
async def page_task_detail(request: Request, task_id: str):
    """任务详情（含实时日志轮询）。"""
    return templates.TemplateResponse("task_detail.html", {
        "request": request, "task_id": task_id,
    })


@app.get("/books", response_class=HTMLResponse)
async def page_books(request: Request):
    """书籍列表。"""
    return templates.TemplateResponse("books.html", {"request": request})


@app.get("/settings", response_class=HTMLResponse)
async def page_settings(request: Request):
    """全局设置。"""
    return templates.TemplateResponse("settings.html", {"request": request})


@app.get("/b2-backup", response_class=HTMLResponse)
async def page_b2_backup(request: Request):
    """B2 云备份。"""
    return templates.TemplateResponse("b2_backup.html", {"request": request})


@app.get("/tests/ai", response_class=HTMLResponse)
async def page_test_ai(request: Request):
    """AI 测试。"""
    return templates.TemplateResponse("ai_test.html", {"request": request})


@app.get("/tests/upload", response_class=HTMLResponse)
async def page_test_upload(request: Request):
    """上传测试。"""
    return templates.TemplateResponse("upload_test.html", {"request": request})


@app.get("/tests/tg-download", response_class=HTMLResponse)
async def page_test_tg_download(request: Request):
    """TG 音频下载测试。"""
    return templates.TemplateResponse("tg_download_test.html", {"request": request})


@app.get("/tests/bgm", response_class=HTMLResponse)
async def page_test_bgm(request: Request):
    """BGM 混音测试。"""
    return templates.TemplateResponse("bgm_test.html", {"request": request})


@app.get("/oauth/success", response_class=HTMLResponse)
async def page_oauth_success(request: Request, channel: str = ""):
    """OAuth 授权成功页。"""
    return templates.TemplateResponse("oauth_result.html", {
        "request": request, "success": True, "channel": channel,
    })


@app.get("/oauth/error", response_class=HTMLResponse)
async def page_oauth_error(request: Request, message: str = ""):
    """OAuth 授权失败页。"""
    return templates.TemplateResponse("oauth_result.html", {
        "request": request, "success": False, "message": message,
    })


