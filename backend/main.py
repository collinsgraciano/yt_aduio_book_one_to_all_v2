"""FastAPI 应用入口 — 使用 Jinja2 服务端渲染（替代 Vue）。"""

from __future__ import annotations

import os
import hmac
import time
import logging
import threading
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, Request, Form
from fastapi.middleware.gzip import GZipMiddleware
from fastapi.responses import HTMLResponse, RedirectResponse
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates

from .settings import settings as app_settings
from .auth import AuthMiddleware, COOKIE_NAME, COOKIE_MAX_AGE, create_auth_cookie_value
from .api import channels, oauth, tasks, books, config, settings as system_api, tests, tests_hf, tasks_hf, scheduled_tasks, b2_backup, analytics, maintenance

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

    # 启动时执行版本化数据库迁移（migrations/NNN_*.sql + public.schema_migrations）
    # 迁移失败会抛出异常终止启动，避免带着不完整表结构继续服务
    from .migrations import run_migrations
    migration_result = run_migrations()
    logger.info("数据库迁移完成: %s", migration_result)

    # 启动时执行一次清理
    try:
        from .services.task_service import cleanup_old_tasks
        cleanup_old_tasks()
        logger.info("启动清理完成")
    except Exception as e:
        logger.warning(f"启动清理失败（非致命）: {e}")

    # 启动时恢复被重启中断的遗留任务（否则对应频道会永久无法创建新任务）
    try:
        from .services.task_service import recover_interrupted_tasks
        recover_interrupted_tasks()
    except Exception as e:
        logger.warning(f"启动恢复遗留任务失败（非致命）: {e}")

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

    # 启动残留状态定时清理线程（book_processing_states，每小时一次，TTL 默认 24 小时）
    try:
        from .services.state_cleanup_service import start_state_cleanup
        start_state_cleanup()
    except Exception as e:
        logger.warning(f"残留状态清理线程启动失败（非致命）: {e}")

    # 启动频道播放量每日同步线程（每天 06:00，启动时补跑当天缺失的快照）
    try:
        from .services.analytics_service import start_daily_sync
        start_daily_sync()
    except Exception as e:
        logger.warning(f"频道播放量同步线程启动失败（非致命）: {e}")

    yield

    # ── 关闭 ──
    try:
        from .services.state_cleanup_service import stop_state_cleanup
        stop_state_cleanup()
    except Exception:
        pass
    try:
        from .services.analytics_service import stop_daily_sync
        stop_daily_sync()
    except Exception:
        pass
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
app.include_router(maintenance.router)
app.include_router(analytics.router)

# ─── Jinja2 模板 ───
templates_dir = Path(__file__).parent / "templates"
templates = Jinja2Templates(directory=str(templates_dir))


# ═══════════════════════════════════════════════════
# 登录 / 登出
# ═══════════════════════════════════════════════════

# 登录失败限流（进程内）：同一 IP 5 分钟内最多失败 5 次
_LOGIN_WINDOW_S = 300
_LOGIN_MAX_FAILS = 5
_login_failures: dict[str, list[float]] = {}
_login_lock = threading.Lock()


def _login_client_ip(request: Request) -> str:
    return request.client.host if request.client else "unknown"


def _login_rate_limited(ip: str) -> bool:
    now = time.time()
    with _login_lock:
        recent = [t for t in _login_failures.get(ip, []) if now - t < _LOGIN_WINDOW_S]
        if recent:
            _login_failures[ip] = recent
        else:
            _login_failures.pop(ip, None)
        return len(recent) >= _LOGIN_MAX_FAILS


def _record_login_failure(ip: str):
    with _login_lock:
        _login_failures.setdefault(ip, []).append(time.time())


def _clear_login_failures(ip: str):
    with _login_lock:
        _login_failures.pop(ip, None)


@app.get("/login", response_class=HTMLResponse)
async def page_login(request: Request):
    """登录页。"""
    return templates.TemplateResponse("login.html", {"request": request})


@app.post("/login")
async def do_login(request: Request, password: str = Form(...)):
    """处理登录表单提交（带失败限流）。"""
    configured_password = (app_settings.app_password or "").strip()
    if not configured_password:
        logger.error("APP_PASSWORD 未配置，拒绝登录")
        return templates.TemplateResponse(
            "login.html",
            {"request": request, "error": "服务端未配置登录密码（APP_PASSWORD）"},
            status_code=503,
        )

    ip = _login_client_ip(request)
    if _login_rate_limited(ip):
        logger.warning("登录限流触发: ip=%s", ip)
        return templates.TemplateResponse(
            "login.html",
            {"request": request, "error": "尝试次数过多，请 5 分钟后再试"},
            status_code=429,
        )

    if hmac.compare_digest(password.encode("utf-8"), configured_password.encode("utf-8")):
        _clear_login_failures(ip)
        resp = RedirectResponse(url="/", status_code=302)
        resp.set_cookie(
            key=COOKIE_NAME,
            value=create_auth_cookie_value(),
            max_age=COOKIE_MAX_AGE,
            httponly=True,
            samesite="lax",
            secure=bool(app_settings.cookie_secure),
        )
        logger.info("用户登录成功")
        return resp

    _record_login_failure(ip)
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


@app.get("/analytics", response_class=HTMLResponse)
async def page_analytics(request: Request):
    """频道播放统计。"""
    return templates.TemplateResponse("analytics.html", {"request": request})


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


@app.get("/tests/hf-audio", response_class=HTMLResponse)
async def page_test_hf_audio(request: Request):
    """HF 音频缓存测试。"""
    return templates.TemplateResponse("hf_audio_test.html", {"request": request})


@app.get("/tests/bgm", response_class=HTMLResponse)
async def page_test_bgm(request: Request):
    """BGM 混音测试。"""
    return templates.TemplateResponse("bgm_test.html", {"request": request})


@app.get("/oauth/success", response_class=HTMLResponse)
async def page_oauth_success(
    request: Request,
    channel: str = "",
    created: str = "",
    verified: str = "",
    actual_title: str = "",
    name_mismatch: str = "",
    suggested_name: str = "",
    conflict_channel: str = "",
    note: str = "",
):
    """OAuth 授权成功页（含授权后频道名校验 / 自动创建 / 重复添加提示）。"""
    return templates.TemplateResponse("oauth_result.html", {
        "request": request, "success": True, "channel": channel,
        "created": created == "1",
        "verified": verified == "1",
        "actual_title": actual_title,
        "name_mismatch": name_mismatch == "1",
        "suggested_name": suggested_name,
        "conflict_channel": conflict_channel,
        "note": note,
    })


@app.get("/oauth/error", response_class=HTMLResponse)
async def page_oauth_error(request: Request, message: str = ""):
    """OAuth 授权失败页。"""
    return templates.TemplateResponse("oauth_result.html", {
        "request": request, "success": False, "message": message,
    })


