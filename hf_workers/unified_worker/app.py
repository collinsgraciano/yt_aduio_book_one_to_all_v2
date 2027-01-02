"""统一 Worker — HF Space 上的远程执行器（流水线 + 测试合一）。

将原 pipeline_worker 和 test_worker 合并为单个 HF Space，流水线与测试共享统一槽位池：
  - WORKER_SLOTS:   共享并发上限（默认 2，0 = 不限制）
  - 流水线任务：队列认领模式，处理重型流水线任务（TG下载→混音→AI→封装→上传）
  - 测试请求：同步执行模式，处理轻量测试实验（AI/上传/TG下载/BGM混音）
  两类任务共用全部槽位：任一类空闲时另一类都可占用，3 台 Worker × 2 = 最多 6 个并发实例。

不重写流水线逻辑，复用 pipeline/ 全部代码，与轨道A（本机自跑）完全一致。
凭证不落地 HF，所有 TG/YouTube API 调用均经 VPS 中继代理。
"""

from __future__ import annotations

import os
import sys
import json
import time
import hmac
import shutil
import hashlib
import zipfile
import tempfile
import logging
import threading
import traceback
import uuid
from collections import deque
from contextlib import contextmanager
from datetime import datetime

import requests
import psycopg
from psycopg.types.json import Jsonb
from flask import Flask, request, jsonify, Response, redirect

# 共享工具
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from shared import upsert_worker_stats as _shared_upsert_worker_stats

# ═══════════════════════════════════════════════════════════
# 配置
# ═══════════════════════════════════════════════════════════

POSTGRES_DSN = os.environ.get("POSTGRES_DSN", "")
VPS_RELAY_URL = os.environ.get("VPS_RELAY_URL", "").rstrip("/")
RELAY_API_KEY = os.environ.get("RELAY_API_KEY", "").strip()
# 统一槽位池：流水线任务与测试请求共享同一并发上限（默认 2，0 = 不限制）
WORKER_SLOTS = int(os.environ.get("WORKER_SLOTS", "2"))
WORKER_ID = f"hf_{uuid.uuid4().hex[:8]}"

OUTPUT_ROOT = os.environ.get("OUTPUT_ROOT", "/tmp/output")
MUSIC_DIR = os.environ.get("MUSIC_DIR", "/data/music")
MUSIC_ZIP_URL = os.environ.get(
    "MUSIC_ZIP_URL",
    "https://huggingface.co/datasets/oooooo1323/cm/resolve/main/Parisian%20Breeze.zip",
)

# BGM 支持的音频扩展名
_BGM_EXTENSIONS = (".mp3", ".wav", ".flac", ".ogg", ".m4a", ".aac", ".wma")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("unified_worker")

app = Flask(__name__)

# 屏蔽 werkzeug 每次请求的 INFO 日志（GET / HTTP/1.1 200 等干扰信息）
logging.getLogger("werkzeug").setLevel(logging.WARNING)

# ── 任务日志尾部捕获（随结果写回 hf_jobs.result.log_tail，便于页面排查失败原因）──
_LOG_TAIL_MAX = 120          # 每个任务线程保留的最多日志行数
_LOG_TAIL_RESULT_LINES = 60  # 写回结果的最多日志行数
_log_tail_local = threading.local()


class _JobLogTailHandler(logging.Handler):
    """仅捕获当前任务线程产生的日志，避免多任务并发时互相串日志。"""

    def emit(self, record):
        buf = getattr(_log_tail_local, "buf", None)
        if buf is None:
            return
        try:
            buf.append(self.format(record))
        except Exception:
            pass


_job_log_tail_handler = _JobLogTailHandler()
_job_log_tail_handler.setLevel(logging.INFO)
_job_log_tail_handler.setFormatter(
    logging.Formatter("%(asctime)s [%(levelname)s] %(name)s: %(message)s", "%Y-%m-%d %H:%M:%S")
)
logging.getLogger().addHandler(_job_log_tail_handler)


# ═══════════════════════════════════════════════════════════
# 鉴权 — 共享密钥（X-Relay-Key）+ 面板签名 Cookie
# ═══════════════════════════════════════════════════════════

def _relay_headers() -> dict:
    """Worker 主动调用 VPS 中继时携带的鉴权头。"""
    return {"X-Relay-Key": RELAY_API_KEY} if RELAY_API_KEY else {}


def _worker_panel_token(ttl_seconds: int = 86400) -> str:
    exp = int(time.time()) + int(ttl_seconds)
    sig = hmac.new(RELAY_API_KEY.encode("utf-8"), str(exp).encode("ascii"), hashlib.sha256).hexdigest()
    return f"{exp}.{sig}"


def _verify_worker_panel_token(token: str) -> bool:
    if not token or "." not in token or not RELAY_API_KEY:
        return False
    exp_s, _, sig = token.partition(".")
    try:
        exp = int(exp_s)
    except ValueError:
        return False
    if exp < time.time():
        return False
    expected = hmac.new(RELAY_API_KEY.encode("utf-8"), exp_s.encode("ascii"), hashlib.sha256).hexdigest()
    return hmac.compare_digest(sig, expected)


# 允许浏览器面板（签名 Cookie）访问的路径；/process、/run-sync 必须携带 X-Relay-Key
_WORKER_PANEL_PATHS = frozenset({
    "/", "/status", "/batch-status", "/bgm-status",
    "/process-batch", "/batch-stop", "/refresh-config",
    "/test-relay", "/sync-bgm", "/redeploy",
})


@app.before_request
def _enforce_worker_auth():
    """统一入口鉴权。

    - /health 公开（调度器健康检查）
    - 携带正确 X-Relay-Key 的请求放行（中继调度、后端转发测试）
    - 面板路径可用签名 Cookie 访问（浏览器调试面板）
    - 其余一律 401（未配置 RELAY_API_KEY 时同样拒绝，避免裸奔）
    """
    path = request.path
    if path == "/health" or path == "/login":
        return None

    provided = request.headers.get("X-Relay-Key", "")
    if provided and RELAY_API_KEY and hmac.compare_digest(provided, RELAY_API_KEY):
        return None
    if provided:
        return jsonify({"ok": False, "error": "unauthorized"}), 401

    if path in _WORKER_PANEL_PATHS and _verify_worker_panel_token(request.cookies.get("worker_auth", "")):
        return None
    if path == "/":
        # 交给 panel() 决定跳转登录页
        return None

    return jsonify({"ok": False, "error": "unauthorized"}), 401

# ═══════════════════════════════════════════════════════════
# 统一槽位池 — 流水线与测试共享并发上限（默认 2，0 = 不限制）
# ═══════════════════════════════════════════════════════════

_lock = threading.Lock()

# 正在处理中的流水线任务 ID（供心跳线程续约 heartbeat_at）
_active_job_ids: set[int] = set()
_HEARTBEAT_INTERVAL_S = 60

# ── 流水线槽位 ──
_pipeline_slots_in_use = 0
_pipeline_current_job: dict | None = None
_pipeline_current_progress: str = ""

# ── 测试槽位 ──
_test_slots_in_use = 0
_test_current_job: dict | None = None
_test_current_progress: str = ""

# 运行时槽位上限（可由中继 /api/worker-slots 动态调整，无需重启）
# 流水线与测试共享同一个槽位池：0 = 不限制（无并发上限）；1~_SLOTS_MAX = 明确上限；默认 2
_slots_limit = max(0, WORKER_SLOTS)
_SLOTS_MAX = 16
_SLOTS_SYNC_INTERVAL_S = 30
# 不限制时向中继汇报的可触发空闲槽位数（调度器每轮最多为单 Worker 触发的任务数）
_UNLIMITED_FREE_REPORT = 16


def _total_slots_in_use_locked() -> int:
    """当前占用的槽位总数（流水线 + 测试，调用方需持有 _lock）。"""
    return _pipeline_slots_in_use + _test_slots_in_use


def _slots_full(limit: int, in_use: int) -> bool:
    """槽位是否已满：limit<=0 表示不限制，永不占满。"""
    return limit > 0 and in_use >= limit


def _report_slots(limit: int, in_use: int) -> tuple[int, int]:
    """返回 (free_slots, total_slots)；total_slots=0 表示不限制。"""
    if limit <= 0:
        return _UNLIMITED_FREE_REPORT, 0
    return max(0, limit - in_use), limit


def _apply_slot_limits(slots=None) -> int:
    """更新统一槽位上限（线程安全）。

    0 = 不限制（无并发上限）；1~16 = 明确上限；None/非法值/负数 = 不修改当前设置。
    返回更新后的槽位上限。
    """
    global _slots_limit
    with _lock:
        if slots is not None:
            try:
                n = int(slots)
            except (TypeError, ValueError):
                n = -1
            if n >= 0:
                _slots_limit = min(_SLOTS_MAX, n)
        return _slots_limit


def _slots_sync_loop():
    """从中继拉取槽位上限配置并动态应用。"""
    last: int | None = None
    while True:
        if VPS_RELAY_URL:
            try:
                resp = requests.get(f"{VPS_RELAY_URL}/api/worker-slots", timeout=10, headers=_relay_headers())
                if resp.status_code == 200:
                    data = resp.json()
                    # 新字段 slots；兼容旧中继仅返回 pipeline_slots/test_slots
                    slot_val = data.get("slots")
                    if slot_val is None:
                        slot_val = data.get("pipeline_slots")
                    limit = _apply_slot_limits(slot_val)
                    if limit != last:
                        logger.info("[槽位] 共享槽位上限同步: %d%s", limit, "（不限制）" if limit == 0 else "")
                        last = limit
            except Exception as e:
                logger.debug("[槽位] 同步槽位配置失败: %s", e)
        time.sleep(_SLOTS_SYNC_INTERVAL_S)

# ═══════════════════════════════════════════════════════════
# 数据库工具（共享）
# ═══════════════════════════════════════════════════════════

ALL_JOB_TYPES = ("tg_cache_pipeline", "test_ai", "test_upload", "test_tg_download", "test_bgm")
TEST_JOB_TYPES = ("test_ai", "test_upload", "test_tg_download", "test_bgm")

try:
    from psycopg_pool import ConnectionPool as _ConnectionPool
except Exception:  # psycopg_pool 未安装时回退为每次新建连接
    _ConnectionPool = None

_conn_pool = None
_conn_pool_lock = threading.Lock()


def _worker_postgres_dsn() -> str:
    """Worker 自身连接使用的 DSN：补齐 libpq keepalive 参数（复用 pipeline.db 的规范化逻辑）。"""
    try:
        from pipeline.db import ensure_libpq_keepalives
        return ensure_libpq_keepalives(POSTGRES_DSN)
    except Exception:
        return POSTGRES_DSN


def _get_pool():
    """懒初始化连接池（进程内单例；初始化失败时返回 None 走直连回退）。"""
    global _conn_pool
    if _ConnectionPool is None or not POSTGRES_DSN:
        return None
    if _conn_pool is not None:
        return _conn_pool
    with _conn_pool_lock:
        if _conn_pool is None:
            try:
                _conn_pool = _ConnectionPool(
                    conninfo=_worker_postgres_dsn(),
                    min_size=1,
                    max_size=max(1, int(os.environ.get("WORKER_DB_POOL_MAX", "4"))),
                    timeout=10,
                    # 公网长连接取出前探活（SELECT 1），失效连接自动丢弃并换新
                    check=_ConnectionPool.check_connection,
                    open=True,
                    name="unified_worker",
                )
            except Exception as e:
                logger.warning("[DB] 初始化连接池失败，回退为每次新建连接: %s", e)
                return None
        return _conn_pool


@contextmanager
def _get_conn():
    """获取 PostgreSQL 连接（优先复用连接池；正常退出时提交事务）。"""
    if not POSTGRES_DSN:
        raise RuntimeError("POSTGRES_DSN 未配置")
    pool = _get_pool()
    if pool is not None:
        with pool.connection() as conn:
            yield conn
    else:
        with psycopg.connect(_worker_postgres_dsn(), autocommit=False) as conn:
            yield conn


def _claim_next_pipeline_job() -> dict | None:
    """原子认领一个流水线任务：按频道公平轮转 + 频道内 FIFO（FOR UPDATE SKIP LOCKED）。

    选择「各频道最早 pending 任务中 created_at 最早」的频道，再认领该频道最早的 pending 任务。
    这样某频道大量堆积时不会饿死其他频道，同时单频道内保持先入先出。
    """
    with _get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """SELECT channel_name
                   FROM public.hf_jobs
                   WHERE job_type = 'tg_cache_pipeline' AND status = 'pending'
                   GROUP BY channel_name
                   ORDER BY MIN(created_at), channel_name
                   LIMIT 16"""
            )
            channels = [row[0] for row in cur.fetchall()]
            for channel in channels:
                cur.execute(
                    """UPDATE public.hf_jobs
                       SET status = 'processing', worker_id = %s, claimed_at = now(), heartbeat_at = now()
                       WHERE ctid IN (
                           SELECT ctid FROM public.hf_jobs
                           WHERE job_type = 'tg_cache_pipeline' AND status = 'pending'
                             AND channel_name IS NOT DISTINCT FROM %s
                           ORDER BY created_at, job_id
                           LIMIT 1
                           FOR UPDATE SKIP LOCKED
                       )
                       RETURNING job_id, book_id, channel_name, params""",
                    (WORKER_ID, channel),
                )
                row = cur.fetchone()
                if row:
                    colnames = [d.name for d in cur.description]
                    job = dict(zip(colnames, row))
                    conn.commit()
                    return job
            conn.commit()
    return None


def _fetch_book_record(book_id: str) -> dict | None:
    """从 books 表读取书籍记录。"""
    with _get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT book_id, book_name, author, category, total_chapters, book_data, tags, status, book_status "
                "FROM public.books WHERE book_id = %s AND deleted_at IS NULL LIMIT 1",
                (str(book_id),),
            )
            row = cur.fetchone()
            if not row:
                return None
            colnames = [d.name for d in cur.description]
            return dict(zip(colnames, row))


def _record_result(job_id: int, status: str, result: dict, error_message: str = "") -> int:
    """写回 hf_jobs 结果（带栅栏）。

    仅当该任务此刻仍归属本 Worker 且处于 processing 时才写入，
    避免任务已被心跳超时重置（甚至被其他 Worker 接管）后，旧结果覆盖新状态。
    返回受影响行数，0 表示本次结果被栅栏丢弃。
    """
    with _get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """UPDATE public.hf_jobs
                   SET status = %s, result = %s, error_message = %s, finished_at = now()
                   WHERE job_id = %s AND status = 'processing' AND worker_id = %s""",
                (status, Jsonb(result) if result else None, error_message, job_id, WORKER_ID),
            )
            rowcount = cur.rowcount
        conn.commit()
    return rowcount


def _requeue_job(job_id: int, result: dict, error_message: str) -> str:
    """基础设施瞬态失败：把任务退回 pending（retry_count+1），达到上限才置 failed。返回最终状态（空串=被栅栏丢弃）。"""
    max_retries = max(1, int(os.environ.get("JOB_MAX_RETRIES", "3") or 3))
    with _get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """UPDATE public.hf_jobs
                      SET retry_count = COALESCE(retry_count, 0) + 1,
                          status = CASE WHEN COALESCE(retry_count, 0) + 1 >= %s THEN 'failed' ELSE 'pending' END,
                          worker_id = NULL,
                          claimed_at = NULL,
                          heartbeat_at = NULL,
                          finished_at = CASE WHEN COALESCE(retry_count, 0) + 1 >= %s THEN now() ELSE NULL END,
                          result = %s,
                          error_message = %s
                    WHERE job_id = %s
                      AND status = 'processing'
                      AND worker_id = %s
                   RETURNING status""",
                (
                    max_retries, max_retries,
                    Jsonb(result) if result else None,
                    error_message[:4000] if error_message else "",
                    job_id, WORKER_ID,
                ),
            )
            row = cur.fetchone()
        conn.commit()
    return row[0] if row else ""


def _heartbeat_loop():
    """定期为正在处理的流水线任务续约 heartbeat_at，避免被中继误判为超时。"""
    while True:
        try:
            with _lock:
                ids = list(_active_job_ids)
            if ids:
                with _get_conn() as conn:
                    with conn.cursor() as cur:
                        cur.execute(
                            "UPDATE public.hf_jobs SET heartbeat_at = now() "
                            "WHERE job_id = ANY(%s) AND status = 'processing' AND worker_id = %s",
                            (ids, WORKER_ID),
                        )
                    conn.commit()
        except Exception as e:
            logger.debug("[心跳] 续约失败: %s", e)
        time.sleep(_HEARTBEAT_INTERVAL_S)


def _update_book_status(book_id: str, status: str):
    """更新 books.book_status。"""
    with _get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "UPDATE public.books SET book_status = %s, updated_at = now() WHERE book_id = %s",
                (status, str(book_id)),
            )
        conn.commit()


def _finalize_project_flag(book_record: dict, result, book_name: str, project_flag: str):
    """任务成功后，将 PROJECT_FLAG 写入 books.status（防止重复处理）。

    用单条 UPDATE 在数据库内原子完成“判断是否已存在 + 追加”（逗号分隔标志集合），
    与 pipeline.db.append_book_status_flag_atomic 语义一致，避免读出-追加-写回的并发丢更新。
    """
    flag = str(project_flag or "").strip()
    if not flag:
        logger.warning("[完成] PROJECT_FLAG 为空，跳过 books.status 更新: %s", book_name)
        return

    try:
        from psycopg.rows import dict_row
        book_id = str(book_record["book_id"])
        with _get_conn() as conn:
            with conn.cursor(row_factory=dict_row) as cur:
                cur.execute(
                    """UPDATE public.books
                          SET status = CASE WHEN status IS NULL OR btrim(status) = ''
                                            THEN %s ELSE status || ',' || %s END,
                              updated_at = now()
                        WHERE book_id = %s
                          AND (status IS NULL OR btrim(status) = ''
                               OR position(',' || %s || ',' in ',' || status || ',') = 0)
                      RETURNING status""",
                    (flag, flag, book_id, flag),
                )
                row = cur.fetchone()
            conn.commit()

        if row:
            new_status = row.get("status") or ""
            book_record["status"] = new_status
            logger.info("[完成] 已写入 PROJECT_FLAG='%s' 到 books.status='%s': %s", flag, new_status, book_name)
        else:
            logger.info("[完成] books.status 已含 PROJECT_FLAG='%s'，跳过: %s", flag, book_name)
    except Exception as e:
        logger.error("[完成] 写入 PROJECT_FLAG 到 books.status 失败: %s: %s", book_name, e)


def _update_worker_stats(worker_type: str, success: bool, duration_seconds: int):
    """更新 Worker 业绩统计表。"""
    try:
        with _get_conn() as conn:
            with conn.cursor() as cur:
                _shared_upsert_worker_stats(cur, WORKER_ID, worker_type, success, duration_seconds)
            conn.commit()
    except Exception as e:
        logger.warning("更新 Worker 统计失败: %s", e)


# ═══════════════════════════════════════════════════════════
# 配置拉取（从 VPS 中继）— 凭证不落地 HF
# ═══════════════════════════════════════════════════════════

_cached_pipeline_config: dict | None = None
_cached_pipeline_config_ts: float = 0.0
_cached_test_config: dict | None = None
_config_lock = threading.Lock()

# 配置缓存 TTL（秒）：到期后自动重新拉取，确保 VPS 端配置变更能及时生效
_CONFIG_CACHE_TTL = 60.0


def _pipeline_config_snapshot_path(channel: str) -> str:
    """渠道配置快照文件路径（用于中继短时不可用时兜底）。"""
    key = hashlib.sha1(f"{VPS_RELAY_URL}|{channel}".encode("utf-8")).hexdigest()[:16]
    return os.path.join(tempfile.gettempdir(), f"pipeline_config_snapshot_{key}.json")


def _save_pipeline_config_snapshot(channel: str, config: dict) -> None:
    path = _pipeline_config_snapshot_path(channel)
    try:
        tmp = path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(config, f, ensure_ascii=False)
        os.replace(tmp, path)
    except Exception as e:  # noqa: BLE001
        logger.debug("[配置] 写入配置快照失败: %s", e)


def _load_pipeline_config_snapshot(channel: str) -> dict | None:
    """读取上次成功拉取的配置快照（优先内存缓存，其次磁盘）。"""
    with _config_lock:
        cached = _cached_pipeline_config
        if cached and cached.get("_channel") == channel:
            return dict(cached)
    path = _pipeline_config_snapshot_path(channel)
    try:
        with open(path, "r", encoding="utf-8") as f:
            data = json.load(f)
        if isinstance(data, dict) and data.get("_channel") == channel:
            return data
    except Exception:  # noqa: BLE001
        pass
    return None


def _fetch_pipeline_config(channel: str) -> dict:
    """从 VPS 中继拉取流水线配置。

    可靠性设计（中继重启 / 短时不可用时不再带着残缺默认配置开跑）：
      1. 单次请求失败按 PIPELINE_CONFIG_FETCH_ATTEMPTS 重试（退避 1s/2s）；
      2. 全部失败时回退到「上次成功配置快照」（标注 _config_stale / CONFIG_DEGRADED，可继续跑但禁做破坏性动作）；
      3. 连快照都没有时返回带 _config_degraded 标记的最小配置，调用方据此把任务回队重试而不是带着默认值执行。
    """
    global _cached_pipeline_config, _cached_pipeline_config_ts
    import time as _time
    with _config_lock:
        if (
            _cached_pipeline_config
            and _cached_pipeline_config.get("_channel") == channel
            and (_time.monotonic() - _cached_pipeline_config_ts) < _CONFIG_CACHE_TTL
        ):
            return dict(_cached_pipeline_config)

    if not VPS_RELAY_URL:
        return {
            "POSTGRES_DSN": POSTGRES_DSN,
            "OUTPUT_ROOT": OUTPUT_ROOT,
            "MUSIC_DIR": MUSIC_DIR,
            "YOUTUBE_CHANNEL_NAME": channel,
        }

    attempts = max(1, int(os.environ.get("PIPELINE_CONFIG_FETCH_ATTEMPTS", "3") or 3))
    backoff_s = max(0.0, float(os.environ.get("PIPELINE_CONFIG_FETCH_BACKOFF_S", "1.0") or 1.0))
    last_err: Exception | None = None
    for attempt in range(1, attempts + 1):
        try:
            resp = requests.get(
                f"{VPS_RELAY_URL}/api/pipeline-config",
                params={"channel": channel},
                timeout=10,
                headers=_relay_headers(),
            )
            resp.raise_for_status()
            config = resp.json()
            config["POSTGRES_DSN"] = POSTGRES_DSN
            config["OUTPUT_ROOT"] = OUTPUT_ROOT
            config["MUSIC_DIR"] = MUSIC_DIR
            config["_channel"] = channel
            config["_fetched_at"] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            with _config_lock:
                _cached_pipeline_config = config
                _cached_pipeline_config_ts = _time.monotonic()
            _save_pipeline_config_snapshot(channel, config)
            logger.info("[配置] 流水线配置拉取成功: channel=%s (第 %d 次尝试)", channel, attempt)
            return dict(config)
        except Exception as e:  # noqa: BLE001
            last_err = e
            if attempt < attempts:
                wait_s = backoff_s * attempt
                logger.warning(
                    "[配置] 流水线配置拉取失败(第 %d/%d 次)，%.1fs 后重试: %s",
                    attempt, attempts, wait_s, e,
                )
                if wait_s > 0:
                    _time.sleep(wait_s)

    logger.error("[配置] 流水线配置拉取失败（已重试 %d 次）: %s", attempts, last_err)
    snapshot = _load_pipeline_config_snapshot(channel)
    if snapshot:
        snapshot["_config_stale"] = True
        snapshot["CONFIG_DEGRADED"] = True
        logger.warning(
            "[配置] 使用上次成功配置快照继续执行（channel=%s, 快照时间=%s）；已标记 CONFIG_DEGRADED，禁止破坏性动作",
            channel, snapshot.get("_fetched_at", "unknown"),
        )
        return snapshot
    logger.error(
        "[配置] 无可用配置快照（channel=%s）：本次任务按基础设施瞬态失败回队重试，不使用残缺默认配置",
        channel,
    )
    return {
        "POSTGRES_DSN": POSTGRES_DSN,
        "OUTPUT_ROOT": OUTPUT_ROOT,
        "MUSIC_DIR": MUSIC_DIR,
        "YOUTUBE_CHANNEL_NAME": channel,
        "_channel": channel,
        "_config_degraded": True,
        "CONFIG_DEGRADED": True,
    }


def _fetch_test_config(channel: str = "") -> dict:
    """从 VPS 中继拉取测试配置。"""
    global _cached_test_config
    with _config_lock:
        if _cached_test_config and _cached_test_config.get("_channel") == channel:
            return _cached_test_config

    if not VPS_RELAY_URL:
        return {"POSTGRES_DSN": POSTGRES_DSN, "OUTPUT_ROOT": OUTPUT_ROOT, "MUSIC_DIR": MUSIC_DIR, "YOUTUBE_CHANNEL_NAME": channel}

    try:
        resp = requests.get(f"{VPS_RELAY_URL}/api/test-config", params={"channel": channel} if channel else {}, timeout=15, headers=_relay_headers())
        resp.raise_for_status()
        config = resp.json()
        config["POSTGRES_DSN"] = POSTGRES_DSN
        config["OUTPUT_ROOT"] = OUTPUT_ROOT
        config["MUSIC_DIR"] = MUSIC_DIR
        config["_channel"] = channel
        with _config_lock:
            _cached_test_config = config
        logger.info("[配置] 测试配置拉取成功")
        return config
    except Exception as e:
        logger.error("[配置] 测试配置拉取失败: %s", e)
        return {"POSTGRES_DSN": POSTGRES_DSN, "OUTPUT_ROOT": OUTPUT_ROOT, "MUSIC_DIR": MUSIC_DIR, "YOUTUBE_CHANNEL_NAME": channel}


# ═══════════════════════════════════════════════════════════
# 回调 VPS（共享）
# ═══════════════════════════════════════════════════════════

def _notify_vps(job_id: int, status: str, result: dict, error_message: str, duration_seconds: int):
    """回调通知 VPS。"""
    if not VPS_RELAY_URL:
        return
    try:
        requests.post(
            f"{VPS_RELAY_URL}/api/callback",
            json={"job_id": job_id, "status": status, "worker_id": WORKER_ID,
                  "result": result, "error_message": error_message, "duration_seconds": duration_seconds},
            timeout=15,
            headers=_relay_headers(),
        )
    except Exception as e:
        logger.warning("[回调] 通知 VPS 失败: %s", e)


# ═══════════════════════════════════════════════════════════
# 中间文件清理
# ═══════════════════════════════════════════════════════════

def _cleanup_book_dir(book_dir: str):
    if not book_dir or not os.path.isdir(book_dir):
        return
    try:
        shutil.rmtree(book_dir, ignore_errors=True)
        logger.info("[清理] 已删除目录: %s", book_dir)
    except Exception as e:
        logger.warning("[清理] 删除失败: %s", e)


def _ensure_pipeline_importable():
    """确保 pipeline 包可导入。"""
    app_dir = os.path.dirname(os.path.abspath(__file__))
    for candidate in [app_dir, "/app"]:
        pipeline_path = os.path.join(candidate, "pipeline")
        if os.path.isdir(pipeline_path):
            if candidate not in sys.path:
                sys.path.insert(0, candidate)
            return
    logger.error("未找到 pipeline 包目录")


# ═══════════════════════════════════════════════════════════
# BGM 音乐池自动下载 — 启动时从 HF Datasets 下载 zip 到 /data/music
# ═══════════════════════════════════════════════════════════

_bgm_sync_status = {"running": False, "total": 0, "done": 0, "current": "", "error": ""}


def _count_local_music() -> int:
    """统计 MUSIC_DIR 中已有的音频文件数量。"""
    if not os.path.isdir(MUSIC_DIR):
        return 0
    count = 0
    for name in os.listdir(MUSIC_DIR):
        if name.lower().endswith(_BGM_EXTENSIONS):
            count += 1
    return count


def _sync_bgm_music():
    """从 HF Datasets 下载 BGM 音乐 zip 包并解压到本地 MUSIC_DIR。

    HF Space 重启后 /data/music 可能丢失（非持久目录），启动时自动检测：
    若本地已有音频文件则跳过，否则从 MUSIC_ZIP_URL 下载 zip 并解压。
    不依赖 VPS 中继，直接从 Hugging Face Datasets 拉取。
    """
    global _bgm_sync_status
    _bgm_sync_status = {"running": True, "total": 1, "done": 0, "current": "检查本地音乐池", "error": ""}

    try:
        os.makedirs(MUSIC_DIR, exist_ok=True)

        # 1. 检查本地是否已有音频文件
        existing = _count_local_music()
        if existing > 0:
            _bgm_sync_status["done"] = 1
            _bgm_sync_status["current"] = ""
            logger.info("[BGM下载] 本地已有 %d 个音频文件，跳过下载", existing)
            return

        # 2. 下载 zip 到临时文件
        _bgm_sync_status["current"] = "正在下载 BGM 音乐包"
        logger.info("[BGM下载] 本地音乐池为空，开始下载: %s", MUSIC_ZIP_URL)

        tmp_zip = tempfile.NamedTemporaryFile(suffix=".zip", delete=False)
        tmp_zip_path = tmp_zip.name
        tmp_zip.close()

        try:
            resp = requests.get(MUSIC_ZIP_URL, timeout=300, stream=True)
            resp.raise_for_status()

            # 尝试从 Content-Length 获取总大小
            total_size = int(resp.headers.get("Content-Length", 0))
            downloaded = 0
            with open(tmp_zip_path, "wb") as f:
                for chunk in resp.iter_content(chunk_size=1024 * 1024):
                    f.write(chunk)
                    downloaded += len(chunk)
                    if total_size > 0:
                        pct = downloaded * 100 // total_size
                        _bgm_sync_status["current"] = f"下载中 {pct}% ({downloaded // (1024*1024)}MB)"
                    else:
                        _bgm_sync_status["current"] = f"下载中 ({downloaded // (1024*1024)}MB)"

            logger.info("[BGM下载] zip 下载完成 (%.1f MB)", downloaded / (1024 * 1024))

            # 3. 解压到 MUSIC_DIR
            _bgm_sync_status["current"] = "正在解压音乐包"
            with zipfile.ZipFile(tmp_zip_path) as zf:
                zf.extractall(MUSIC_DIR)

            new_count = _count_local_music()
            _bgm_sync_status["done"] = 1
            _bgm_sync_status["current"] = ""
            logger.info("[BGM下载] 解压完成！本地共 %d 个音频文件", new_count)

        finally:
            # 清理临时 zip 文件
            if os.path.exists(tmp_zip_path):
                os.remove(tmp_zip_path)

    except Exception as e:
        _bgm_sync_status["error"] = str(e)
        logger.error("[BGM下载] 异常: %s", e)
    finally:
        _bgm_sync_status["running"] = False


# ═══════════════════════════════════════════════════════════
# ═══════════════════════════════════════════════════════════
#  流水线任务处理（队列认领模式）
# ═══════════════════════════════════════════════════════════
# ═══════════════════════════════════════════════════════════

def _serialize_failed_split_parts(result) -> list[dict]:
    failed_parts = []
    for item in (getattr(result, "part_results", None) or []):
        if not isinstance(item, dict):
            continue
        status = str(item.get("status") or "").strip().lower()
        if status == "completed":
            continue
        failed_parts.append(
            {
                "part_index": item.get("part_index"),
                "status": item.get("status") or "",
                "last_stage": item.get("last_stage") or "",
                "error": str(item.get("error") or "")[:800],
                "youtube_url": item.get("youtube_url") or "",
                "video_id": item.get("video_id") or "",
            }
        )
    return failed_parts


def _upload_size_mb(size_bytes: int) -> float:
    try:
        return round(float(size_bytes or 0) / (1024 * 1024), 2)
    except (TypeError, ValueError):
        return 0.0


def _serialize_split_upload_sizes(result) -> list[dict]:
    """输出每个分片的视频文件大小明细（字节 + MB），便于核对上传流量。"""
    items = []
    for item in (getattr(result, "part_results", None) or []):
        if not isinstance(item, dict):
            continue
        try:
            size_bytes = int(item.get("video_size_bytes") or 0)
        except (TypeError, ValueError):
            size_bytes = 0
        items.append(
            {
                "part_index": item.get("part_index"),
                "status": item.get("status") or "",
                "video_size_bytes": size_bytes,
                "video_size_mb": _upload_size_mb(size_bytes),
                "youtube_url": item.get("youtube_url") or "",
            }
        )
    return items


def _build_pipeline_failure_result(result, book_id: str, book_name: str, duration: int) -> dict:
    part_count = int(getattr(result, "part_count", 1) or 1)
    completed_part_count = int(getattr(result, "completed_part_count", 0) or 0)
    is_split = bool(getattr(result, "split_mode", False)) or part_count > 1
    upload_total_bytes = int(getattr(result, "upload_total_bytes", 0) or 0)
    return {
        "book_id": book_id,
        "book_name": book_name,
        "success": False,
        "error": str(getattr(result, "error", "") or ""),
        "duration_seconds": duration,
        "pending_resume": bool(getattr(result, "pending_resume", False)),
        "deferred": bool(getattr(result, "deferred", False)),
        "deferred_reason": str(getattr(result, "deferred_reason", "") or ""),
        "deferred_part_index": int(getattr(result, "deferred_part_index", 0) or 0),
        "part_count": part_count,
        "completed_part_count": completed_part_count,
        "upload_total_bytes": upload_total_bytes,
        "upload_total_mb": _upload_size_mb(upload_total_bytes),
        "part_upload_sizes": _serialize_split_upload_sizes(result) if is_split else [],
        "youtube_url": getattr(result, "youtube_url", "") or "",
        "audio_ready": bool(getattr(result, "audio_ready", False)),
        "video_ready": bool(getattr(result, "video_ready", False)),
        "upload_ready": bool(getattr(result, "upload_ready", False)),
        "failed_parts": _serialize_failed_split_parts(result) if is_split else [],
        "state_path": getattr(result, "state_path", "") or "",
    }


def _pipeline_process_one_job(job: dict) -> tuple[str, dict, str]:
    """处理一个流水线任务，返回 (status, result, error_message)。"""
    global _pipeline_current_progress

    job_id = job["job_id"]
    book_id = str(job["book_id"])
    channel = job.get("channel_name") or ""

    # 1. 读取书籍记录
    _pipeline_current_progress = f"读取书籍 {book_id}"
    book_record = _fetch_book_record(book_id)
    if not book_record:
        return "failed", {"book_id": book_id, "success": False, "error": f"书籍 {book_id} 不存在"}, f"书籍 {book_id} 不存在"

    book_name = book_record.get("book_name") or f"book_{book_id}"
    _pipeline_current_progress = f"处理: {book_name}"

    # 2. 拉取配置
    _pipeline_current_progress = f"拉取配置: {book_name}"
    config = _fetch_pipeline_config(channel)
    if config.get("_config_degraded"):
        err = "流水线配置拉取失败且无本地快照（基础设施暂不可用），任务回队等待重试"
        logger.error("[配置] %s job=%s channel=%s", err, job_id, channel)
        return "requeued", {
            "book_id": book_id, "book_name": book_name, "success": False,
            "error": err, "infra": True,
        }, err
    config["YOUTUBE_CHANNEL_NAME"] = channel
    # PROJECT_FLAG：使用 VPS 中继下发的频道配置值，为空时回退为频道名（与本机 pipeline 一致）
    config.setdefault("PROJECT_FLAG", channel)
    config["OUTPUT_ROOT"] = OUTPUT_ROOT
    config["MUSIC_DIR"] = MUSIC_DIR
    config["PIPELINE_TASK_ID"] = f"hf_job_{job_id}"
    config["QUIET_RUNTIME_OUTPUT"] = False
    config.setdefault("ONLY_TG_CACHED_BOOKS", True)
    config.setdefault("ENABLE_TG_AUDIO_CACHE", True)
    config.setdefault("ENABLE_HF_AUDIO_CACHE", True)

    # 合并定时任务的自定义配置覆盖（来自 hf_jobs.params）
    job_params = job.get("params")
    if job_params:
        if isinstance(job_params, str):
            try:
                job_params = json.loads(job_params)
            except (json.JSONDecodeError, TypeError):
                job_params = None
        if isinstance(job_params, dict):
            logger.info("[Job %s] 应用定时任务配置覆盖: %s", job_id, list(job_params.keys()))
            config.update(job_params)

    # 3. 应用配置并导入 pipeline
    _pipeline_current_progress = f"初始化 pipeline: {book_name}"
    try:
        _ensure_pipeline_importable()
        from pipeline.config import apply_runtime_config, validate_runtime_config
        apply_runtime_config(config)
        try:
            validate_runtime_config()
        except ValueError as ve:
            err = f"流水线配置校验失败（配置不完整，任务未开始执行）: {ve}"
            logger.error(err)
            return "failed", {"book_id": book_id, "book_name": book_name, "success": False, "error": err}, err
    except Exception as e:
        err = f"pipeline 初始化失败: {e}\n{traceback.format_exc()}"
        logger.error(err)
        return "failed", {}, err

    # 4. 调用 process_book
    _pipeline_current_progress = f"执行流水线: {book_name}"
    start_time = time.time()
    try:
        from pipeline.pipeline import process_book
        result = process_book(book_record, run_started_at=datetime.now())
        duration = int(time.time() - start_time)

        # 获取 PROJECT_FLAG（用于写入 books.status 防重复处理）
        project_flag = str(config.get("PROJECT_FLAG", "") or "").strip()
        youtube_url = getattr(result, "youtube_url", "") or ""
        pending_resume = bool(getattr(result, "pending_resume", False))
        task_success = bool(getattr(result, "success", False)) and not pending_resume

        if task_success:
            # 仅在整本书所有必需阶段（含全部分片上传与播放列表）真正完成后才写 PROJECT_FLAG
            _finalize_project_flag(book_record, result, book_name, project_flag)
            # 注意：不修改 book_status，它只反映 TG 章节状态，与 YouTube 上传无关
            upload_total_bytes = int(getattr(result, "upload_total_bytes", 0) or 0)
            result_dict = {
                "success": True,
                "pending_resume": False,
                "youtube_url": youtube_url,
                "book_name": book_name,
                "book_id": book_id,
                "video_path": getattr(result, "video_path", ""),
                "publish_at": getattr(result, "youtube_publish_at", ""),
                "schedule_reason": getattr(result, "youtube_schedule_reason", ""),
                "part_count": int(getattr(result, "part_count", 1) or 1),
                "completed_part_count": int(getattr(result, "completed_part_count", 0) or 0),
                "upload_total_bytes": upload_total_bytes,
                "upload_total_mb": _upload_size_mb(upload_total_bytes),
                "part_upload_sizes": _serialize_split_upload_sizes(result),
                "duration_seconds": duration,
            }
            _pipeline_current_progress = f"完成: {book_name} → {youtube_url}"
            return "done", result_dict, ""

        # 任务未全部完成：绝不写 PROJECT_FLAG，并返回分片进度与具体失败原因（成功上传的分片保留，续跑时跳过）
        error_message = str(getattr(result, "error", "") or "").strip() or "任务尚未全部完成"
        failure_result = _build_pipeline_failure_result(result, book_id, book_name, duration)
        if youtube_url:
            _pipeline_current_progress = f"部分完成/待续跑: {book_name} → 已完成分片 {failure_result['completed_part_count']}/{failure_result['part_count']}"
        logger.error(
            "[流水线] 任务未全部完成 job=%s book=%s 分片=%s/%s pending_resume=%s error=%s",
            job_id,
            book_name,
            failure_result["completed_part_count"],
            failure_result["part_count"],
            failure_result["pending_resume"],
            error_message[:1000],
        )
        # 注意：不修改 book_status，它只反映 TG 章节状态，与 YouTube 上传无关
        return "failed", failure_result, error_message

    except Exception as e:
        duration = int(time.time() - start_time)
        err = f"process_book 异常: {e}\n{traceback.format_exc()}"
        logger.error(err)
        # 注意：不修改 book_status，它只反映 TG 章节状态，与 YouTube 上传无关
        return "failed", {
            "book_id": book_id,
            "book_name": book_name,
            "success": False,
            "error": err[:4000],
            "duration_seconds": duration,
        }, err


def _pipeline_process_job_wrapper(job: dict):
    """在线程中处理流水线任务，管理槽位 + 清理 + 回调。"""
    global _pipeline_current_job, _pipeline_current_progress
    job_id = job["job_id"]
    book_id = str(job.get("book_id", ""))
    book_name = ""

    start_time = time.time()
    status = "failed"
    result: dict = {}
    error_message = ""

    log_tail: deque = deque(maxlen=_LOG_TAIL_MAX)
    _log_tail_local.buf = log_tail

    book_record = None
    with _lock:
        _active_job_ids.add(job_id)
    try:
        book_record = _fetch_book_record(book_id)
        book_name = book_record.get("book_name", "") if book_record else ""
        result["book_name"] = book_name
    except Exception:
        pass

    book_dir = None
    try:
        status, result, error_message = _pipeline_process_one_job(job)
        if book_record:
            from pipeline.runtime import sanitize_filename
            safe_name = sanitize_filename(book_name or f"book_{book_id}")
            safe_cat = sanitize_filename(book_record.get("category", "未分类"))
            book_dir = os.path.join(OUTPUT_ROOT, safe_cat, f"{safe_name}_{book_id}")
    except Exception as e:
        error_message = f"任务处理异常: {e}\n{traceback.format_exc()}"
        logger.error(error_message)
        status = "failed"
    finally:
        _log_tail_local.buf = None
        duration = int(time.time() - start_time)
        if log_tail and isinstance(result, dict):
            result["log_tail"] = list(log_tail)[-_LOG_TAIL_RESULT_LINES:]
        result["duration_seconds"] = duration
        if status != "done":
            result.setdefault("book_id", book_id)
            result.setdefault("success", False)
            if error_message:
                result.setdefault("error", error_message[:4000])

        if status == "requeued":
            # 基础设施瞬态失败（配置拉取失败且无快照）：回队重试，不进业绩统计、不回调中继
            try:
                final_status = _requeue_job(job_id, result, error_message)
                logger.warning(
                    "[完成] 任务因基础设施瞬态失败回队: job=%s 新状态=%s（retry_count+1，上限见 JOB_MAX_RETRIES）",
                    job_id, final_status or "栅栏丢弃",
                )
            except Exception as e:
                logger.error("回队写库失败（将由中继心跳超时兜底）: %s", e)
        else:
            try:
                written = _record_result(job_id, status, result, error_message)
                if not written:
                    logger.warning("[完成] 结果被栅栏丢弃（任务已不归属本 Worker 或状态已变更）: job=%s status=%s", job_id, status)
            except Exception as e:
                logger.error("写回结果失败: %s", e)

            # 回调中继：中继侧同样带栅栏写库（仅作 DB 写失败时的兜底）+ 更新 Worker 统计 + PROJECT_FLAG 安全网
            _notify_vps(job_id, status, result, error_message, duration)
            _update_worker_stats("pipeline", status == "done", duration)

        if book_dir:
            _cleanup_book_dir(book_dir)

        global _pipeline_slots_in_use
        with _lock:
            _pipeline_slots_in_use -= 1
            _pipeline_current_job = None
            _pipeline_current_progress = ""
            _active_job_ids.discard(job_id)

        logger.info("[流水线完成] job=%s book=%s status=%s duration=%ds", job_id, book_name, status, duration)


# ── 批量处理 ──

_batch_stop = threading.Event()
_batch_running = False
_batch_stats = {"total": 0, "current": ""}


def _batch_loop():
    """连续认领并处理多个流水线任务，直到没有 pending 或被停止。

    槽位采用“临界区内检查 + 预占”的方式，避免与 /process 并发时超额执行。
    """
    logger.info("[批量] 开始批量处理")
    try:
        while not _batch_stop.is_set():
            with _lock:
                if _slots_full(_slots_limit, _total_slots_in_use_locked()):
                    reserved = False
                else:
                    _pipeline_slots_in_use += 1
                    reserved = True
            if not reserved:
                time.sleep(2)
                continue

            job = None
            try:
                job = _claim_next_pipeline_job()
            except Exception as e:
                logger.error("[批量] 认领任务异常: %s", e)
            if not job:
                with _lock:
                    _pipeline_slots_in_use -= 1
                logger.info("[批量] 没有待处理任务，批量处理结束")
                break

            _batch_stats["total"] += 1
            _batch_stats["current"] = f"job={job['job_id']} book={job.get('book_id', '')}"

            with _lock:
                _pipeline_current_job = job
                _active_job_ids.add(job["job_id"])

            t = threading.Thread(target=_pipeline_process_job_wrapper, args=(job,), daemon=True)
            t.start()

            while not _batch_stop.is_set():
                with _lock:
                    if not _slots_full(_slots_limit, _total_slots_in_use_locked()):
                        break
                time.sleep(1)
    finally:
        with _lock:
            _batch_running = False
        _batch_stop.clear()
        logger.info("[批量] 批量处理已结束")


# ═══════════════════════════════════════════════════════════
# ═══════════════════════════════════════════════════════════
#  测试任务处理（同步执行模式）
# ═══════════════════════════════════════════════════════════
# ═══════════════════════════════════════════════════════════

def _execute_test(job_type: str, params: dict, config: dict) -> dict:
    """执行一个测试任务。"""
    global _test_current_progress
    _test_current_progress = f"执行测试: {job_type}"

    from runner import run_test
    result = run_test(job_type, params, config)

    if result.get("success"):
        _test_current_progress = f"完成: {job_type}"
    else:
        _test_current_progress = f"失败: {job_type}"
    return result


# ═══════════════════════════════════════════════════════════
# API 端点 — 健康检查 & 状态
# ═══════════════════════════════════════════════════════════

@app.route("/health", methods=["GET"])
def health():
    """健康检查（VPS 调度器 + 后端转发层共用）。"""
    with _lock:
        total_in_use = _total_slots_in_use_locked()
        free, total = _report_slots(_slots_limit, total_in_use)
        p_in_use = _pipeline_slots_in_use
        t_in_use = _test_slots_in_use
        full = _slots_full(_slots_limit, total_in_use)
    return jsonify({
        "ok": True,
        "worker_id": WORKER_ID,
        # 统一槽位池（流水线 + 测试共享；total_slots=0 表示不限制）
        "free_slots": free,
        "total_slots": total,
        "in_use_slots": total_in_use,
        "pipeline_in_use_slots": p_in_use,
        "test_in_use_slots": t_in_use,
        "batch_running": _batch_running,
        # 兼容旧字段：测试与流水线共享同一槽位池
        "test_free_slots": free,
        "test_total_slots": total,
        "busy": full,
        "test_busy": full,
    })


@app.route("/status", methods=["GET"])
def status():
    """详细状态。"""
    with _lock:
        total_in_use = _total_slots_in_use_locked()
        free, total = _report_slots(_slots_limit, total_in_use)
        p_in_use = _pipeline_slots_in_use
        t_in_use = _test_slots_in_use
    return jsonify({
        "ok": True,
        "worker_id": WORKER_ID,
        "vps_relay_url": VPS_RELAY_URL,
        # 流水线（槽位为共享池，free/total 反映统一可用容量）
        "pipeline": {
            "free_slots": free,
            "total_slots": total,
            "in_use_slots": total_in_use,
            "pipeline_in_use_slots": p_in_use,
            "current_job": _pipeline_current_job,
            "current_progress": _pipeline_current_progress,
            "batch_running": _batch_running,
            "batch_stats": dict(_batch_stats),
        },
        # 测试（与流水线共享同一槽位池）
        "test": {
            "free_slots": free,
            "total_slots": total,
            "in_use_slots": total_in_use,
            "test_in_use_slots": t_in_use,
            "current_job": _test_current_job,
            "current_progress": _test_current_progress,
        },
    })


# ═══════════════════════════════════════════════════════════
# API 端点 — 流水线（VPS 调度器调用）
# ═══════════════════════════════════════════════════════════

@app.route("/process", methods=["POST"])
def process():
    """触发认领并处理一个流水线任务（VPS 调度器调用）。"""
    global _pipeline_slots_in_use, _pipeline_current_job
    with _lock:
        if _slots_full(_slots_limit, _total_slots_in_use_locked()):
            return jsonify({"ok": False, "error": "槽位已满（流水线/测试共享）"}), 409
        _pipeline_slots_in_use += 1

    try:
        job = _claim_next_pipeline_job()
    except Exception as e:
        with _lock:
            _pipeline_slots_in_use -= 1
        logger.error("[触发] 认领任务失败: %s", e)
        return jsonify({"ok": False, "error": f"认领任务失败: {e}"}), 500

    if not job:
        with _lock:
            _pipeline_slots_in_use -= 1
        return jsonify({"ok": False, "error": "没有待处理任务"}), 404

    with _lock:
        _pipeline_current_job = job
        _active_job_ids.add(job["job_id"])

    t = threading.Thread(target=_pipeline_process_job_wrapper, args=(job,), daemon=True)
    t.start()
    return jsonify({"ok": True, "job_id": job["job_id"], "book_id": job.get("book_id", "")})


@app.route("/process-batch", methods=["POST"])
def process_batch():
    """启动批量处理（连续认领多个流水线任务）。"""
    global _batch_stats
    with _lock:
        if _batch_running:
            return jsonify({"ok": False, "error": "批量处理已在运行"})
        _batch_running = True
    _batch_stop.clear()
    _batch_stats = {"total": 0, "current": ""}
    t = threading.Thread(target=_batch_loop, daemon=True)
    t.start()
    return jsonify({"ok": True, "message": "批量处理已启动"})


@app.route("/batch-status", methods=["GET"])
def batch_status():
    return jsonify({"running": _batch_running, "stats": dict(_batch_stats),
                    "current_progress": _pipeline_current_progress})


@app.route("/batch-stop", methods=["POST"])
def batch_stop():
    _batch_stop.set()
    return jsonify({"ok": True, "message": "停止请求已发送"})


# ═══════════════════════════════════════════════════════════
# API 端点 — 测试（后端转发层调用，同步执行）
# ═══════════════════════════════════════════════════════════

@app.route("/run-sync", methods=["POST"])
def run_sync():
    """同步执行测试（后端转发层直接传参，不经队列）。

    请求体: {job_type: "test_ai", params: {...}, channel: "..."}
    返回: 测试结果（含日志）
    """
    global _test_slots_in_use, _test_current_job, _test_current_progress

    data = request.get_json(silent=True) or {}
    job_type = data.get("job_type", "")
    params = data.get("params", {})
    channel = data.get("channel", "")

    if job_type not in TEST_JOB_TYPES:
        return jsonify({"ok": False, "error": f"未知的测试类型: {job_type}"}), 400

    with _lock:
        if _slots_full(_slots_limit, _total_slots_in_use_locked()):
            return jsonify({"ok": False, "error": "槽位已满（流水线/测试共享），请稍后重试"}), 409
        _test_slots_in_use += 1
        _test_current_job = {"job_type": job_type, "channel_name": channel}
        _test_current_progress = f"同步执行: {job_type}"

    try:
        config = _fetch_test_config(channel)
        config["YOUTUBE_CHANNEL_NAME"] = channel or config.get("YOUTUBE_CHANNEL_NAME", "")

        from runner import run_test
        result = run_test(job_type, params, config)

        with _lock:
            _test_slots_in_use -= 1
            _test_current_job = None
            _test_current_progress = ""

        return jsonify({"ok": True, "result": result})
    except Exception as e:
        with _lock:
            _test_slots_in_use -= 1
            _test_current_job = None
            _test_current_progress = ""
        logger.error("同步测试异常: %s", e)
        return jsonify({"ok": False, "error": str(e), "traceback": traceback.format_exc()}), 500


# ═══════════════════════════════════════════════════════════
# API 端点 — 通用
# ═══════════════════════════════════════════════════════════

@app.route("/redeploy", methods=["POST"])
def redeploy():
    """触发重新部署：让容器退出，HF Space 自动重启后 start.sh 会拉取最新代码。

    原理：os._exit(1) → 容器退出 → HF Space 自动重启 → start.sh 从 GitHub 拉取最新代码 → 启动应用。
    无需 HF_TOKEN，无需调用 HF API。
    """
    logger.info("[重新部署] 容器即将退出，HF Space 将自动重启并拉取最新代码")

    def _delayed_exit():
        time.sleep(1)
        os._exit(1)

    threading.Thread(target=_delayed_exit, daemon=True).start()
    return jsonify({"ok": True, "message": "容器即将退出，HF Space 将自动重启并拉取最新代码"})


@app.route("/refresh-config", methods=["POST"])
def refresh_config():
    """从 VPS 拉取最新配置。"""
    global _cached_pipeline_config, _cached_test_config
    with _config_lock:
        _cached_pipeline_config = None
        _cached_test_config = None
    channel = request.args.get("channel", "")
    config = _fetch_test_config(channel)
    return jsonify({"ok": True, "config_keys": list(config.keys())})


@app.route("/test-relay", methods=["GET"])
def test_relay():
    """测试 VPS 中继连通性。"""
    if not VPS_RELAY_URL:
        return jsonify({"ok": False, "error": "VPS_RELAY_URL 未配置"})
    try:
        resp = requests.get(f"{VPS_RELAY_URL}/api/status", timeout=10, headers=_relay_headers())
        return jsonify({"ok": True, "vps_status": resp.status_code, "vps_reachable": True})
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)})


# ═══════════════════════════════════════════════════════════
# 状态面板
# ═══════════════════════════════════════════════════════════

_PANEL_HTML = """<!DOCTYPE html><html lang="zh"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>统一 Worker</title>
<style>
*{margin:0;padding:0;box-sizing:border-box}
body{font-family:-apple-system,BlinkMacSystemFont,sans-serif;background:#0f1117;color:#e0e0e0;padding:20px}
h1{color:#7c83fd;margin-bottom:16px}
.grid{display:grid;grid-template-columns:1fr 1fr;gap:16px;margin-bottom:16px}
.card{background:#1a1d29;border-radius:8px;padding:16px;margin-bottom:16px;border:1px solid #2a2d39}
.card h3{font-size:13px;margin-bottom:8px;text-transform:uppercase;letter-spacing:1px}
.card.pipeline h3{color:#8b8dff}.card.test h3{color:#fbbf24}
.info{font-size:14px;line-height:1.8}
.info .key{color:#8b8dff}.info .val{color:#4ade80}
.progress{background:#0f3460;padding:8px;border-radius:4px;color:#fbbf24;font-size:13px;margin:8px 0}
button{background:#533483;color:#fff;border:none;padding:8px 16px;border-radius:4px;cursor:pointer;margin:4px 4px 4px 0}
button:hover{background:#6b46a3}button.danger{background:#dc2626}button.success{background:#16a34a}
.badge{display:inline-block;padding:2px 8px;border-radius:3px;font-size:11px}
.badge.idle{background:#22c55e}.badge.busy{background:#f59e0b}
</style></head><body>
<h1>🔧 统一 Worker</h1>

<div class="card">
  <h3 style="color:#8b8dff">Worker 信息</h3>
  <div class="info" id="worker-info"></div>
</div>

<div class="grid">
  <div class="card pipeline">
    <h3>🚀 流水线槽位</h3>
    <div class="info" id="pipeline-info"></div>
    <div class="progress" id="pipeline-progress">空闲</div>
    <div>
      <button class="success" onclick="batch()">启动批量处理</button>
      <button class="danger" onclick="stopBatch()">停止批量</button>
    </div>
    <div class="info" id="batch-stats" style="margin-top:8px"></div>
  </div>

  <div class="card test">
    <h3>🧪 测试槽位</h3>
    <div class="info" id="test-info"></div>
    <div class="progress" id="test-progress">空闲</div>
  </div>
</div>

<div class="card">
  <h3 style="color:#8b8dff">操作</h3>
  <button onclick="refresh()">刷新配置</button>
  <button onclick="testRelay()">测试VPS中继</button>
  <button onclick="syncBgm()">同步BGM音乐</button>
  <button class="danger" onclick="redeploy()">🔄 重新部署</button>
  <span id="batch-info" style="margin-left:12px"></span>
  <span id="bgm-info" style="margin-left:12px"></span>
</div>

<script>
async function load(){
  try{
    const r=await fetch('/status');const d=await r.json();
    document.getElementById('worker-info').innerHTML=`
      <span class="key">Worker ID:</span> <span class="val">${d.worker_id}</span><br>
      <span class="key">VPS 中继:</span> <span class="val">${d.vps_relay_url||'未配置'}</span>`;
    const p=d.pipeline||{};
    const pUnl=p.total_slots===0;
    document.getElementById('pipeline-info').innerHTML=`
      <span class="key">共享槽位:</span> <span class="val">${pUnl ? '∞ 不限制（运行中 '+(p.in_use_slots||0)+'）' : `${p.free_slots}/${p.total_slots}`}</span>
      <span class="badge ${(pUnl||p.free_slots>0)?'idle':'busy'}">${(pUnl||p.free_slots>0)?'空闲':'忙'}</span>`;
    document.getElementById('pipeline-progress').textContent=p.current_progress||'空闲';
    if(p.current_job) document.getElementById('pipeline-progress').textContent+=' (job='+p.current_job.job_id+')';
    const bs=p.batch_stats||{};
    document.getElementById('batch-stats').innerHTML=`<span class="key">批量总数:</span> ${bs.total||0} | <span class="key">当前:</span> ${bs.current||'无'}`;
    document.getElementById('batch-info').textContent=p.batch_running?'● 批量运行中':'';
    const t=d.test||{};
    const tUnl=t.total_slots===0;
    document.getElementById('test-info').innerHTML=`
      <span class="key">共享槽位:</span> <span class="val">${tUnl ? '∞ 不限制（运行中 '+(t.in_use_slots||0)+'）' : `${t.free_slots}/${t.total_slots}`}</span>
      <span class="badge ${(tUnl||t.free_slots>0)?'idle':'busy'}">${(tUnl||t.free_slots>0)?'空闲':'忙'}</span>`;
    document.getElementById('test-progress').textContent=t.current_progress||'空闲';
  }catch(e){console.error(e)}
}
async function batch(){await fetch('/process-batch',{method:'POST'});load();}
async function stopBatch(){await fetch('/batch-stop',{method:'POST'});load();}
async function refresh(){const r=await fetch('/refresh-config',{method:'POST'});const d=await r.json();alert(d.ok?'配置已刷新':'刷新失败');load();}
async function testRelay(){const r=await fetch('/test-relay');const d=await r.json();alert(d.ok?'VPS中继可达':'失败: '+d.error);}
async function syncBgm(){const r=await fetch('/sync-bgm',{method:'POST'});const d=await r.json();alert(d.ok?'BGM下载已启动':'失败: '+d.error);}
async function redeploy(){if(!confirm('确认重新部署？容器将退出并自动重启，启动时从 GitHub 拉取最新代码。'))return;const r=await fetch('/redeploy',{method:'POST'});const d=await r.json();if(d.ok){alert('✅ '+d.message+'\\n\\n页面将在几秒后断开，重启后自动恢复。');}else{alert('❌ 重新部署失败: '+(d.error||'未知错误'));}}
async function loadBgm(){try{const r=await fetch('/bgm-status');const d=await r.json();const s=d.sync_status||{};let txt=`🎵 BGM: ${d.music_count}首`;if(s.running){txt+=` | 下载中 ${s.done}/${s.total} ${s.current||''}`;}else if(s.error){txt+=` | ❌${s.error}`;}document.getElementById('bgm-info').textContent=txt;}catch(e){}}
load();loadBgm();setInterval(load,3000);setInterval(loadBgm,5000);
</script></body></html>"""


@app.route("/sync-bgm", methods=["POST"])
def sync_bgm():
    """手动触发 BGM 音乐同步。"""
    if _bgm_sync_status["running"]:
        return jsonify({"ok": False, "error": "BGM 同步已在运行中"})
    t = threading.Thread(target=_sync_bgm_music, daemon=True)
    t.start()
    return jsonify({"ok": True, "message": "BGM 同步已启动"})


@app.route("/bgm-status", methods=["GET"])
def bgm_status():
    """查询 BGM 下载状态 + 本地音乐文件数。"""
    music_count = _count_local_music()
    return jsonify({
        "sync_status": _bgm_sync_status,
        "music_count": music_count,
        "music_dir": MUSIC_DIR,
    })


_WORKER_LOGIN_HTML = """<!DOCTYPE html><html><head><meta charset="utf-8">
<title>统一 Worker - 登录</title>
<style>body{font-family:sans-serif;max-width:400px;margin:80px auto;background:#1a1a2e;color:#eee}
.box{background:#16213e;padding:30px;border-radius:8px}
input{width:100%;padding:10px;margin:8px 0;box-sizing:border-box;background:#0f3460;color:#eee;border:1px solid #533483;border-radius:4px}
button{width:100%;padding:10px;background:#533483;color:#fff;border:none;border-radius:4px;cursor:pointer}
</style></head><body><div class="box">
<h2>🔐 统一 Worker</h2>
<p style="font-size:12px;color:#888;margin-bottom:8px">输入 RELAY_API_KEY</p>
<form method="post"><input type="password" name="password" placeholder="密钥" autofocus>
<button type="submit">登录</button></form></div></body></html>"""


@app.route("/login", methods=["GET", "POST"])
def login():
    """Worker 面板登录（密码 = RELAY_API_KEY）。"""
    if not RELAY_API_KEY:
        return Response("RELAY_API_KEY 未配置，面板已禁用。", status=403, content_type="text/plain; charset=utf-8")
    if request.method == "POST":
        pwd = request.form.get("password", "")
        if pwd and hmac.compare_digest(pwd.encode("utf-8"), RELAY_API_KEY.encode("utf-8")):
            resp = redirect("/")
            resp.set_cookie(
                "worker_auth",
                _worker_panel_token(86400),
                max_age=86400,
                httponly=True,
                samesite="Lax",
                secure=True,
            )
            return resp
        return Response(_WORKER_LOGIN_HTML, status=401, content_type="text/html; charset=utf-8")
    return Response(_WORKER_LOGIN_HTML, content_type="text/html; charset=utf-8")


@app.route("/", methods=["GET"])
def panel():
    if not RELAY_API_KEY:
        return Response("RELAY_API_KEY 未配置，面板已禁用。", status=403, content_type="text/plain; charset=utf-8")
    if not _verify_worker_panel_token(request.cookies.get("worker_auth", "")):
        return redirect("/login")
    return Response(_PANEL_HTML, content_type="text/html; charset=utf-8")


# ═══════════════════════════════════════════════════════════
# 启动
# ═══════════════════════════════════════════════════════════

if __name__ == "__main__":
    _ensure_pipeline_importable()

    # 预热 pipeline 模块
    try:
        logger.info("[启动] 预热 pipeline 模块...")
        from pipeline.config import apply_runtime_config
        apply_runtime_config({"POSTGRES_DSN": POSTGRES_DSN, "OUTPUT_ROOT": OUTPUT_ROOT})
        logger.info("[启动] pipeline 模块预热完成")
    except Exception as e:
        logger.warning("[启动] pipeline 预热失败（首次任务时会重试）: %s", e)

    # 确保 runner 模块可导入
    sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

    os.makedirs(OUTPUT_ROOT, exist_ok=True)
    os.makedirs(MUSIC_DIR, exist_ok=True)

    # 后台下载 BGM 音乐池（从 HF Datasets 下载 zip 并解压到 /data/music）
    bgm_thread = threading.Thread(target=_sync_bgm_music, daemon=True)
    bgm_thread.start()

    # 后台心跳线程：为正在处理的流水线任务续约 heartbeat_at
    threading.Thread(target=_heartbeat_loop, daemon=True, name="heartbeat").start()

    # 后台槽位同步线程：定期从中继拉取槽位上限（动态生效）
    threading.Thread(target=_slots_sync_loop, daemon=True, name="slots-sync").start()

    port = int(os.environ.get("PORT", "7860"))
    app.run(host="0.0.0.0", port=port, debug=False, threaded=True)
