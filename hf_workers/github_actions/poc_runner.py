"""GitHub Actions PoC Worker — 用 GitHub 托管 runner 认领并执行 hf_jobs 任务。

设计目标（PoC，隔离线上 HF 队列）：
  - 只认领 job_type=JOB_TYPE（默认 ``tg_cache_pipeline_gh_poc``）的任务；
    HF Space Worker 与 VPS 中继调度器只处理 ``tg_cache_pipeline``，互不干扰。
  - 复用 hf_workers/unified_worker/app.py 中已验证的流水线执行/写回/回调逻辑，
    不复制任何业务代码。
  - 日志脱敏：屏蔽 URL 内账号密码、RELAY_API_KEY、数据库密码（公开仓库日志可见）。
  - 超时/取消时尽力把任务重新入队；被强杀时由下次运行的 stale 清理兜底。

环境变量：
  POSTGRES_DSN      必填
  VPS_RELAY_URL     必填
  RELAY_API_KEY     必填
  JOB_TYPE      可选，默认 tg_cache_pipeline_gh_poc
  POC_JOB_ID        可选，指定 job_id（0/空 = 自动认领 POC 队列最早 pending）
  POC_DRY_RUN       可选，1/true = 仅做连通性自检，不认领任务
  POC_MAX_RUNTIME_MIN 可选，默认 330（在 GitHub 6 小时硬上限前主动退出并回队）
"""

from __future__ import annotations

import importlib.util
import logging
import os
import re
import shutil
import signal
import subprocess
import sys
import threading
import time
import uuid
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
WORKER_DIR = REPO_ROOT / "hf_workers" / "unified_worker"

# 必须在导入 worker 模块之前设置（模块级读取）
os.environ.setdefault("OUTPUT_ROOT", "/tmp/output")
os.environ.setdefault("MUSIC_DIR", "/tmp/music")

JOB_TYPE = (
    os.environ.get("GH_JOB_TYPE")
    or os.environ.get("JOB_TYPE")
    or "tg_cache_pipeline_gh_poc"
).strip()
RAW_JOB_ID = (os.environ.get("GH_JOB_ID") or os.environ.get("POC_JOB_ID") or "").strip()
DRY_RUN = (os.environ.get("GH_DRY_RUN") or os.environ.get("POC_DRY_RUN") or "").strip().lower() in ("1", "true", "yes", "on")
MAX_RUNTIME_MIN = int(os.environ.get("GH_MAX_RUNTIME_MIN") or os.environ.get("POC_MAX_RUNTIME_MIN") or "330")
WORKER_LABEL = re.sub(r"[^A-Za-z0-9_]", "", (os.environ.get("GH_WORKER_LABEL") or "").strip())[:12]
WORKER_ID = (
    f"gh_{WORKER_LABEL}_{uuid.uuid4().hex[:6]}" if WORKER_LABEL else f"gh_{uuid.uuid4().hex[:8]}"
)

URL_CRED_RE = re.compile(r"((?:socks5h?|socks4a?|https?)://[^\s/@:]+:)([^\s/@]+)(@)", re.IGNORECASE)
_SECRET_VALUES: list[str] = []


def _init_secrets() -> None:
    for key in ("RELAY_API_KEY",):
        val = (os.environ.get(key) or "").strip()
        if len(val) >= 6:
            _SECRET_VALUES.append(val)
    dsn = os.environ.get("POSTGRES_DSN") or ""
    m = re.search(r"://[^:/@]+:([^@]+)@", dsn)
    if m and len(m.group(1)) >= 4:
        _SECRET_VALUES.append(m.group(1))


def redact(text: str) -> str:
    text = URL_CRED_RE.sub(r"\1***\3", str(text))
    for sec in _SECRET_VALUES:
        if sec:
            text = text.replace(sec, "***")
    return text


class RedactingFormatter(logging.Formatter):
    def format(self, record):
        return redact(super().format(record))


def log(msg: str, level: str = "info") -> None:
    fn = getattr(logging.getLogger("gh_poc"), level, logging.getLogger("gh_poc").info)
    fn(redact(msg))


def _load_worker_module():
    """导入 unified_worker/app.py（不启动 Flask / 不下载 BGM）。"""
    sys.path.insert(0, str(REPO_ROOT))
    sys.path.insert(0, str(WORKER_DIR))
    spec = importlib.util.spec_from_file_location("gh_poc_unified_worker", str(WORKER_DIR / "app.py"))
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod


def _install_redaction() -> None:
    root = logging.getLogger()
    for h in root.handlers:
        fmt = getattr(getattr(h, "formatter", None), "_fmt", None) or "%(asctime)s [%(levelname)s] %(message)s"
        datefmt = getattr(getattr(h, "formatter", None), "datefmt", None) or "%Y-%m-%d %H:%M:%S"
        h.setFormatter(RedactingFormatter(fmt, datefmt))


DEEPFILTER_BIN = "deep-filter-0.5.6-x86_64-unknown-linux-musl"
DEEPFILTER_URL = (
    "https://github.com/Rikorose/DeepFilterNet/releases/download/v0.5.6/" + DEEPFILTER_BIN
)
# pipeline/deepfilter.py 在 import 时固定使用 cfg 默认 OUTPUT_ROOT=/data/output，
# 且 pipeline 包 __init__ 会在 apply_runtime_config 之前就 import deepfilter，
# 所以 Actions runner 上必须先让 /data/output/.deepfilter 可写并放好二进制。
DEEPFILTER_DIR = "/data/output/.deepfilter"


def _ensure_deepfilter() -> None:
    target = os.path.join(DEEPFILTER_DIR, DEEPFILTER_BIN)
    try:
        os.makedirs(DEEPFILTER_DIR, exist_ok=True)
    except PermissionError:
        subprocess.run(["sudo", "-n", "mkdir", "-p", DEEPFILTER_DIR], check=False)
        user = os.environ.get("USER") or ""
        if user:
            subprocess.run(["sudo", "-n", "chown", "-R", f"{user}:{user}", "/data"], check=False)
    try:
        os.makedirs(DEEPFILTER_DIR, exist_ok=True)
    except Exception as e:  # noqa: BLE001
        log(f"[DeepFilter] 无法创建目录 {DEEPFILTER_DIR}: {e}", "warning")
        return
    if os.path.exists(target) and os.path.getsize(target) > 1000:
        os.chmod(target, 0o755)
        return
    tmp = target + ".part"
    log(f"[DeepFilter] 下载二进制 → {target}")
    try:
        subprocess.run(
            ["curl", "-fsSL", "--retry", "3", "-m", "180", "-o", tmp, DEEPFILTER_URL],
            check=True,
        )
        os.replace(tmp, target)
        os.chmod(target, 0o755)
        log("[DeepFilter] 二进制就绪")
    except Exception as e:  # noqa: BLE001
        log(f"[DeepFilter] 预下载失败（后续由 pipeline 自行尝试）: {e}", "warning")


def _ensure_music(worker) -> int:
    """同步准备 BGM 音乐池（Actions 每次全新 runner，本地为空时自动下载）。"""
    count = worker._count_local_music()
    if count > 0:
        log(f"[BGM] 本地已有 {count} 个音频文件，跳过下载")
        return count
    log("[BGM] 本地音乐池为空，开始同步（最大 171MB）...")
    t0 = time.time()
    worker._sync_bgm_music()
    count = worker._count_local_music()
    log(f"[BGM] 同步完成: {count} 个文件，耗时 {int(time.time() - t0)}s，状态={worker._bgm_sync_status}")
    return count


def _reset_stale_jobs(worker) -> list[int]:
    """把本队列中上次异常中断（心跳超时）的 processing 任务重新入队。"""
    if JOB_TYPE == "tg_cache_pipeline":
        # 生产队列由中继 _reset_stuck_jobs 统一兜底（心跳超时 15 分钟），这里不重复处理
        return []
    with worker._get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """UPDATE public.hf_jobs
                      SET status = 'pending',
                          worker_id = NULL,
                          claimed_at = NULL,
                          heartbeat_at = NULL,
                          retry_count = COALESCE(retry_count, 0) + 1,
                          error_message = '[gh-worker] 上次 Actions 运行中断（心跳超时），任务已重新入队'
                    WHERE job_type = %s
                      AND status = 'processing'
                      AND COALESCE(heartbeat_at, claimed_at, created_at) < now() - interval '15 minutes'
                RETURNING job_id""",
                (JOB_TYPE,),
            )
            ids = [r[0] for r in cur.fetchall()]
        conn.commit()
    return ids


def _claim_job(worker) -> dict | None:
    with worker._get_conn() as conn:
        with conn.cursor() as cur:
            if RAW_JOB_ID and RAW_JOB_ID != "0":
                cur.execute(
                    """UPDATE public.hf_jobs
                          SET status = 'processing', worker_id = %s, claimed_at = now(), heartbeat_at = now()
                        WHERE job_id = %s AND job_type = %s AND status = 'pending'
                    RETURNING job_id, book_id, channel_name, params""",
                    (WORKER_ID, int(RAW_JOB_ID), JOB_TYPE),
                )
                row = cur.fetchone()
                if not row:
                    conn.commit()
                    return None
                job = dict(zip([d.name for d in cur.description], row))
                conn.commit()
                return job

            # 与 HF Worker 一致的频道公平轮转：各频道最早 pending 中 created_at 最早的频道优先，
            # 频道内按 created_at, job_id FIFO；FOR UPDATE SKIP LOCKED 保证多 Worker 并发安全。
            cur.execute(
                """SELECT channel_name
                     FROM public.hf_jobs
                    WHERE job_type = %s AND status = 'pending'
                    GROUP BY channel_name
                    ORDER BY MIN(created_at), channel_name
                    LIMIT 16""",
                (JOB_TYPE,),
            )
            channels = [r[0] for r in cur.fetchall()]
            for channel in channels:
                cur.execute(
                    """UPDATE public.hf_jobs
                          SET status = 'processing', worker_id = %s, claimed_at = now(), heartbeat_at = now()
                        WHERE ctid IN (
                            SELECT ctid FROM public.hf_jobs
                             WHERE job_type = %s AND status = 'pending'
                               AND channel_name IS NOT DISTINCT FROM %s
                             ORDER BY created_at, job_id
                             LIMIT 1
                             FOR UPDATE SKIP LOCKED
                        )
                    RETURNING job_id, book_id, channel_name, params""",
                    (WORKER_ID, JOB_TYPE, channel),
                )
                row = cur.fetchone()
                if row:
                    job = dict(zip([d.name for d in cur.description], row))
                    conn.commit()
                    return job
            conn.commit()
    return None


def _fetch_job_row(worker, job_id: int) -> dict | None:
    with worker._get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT job_id, status, worker_id, claimed_at, finished_at, retry_count, "
                "error_message, result FROM public.hf_jobs WHERE job_id = %s",
                (job_id,),
            )
            row = cur.fetchone()
            if not row:
                return None
            return dict(zip([d.name for d in cur.description], row))


def _release_job(worker, job: dict, reason: str) -> None:
    try:
        with worker._get_conn() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """UPDATE public.hf_jobs
                          SET status = 'pending', worker_id = NULL, claimed_at = NULL, heartbeat_at = NULL,
                              retry_count = COALESCE(retry_count, 0) + 1, error_message = %s
                        WHERE job_id = %s AND status = 'processing' AND worker_id = %s""",
                    (reason[:500], job["job_id"], WORKER_ID),
                )
                log(f"[gh-worker] 已释放任务 job_id={job['job_id']} 并重新入队（{reason}）")
            conn.commit()
    except Exception as e:  # noqa: BLE001
        log(f"[gh-worker] 释放任务失败 job_id={job.get('job_id')}: {e}", "error")


def _write_summary(text: str) -> None:
    path = os.environ.get("GITHUB_STEP_SUMMARY")
    if not path:
        return
    try:
        with open(path, "a", encoding="utf-8") as f:
            f.write(text + "\n")
    except Exception:
        pass


def _dry_run(worker) -> int:
    log("[dry-run] 开始连通性自检（不认领任务）")
    log(f"[dry-run] worker_id={WORKER_ID} job_type={JOB_TYPE} repo={REPO_ROOT}")
    log(f"[dry-run] python={sys.version.split()[0]} disk_free={shutil.disk_usage('/').free // (1024**3)}GB")
    with worker._get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT 1")
            cur.execute(
                "SELECT COUNT(*) FILTER (WHERE status='pending'), COUNT(*) FILTER (WHERE status='processing') "
                "FROM public.hf_jobs WHERE job_type = %s",
                (JOB_TYPE,),
            )
            pending, processing = cur.fetchone()
    log(f"[dry-run] DB 连接 OK，POC 队列 pending={pending} processing={processing}")

    cfg = worker._fetch_pipeline_config("test_RandomFun")
    interesting = {
        "keys": len(cfg),
        "YOUTUBE_CHANNEL_NAME": cfg.get("YOUTUBE_CHANNEL_NAME"),
        "PROJECT_FLAG": cfg.get("PROJECT_FLAG"),
        "has_POSTGRES_DSN": bool(cfg.get("POSTGRES_DSN")),
        "YOUTUBE_PRIVACY_STATUS": cfg.get("YOUTUBE_PRIVACY_STATUS"),
        "MAX_PROCESS_COUNT": cfg.get("MAX_PROCESS_COUNT"),
    }
    log(f"[dry-run] 中继配置拉取 OK: {interesting}")

    from pipeline.pipeline import process_book  # noqa: F401
    from pipeline.config import apply_runtime_config  # noqa: F401
    log("[dry-run] pipeline 模块导入 OK")
    music = _ensure_music(worker)
    log(f"[dry-run] BGM 音乐池 OK: {music} 个文件")
    log("[dry-run] 全部自检通过")
    _write_summary(f"### GH Worker PoC dry-run ✅\n\n- DB: OK (pending={pending}, processing={processing})\n- relay config: OK\n- pipeline import: OK\n- BGM files: {music}\n")
    return 0


def main() -> int:
    _init_secrets()
    if not os.environ.get("POSTGRES_DSN"):
        print("[gh-worker] 缺少环境变量 POSTGRES_DSN", file=sys.stderr)
        return 2
    if not os.environ.get("VPS_RELAY_URL") or not os.environ.get("RELAY_API_KEY"):
        print("[gh-worker] 缺少环境变量 VPS_RELAY_URL / RELAY_API_KEY", file=sys.stderr)
        return 2

    worker = _load_worker_module()
    worker.WORKER_ID = WORKER_ID
    worker._ensure_pipeline_importable = lambda: None  # pipeline 通过仓库根目录 sys.path 导入
    _install_redaction()
    _ensure_deepfilter()

    if DRY_RUN:
        return _dry_run(worker)

    log(f"[gh-worker] 启动: worker_id={WORKER_ID} job_type={JOB_TYPE} max_runtime={MAX_RUNTIME_MIN}min")
    stale = _reset_stale_jobs(worker)
    if stale:
        log(f"[gh-worker] 已将上次中断的 POC 任务重新入队: {stale}")

    music = _ensure_music(worker)
    if music <= 0:
        log("[gh-worker] BGM 音乐池为空，流水线混音可能失败（继续尝试）", "warning")

    # 心跳线程：为认领到的任务续约 heartbeat_at
    threading.Thread(target=worker._heartbeat_loop, daemon=True, name="heartbeat").start()

    job = _claim_job(worker)
    if not job:
        log(f"[gh-worker] 队列中无可用 POC 任务（job_type={JOB_TYPE}），正常退出")
        return 0

    log(f"[gh-worker] 已认领任务: job_id={job['job_id']} book_id={job['book_id']} channel={job.get('channel_name')}")

    current = {"job": job}

    def _on_signal(signum, _frame):
        log(f"[gh-worker] 收到信号 {signum}，尝试释放任务并退出", "warning")
        _release_job(worker, current["job"], "[gh-worker] Actions 运行被终止（超时/取消），任务已重新入队")
        os._exit(0)

    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            signal.signal(sig, _on_signal)
        except Exception:
            pass

    def _watchdog():
        time.sleep(max(1, MAX_RUNTIME_MIN) * 60)
        log(f"[gh-worker] 达到运行上限 {MAX_RUNTIME_MIN} 分钟，主动释放任务并退出", "error")
        os.kill(os.getpid(), signal.SIGTERM)

    threading.Thread(target=_watchdog, daemon=True, name="watchdog").start()

    t0 = time.time()
    with worker._lock:
        worker._pipeline_slots_in_use += 1
    worker._pipeline_process_job_wrapper(job)

    row = _fetch_job_row(worker, job["job_id"])
    elapsed = int(time.time() - t0)
    status = (row or {}).get("status", "unknown")
    err = (row or {}).get("error_message") or ""
    result = (row or {}).get("result") or {}
    if isinstance(result, dict):
        summary_bits = {
            k: result.get(k)
            for k in ("success", "pending_resume", "youtube_url", "part_count", "completed_part_count", "upload_total_mb", "duration_seconds")
            if k in result
        }
    else:
        summary_bits = {}

    log(f"[gh-worker] 任务结束: job_id={job['job_id']} status={status} elapsed={elapsed}s result={summary_bits}")
    if err:
        log(f"[gh-worker] error_message={redact(err)[:1500]}")

    md = [
        f"### GH Worker PoC 结果 — job #{job['job_id']}",
        "",
        f"- 频道: `{job.get('channel_name')}` · 书籍: `{job.get('book_id')}`",
        f"- Worker: `{WORKER_ID}`",
        f"- 最终状态: **{status}**",
        f"- 本次耗时: {elapsed}s",
        f"- 结果摘要: `{summary_bits}`",
    ]
    if err:
        md.append(f"- 错误: `{redact(err)[:500]}`")
    _write_summary("\n".join(md))
    return 0 if status == "done" else 1


if __name__ == "__main__":
    sys.exit(main())
