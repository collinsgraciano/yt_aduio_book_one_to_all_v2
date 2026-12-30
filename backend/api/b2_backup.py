"""B2 云备份 API — Web 管理界面（SSH + Backblaze B2 S3 兼容 API）。

功能：
  1. 配置 B2 / VPS 参数（存入 global_settings 表）
  2. 马上备份 — pg_dump + 完整性校验 + manifest + 上传 B2 + 清理旧备份（核心流程见 supabase_backup/ops.py）
  3. 校验备份 — 下载并验证 SHA256/gzip/SQL 结构（不触碰生产库）
  4. 恢复数据 — 校验 → 运行任务检查 → 恢复前安全快照 → 单事务恢复 → 行数核对（异常自动回滚）
  5. 定时备份 — 后台调度线程（状态持久化到 backups/b2_schedule.json）

Web 与 CLI 共用 supabase_backup/ops.py 的一份实现。
"""

from __future__ import annotations

import os
import sys
import json
import threading
import logging
import shutil
import uuid
from datetime import datetime, timedelta
from pathlib import Path

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/b2-backup", tags=["B2云备份"])

# ═══════════════════════════════════════════════════
# 路径 & 导入 supabase_backup
# ═══════════════════════════════════════════════════

_SUPABASE_BACKUP_DIR = Path(__file__).resolve().parent.parent.parent / "supabase_backup"
if str(_SUPABASE_BACKUP_DIR) not in sys.path:
    sys.path.insert(0, str(_SUPABASE_BACKUP_DIR))

try:
    from common import (  # type: ignore[import-not-found]
        init_config, missing_b2_keys,
        list_b2_objects_strict,
        delete_backup_folder, download_from_b2, format_size,
        get_b2_bucket, get_backup_keep, validate_project_dir, validate_folder_name,
        parse_manifest,
    )
    import ops as b2_ops  # type: ignore[import-not-found]
    _B2_AVAILABLE = True
    _B2_IMPORT_ERROR = ""
except ImportError as e:
    _B2_AVAILABLE = False
    _B2_IMPORT_ERROR = str(e)
    logger.warning("supabase_backup 导入失败: %s", e)

# ═══════════════════════════════════════════════════
# 配置键定义
# ═══════════════════════════════════════════════════

B2_CONFIG_KEYS = [
    "VPS_HOST", "VPS_PORT", "VPS_USER", "VPS_PASS",
    "VPS_CONTAINER", "VPS_DB_USER", "VPS_DB_NAME", "VPS_PROJECT_DIR",
    "B2_ENDPOINT", "B2_ACCESS_KEY_ID", "B2_SECRET_ACCESS_KEY", "B2_BUCKET",
    "BACKUP_KEEP",
]

B2_SECRET_KEYS = {"VPS_PASS", "B2_ACCESS_KEY_ID", "B2_SECRET_ACCESS_KEY"}

B2_INT_KEYS = {"VPS_PORT", "BACKUP_KEEP"}

B2_DEFAULT_CONFIG = {
    "VPS_HOST": "",
    "VPS_PORT": "22",
    "VPS_USER": "root",
    "VPS_PASS": "",
    "VPS_CONTAINER": "audiobook_postgres",
    "VPS_DB_USER": "audiobook_app",
    "VPS_DB_NAME": "audiobook",
    "VPS_PROJECT_DIR": "/root/audiobook",
    "B2_ENDPOINT": "",
    "B2_ACCESS_KEY_ID": "",
    "B2_SECRET_ACCESS_KEY": "",
    "B2_BUCKET": "audiobook-backups",
    "BACKUP_KEEP": "7",
}

# 配置分组（供前端渲染）
B2_CONFIG_GROUPS = [
    {
        "title": "VPS SSH 连接",
        "icon": "bi-server",
        "keys": ["VPS_HOST", "VPS_PORT", "VPS_USER", "VPS_PASS"],
    },
    {
        "title": "VPS Docker / PostgreSQL",
        "icon": "bi-box",
        "keys": ["VPS_CONTAINER", "VPS_DB_USER", "VPS_DB_NAME", "VPS_PROJECT_DIR"],
    },
    {
        "title": "Backblaze B2 (S3 兼容 API)",
        "icon": "bi-cloud",
        "keys": ["B2_ENDPOINT", "B2_ACCESS_KEY_ID", "B2_SECRET_ACCESS_KEY", "B2_BUCKET"],
    },
    {
        "title": "备份设置",
        "icon": "bi-gear",
        "keys": ["BACKUP_KEEP"],
    },
]

# ═══════════════════════════════════════════════════
# 路径
# ═══════════════════════════════════════════════════

_PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent
_BACKUP_DIR = Path(os.environ.get("BACKUP_DIR", str(_PROJECT_ROOT / "backups")))
_BACKUP_DIR.mkdir(parents=True, exist_ok=True)
_TMP_DIR = _BACKUP_DIR / ".tmp"
_SCHEDULE_FILE = _BACKUP_DIR / "b2_schedule.json"
_HISTORY_FILE = _BACKUP_DIR / "b2_history.jsonl"
_MAX_HISTORY = 100

# ═══════════════════════════════════════════════════
# 脚本执行状态（模块级单例）
# ═══════════════════════════════════════════════════

_job_lock = threading.Lock()
_script_state: dict = {
    "running": False,
    "job_id": None,
    "kind": None,           # backup / restore / verify
    "script_name": None,
    "started_at": None,
    "finished_at": None,
    "exit_code": None,
    "error": None,
    "result": None,
    "logs": [],
}
_MAX_LOG_LINES = 5000

# ═══════════════════════════════════════════════════
# 定时调度器
# ═══════════════════════════════════════════════════

_scheduler_stop = threading.Event()
_scheduler_thread: threading.Thread | None = None


# ============================================================
# 配置管理
# ============================================================

def _load_b2_config() -> dict:
    """从 global_settings 表读取 B2 备份配置（一次查询批量读取）。"""
    from ..services.config_service import get_global_settings_map
    config = dict(B2_DEFAULT_CONFIG)
    settings_map = get_global_settings_map(B2_CONFIG_KEYS)
    for key in B2_CONFIG_KEYS:
        value = settings_map.get(key)
        if value:
            config[key] = value
    return config


def _inject_config() -> dict:
    """从 DB 读取配置并注入 common 模块（覆盖默认值）。"""
    config = _load_b2_config()
    init_config(config)
    return config


def _mask_secret(val: str) -> str:
    """脱敏处理：保留首尾各 2 字符，中间用 * 代替。"""
    if not val or len(val) <= 4:
        return "****" if val else ""
    return val[:2] + "*" * (len(val) - 4) + val[-2:]


# ============================================================
# 日志 & 任务执行
# ============================================================

def _log(msg: str) -> None:
    _script_state["logs"].append(str(msg))
    if len(_script_state["logs"]) > _MAX_LOG_LINES:
        _script_state["logs"] = _script_state["logs"][-_MAX_LOG_LINES:]


def _append_history(entry: dict) -> None:
    """把任务历史追加写入 JSONL（最多保留 _MAX_HISTORY 条）。"""
    try:
        lines: list[str] = []
        if _HISTORY_FILE.exists():
            lines = _HISTORY_FILE.read_text(encoding="utf-8").splitlines()
        lines.append(json.dumps(entry, ensure_ascii=False))
        lines = lines[-_MAX_HISTORY:]
        _HISTORY_FILE.write_text("\n".join(lines) + "\n", encoding="utf-8")
    except Exception as e:  # noqa: BLE001
        logger.warning("写入备份历史失败: %s", e)


def _reset_pools(log) -> None:
    """恢复数据库后重置连接池，避免旧连接上的缓存计划失效。"""
    try:
        from ..database import close_pool
        close_pool()
        log("  已重置 Web 数据库连接池")
    except Exception as e:  # noqa: BLE001
        log(f"  WARN: 重置 Web 连接池失败: {e}")
    try:
        from pipeline.db import close_pool as close_pipeline_pool
        close_pipeline_pool()
        log("  已重置 pipeline 数据库连接池")
    except Exception:  # noqa: BLE001
        pass


def _start_job(kind: str, name: str, fn, on_finish=None) -> dict:
    """启动后台任务。任何时刻只允许一个备份/恢复/校验任务运行。"""
    with _job_lock:
        if _script_state["running"]:
            raise HTTPException(
                status_code=409,
                detail=f"正在执行 {_script_state['script_name']}，请等待完成后重试",
            )
        job_id = uuid.uuid4().hex[:12]
        started_at = datetime.now()
        _script_state.update({
            "running": True,
            "job_id": job_id,
            "kind": kind,
            "script_name": name,
            "started_at": started_at.isoformat(),
            "finished_at": None,
            "exit_code": None,
            "error": None,
            "result": None,
            "logs": [],
        })

    def _worker():
        result = None
        error = ""
        exit_code = 1
        try:
            result = fn(_log)
            exit_code = 0
        except Exception as e:  # noqa: BLE001
            error = str(e) or type(e).__name__
            _log(f"[ERROR] {error}")
            logger.exception("B2 任务执行失败: %s", name)
        finally:
            finished_at = datetime.now()
            with _job_lock:
                _script_state["running"] = False
                _script_state["exit_code"] = exit_code
                _script_state["error"] = error or None
                _script_state["result"] = result
                _script_state["finished_at"] = finished_at.isoformat()
                _script_state["script_name"] = None
                logs_tail = list(_script_state["logs"][-200:])
            _append_history({
                "job_id": job_id,
                "kind": kind,
                "name": name,
                "started_at": started_at.isoformat(),
                "finished_at": finished_at.isoformat(),
                "duration_seconds": round((finished_at - started_at).total_seconds(), 1),
                "exit_code": exit_code,
                "ok": exit_code == 0,
                "error": error or None,
                "summary": _summarize_result(result),
                "logs_tail": logs_tail,
            })
            if on_finish:
                try:
                    on_finish(exit_code, result, error)
                except Exception as e:  # noqa: BLE001
                    logger.warning("B2 任务完成回调失败: %s", e)

    thread = threading.Thread(target=_worker, daemon=True, name=f"b2-{kind}-{job_id}")
    thread.start()
    return {"job_id": job_id, "kind": kind, "name": name}


def _summarize_result(result) -> dict:
    if not isinstance(result, dict):
        return {}
    if "folder" in result and "dump_size" in result:
        return {"folder": result["folder"], "dump_size": result["dump_size"], "sha256": result.get("sha256", "")}
    if "db_restored" in result:
        return {
            "folder": result.get("folder"),
            "db_restored": result.get("db_restored"),
            "config_restored": result.get("config_restored", []),
            "pre_restore_snapshot": result.get("pre_restore_snapshot", ""),
            "table_counts": result.get("table_counts", {}),
            "migrations": result.get("migrations", []),
            "warnings": result.get("warnings", []),
        }
    if "ok" in result:
        return {"folder": result.get("folder"), "ok": result.get("ok")}
    return {}


# ============================================================
# 任务包装
# ============================================================

def _backup_job(log) -> dict:
    config = _inject_config()
    keep = int(config.get("BACKUP_KEEP") or 7)
    keep = max(1, min(keep, 365))
    return b2_ops.do_backup(log, keep=keep, tmp_dir=str(_TMP_DIR))


def _restore_job(log, folder, db_only, config_only, force) -> dict:
    _inject_config()
    try:
        result = b2_ops.do_restore(
            log, folder=folder, db_only=db_only, config_only=config_only,
            force=force, tmp_dir=str(_TMP_DIR),
        )
        if result.get("db_restored"):
            # ops.do_restore 已通过 docker exec 执行迁移（失败会回滚并抛错）；这里再在 Web 进程内
            # 校验一次（幂等），确保数据库结构与本进程代码一致；校验失败同样按恢复失败处理
            try:
                from ..migrations import run_migrations
                log("  进程内迁移校验（幂等）...")
                mig = run_migrations()
                log(f"  迁移校验完成: 本次新应用 {len(mig.get('applied') or [])} 个，共 {mig.get('total', 0)} 个迁移文件")
                if mig.get("applied"):
                    result["migrations"] = sorted(set(result.get("migrations") or []) | set(mig["applied"]))
            except Exception as e:  # noqa: BLE001
                log(f"  FAIL: 进程内迁移校验失败: {e}")
                raise RuntimeError(f"恢复后进程内迁移校验失败: {e}") from e
        return result
    finally:
        # 无论成功、失败或已回滚，都重置连接池，避免残留旧连接/缓存计划
        _reset_pools(log)


def _verify_job(log, folder) -> dict:
    _inject_config()
    result = b2_ops.verify_backup(log, folder=folder, tmp_dir=str(_TMP_DIR))
    if not result.get("ok"):
        raise RuntimeError("备份校验未通过，详情见执行日志")
    return result


# ============================================================
# 定时调度器
# ============================================================

_DEFAULT_SCHEDULE = {
    "enabled": False,
    "interval_hours": 24,
    "last_run": None,
    "last_attempt": None,
    "last_status": None,
    "last_message": None,
    "last_folder": None,
}


def _load_schedule() -> dict:
    data = json.loads(json.dumps(_DEFAULT_SCHEDULE))
    if _SCHEDULE_FILE.exists():
        try:
            saved = json.loads(_SCHEDULE_FILE.read_text(encoding="utf-8"))
            if isinstance(saved, dict):
                data.update(saved)
        except Exception:  # noqa: BLE001
            pass
    return data


def _save_schedule(data: dict) -> None:
    _SCHEDULE_FILE.parent.mkdir(parents=True, exist_ok=True)
    tmp = _SCHEDULE_FILE.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(data, indent=2, ensure_ascii=False), encoding="utf-8")
    os.replace(tmp, _SCHEDULE_FILE)


def _parse_dt(value: str | None) -> datetime | None:
    if not value:
        return None
    try:
        return datetime.fromisoformat(value)
    except Exception:  # noqa: BLE001
        return None


def _compute_next_run(schedule: dict) -> str | None:
    if not schedule.get("enabled"):
        return None
    interval = max(1.0, float(schedule.get("interval_hours") or 24))
    ref = _parse_dt(schedule.get("last_attempt")) or _parse_dt(schedule.get("last_run"))
    if ref is None:
        return "即将执行"
    return (ref + timedelta(hours=interval)).isoformat(timespec="seconds")


def _cleanup_stale_tmp() -> None:
    """清理超过 1 天的临时工作目录（容器重启遗留）。"""
    try:
        if not _TMP_DIR.exists():
            return
        cutoff = datetime.now().timestamp() - 86400
        for child in _TMP_DIR.iterdir():
            if child.is_dir() and child.stat().st_mtime < cutoff:
                shutil.rmtree(child, ignore_errors=True)
    except Exception:  # noqa: BLE001
        pass


def start_scheduler() -> None:
    """启动 B2 备份定时调度器（在 app lifespan 中调用）。"""
    global _scheduler_thread
    if _scheduler_thread and _scheduler_thread.is_alive():
        return
    _scheduler_stop.clear()
    _cleanup_stale_tmp()

    def _scheduled_backup_job(log) -> dict:
        return _backup_job(log)

    def _on_finish(exit_code: int, result, error: str):
        schedule = _load_schedule()
        schedule["last_run"] = datetime.now().isoformat(timespec="seconds")
        schedule["last_status"] = "success" if exit_code == 0 else "failed"
        if exit_code == 0 and isinstance(result, dict):
            schedule["last_folder"] = result.get("folder")
            schedule["last_message"] = f"备份成功: {result.get('folder')}"
        else:
            schedule["last_message"] = (error or "未知错误")[:300]
        _save_schedule(schedule)

    def _loop():
        while not _scheduler_stop.is_set():
            try:
                schedule = _load_schedule()
                if schedule.get("enabled") and not _script_state["running"]:
                    interval = max(1.0, float(schedule.get("interval_hours") or 24))
                    ref = _parse_dt(schedule.get("last_attempt")) or _parse_dt(schedule.get("last_run"))
                    now = datetime.now()
                    if ref is None or (now - ref).total_seconds() >= interval * 3600:
                        # 先记录 last_attempt，防止任务运行期间被重复触发
                        schedule["last_attempt"] = now.isoformat(timespec="seconds")
                        _save_schedule(schedule)
                        logger.info("B2 定时备份触发（间隔 %s 小时）", interval)
                        try:
                            _start_job("backup", "定时B2备份", _scheduled_backup_job, on_finish=_on_finish)
                        except HTTPException:
                            pass  # 其他任务正在运行，下一轮再试
            except Exception as e:  # noqa: BLE001
                logger.error("B2 定时备份调度器异常: %s", e)
            _scheduler_stop.wait(30)

    _scheduler_thread = threading.Thread(target=_loop, daemon=True, name="b2-backup-scheduler")
    _scheduler_thread.start()
    logger.info("B2 备份定时任务调度器已启动")


def stop_scheduler() -> None:
    _scheduler_stop.set()


# ============================================================
# API 端点
# ============================================================

@router.get("/config")
def get_config():
    """获取 B2 备份配置（敏感值脱敏）。"""
    config = _load_b2_config()
    for key in B2_SECRET_KEYS:
        if config.get(key):
            config[key] = _mask_secret(config[key])
    return {
        "config": config,
        "groups": B2_CONFIG_GROUPS,
        "secret_keys": list(B2_SECRET_KEYS),
        "available": _B2_AVAILABLE,
        "import_error": _B2_IMPORT_ERROR if not _B2_AVAILABLE else "",
    }


class ConfigUpdate(BaseModel):
    config: dict


@router.post("/config")
def save_config(body: ConfigUpdate):
    """保存 B2 备份配置到 global_settings 表。"""
    from ..services.config_service import save_global_setting

    saved = 0
    skipped_masked = 0
    for key in B2_CONFIG_KEYS:
        if key not in body.config:
            continue
        value = body.config.get(key, "")
        if value is None:
            continue
        value = str(value).strip()
        if not value:
            continue
        # 跳过脱敏值（不覆盖已有密钥）
        if key in B2_SECRET_KEYS and "*" in value:
            skipped_masked += 1
            continue
        # 校验/规范化
        if key in B2_INT_KEYS:
            try:
                iv = int(value)
            except (TypeError, ValueError):
                raise HTTPException(status_code=400, detail=f"{key} 必须是整数")
            if key == "VPS_PORT" and not (1 <= iv <= 65535):
                raise HTTPException(status_code=400, detail="VPS_PORT 必须在 1-65535 之间")
            if key == "BACKUP_KEEP" and not (1 <= iv <= 365):
                raise HTTPException(status_code=400, detail="BACKUP_KEEP 必须在 1-365 之间")
            value = str(iv)
        if key == "B2_ENDPOINT":
            value = value.replace("https://", "").replace("http://", "").strip("/")
        if key == "VPS_PROJECT_DIR":
            try:
                value = validate_project_dir(value)
            except ValueError as e:
                raise HTTPException(status_code=400, detail=str(e))
        if key == "VPS_HOST":
            value = value.replace("https://", "").replace("http://", "").strip("/")

        is_secret = key in B2_SECRET_KEYS
        save_global_setting(key, value, is_secret=is_secret)
        saved += 1
    return {
        "success": True,
        "message": f"已保存 {saved} 项配置" + (f"，跳过 {skipped_masked} 项未修改的密钥" if skipped_masked else ""),
        "saved": saved,
        "skipped": skipped_masked,
    }


@router.get("/status")
def get_status():
    """获取任务执行状态 + 日志（轮询用）。"""
    return {
        "running": _script_state["running"],
        "job_id": _script_state["job_id"],
        "kind": _script_state["kind"],
        "script_name": _script_state["script_name"],
        "started_at": _script_state["started_at"],
        "finished_at": _script_state["finished_at"],
        "exit_code": _script_state["exit_code"],
        "error": _script_state["error"],
        "result": _script_state["result"],
        "logs": _script_state["logs"],
        "log_count": len(_script_state["logs"]),
    }


@router.post("/backup")
def backup_now():
    """马上备份 — pg_dump + 校验 + 上传 B2。"""
    if not _B2_AVAILABLE:
        raise HTTPException(status_code=500, detail=f"依赖未安装: {_B2_IMPORT_ERROR}")
    job = _start_job("backup", "B2备份", _backup_job)
    return {"success": True, "message": "B2 备份已启动", **job}


def _describe_backup_folder(folder: str, objs: list[dict]) -> dict:
    """把某个文件夹的对象列表整理为前端需要的备份描述。"""
    files = []
    total_size = 0
    by_name: dict[str, dict] = {}
    for obj in objs:
        fname = obj["key"].split("/")[-1] if "/" in obj["key"] else obj["key"]
        size = int(obj.get("size") or 0)
        total_size += size
        item = {"name": fname, "size": size, "size_text": format_size(size)}
        files.append(item)
        by_name[fname] = obj

    manifest = None
    if "manifest.json" in by_name:
        try:
            manifest = parse_manifest(download_from_b2(by_name["manifest.json"]["key"]))
        except Exception:  # noqa: BLE001
            manifest = None

    has_dump = "db_dump.sql.gz" in by_name
    complete = has_dump
    warning = ""
    if manifest and has_dump:
        md = manifest.get("dump") or {}
        exp_size = md.get("size")
        if exp_size and int(exp_size) != int(by_name["db_dump.sql.gz"].get("size") or 0):
            complete = False
            warning = "dump 文件大小与清单不一致"
    if not has_dump:
        warning = "缺少 db_dump.sql.gz"
    elif not manifest:
        warning = "无 manifest.json（旧版备份）"

    db_counts = ((manifest or {}).get("db") or {}).get("table_counts") or {}
    db_info = (manifest or {}).get("db") or {}
    created_at = (manifest or {}).get("created_at") or ""
    return {
        "folder": folder,
        "files": files,
        "file_count": len(files),
        "total_size": total_size,
        "total_size_text": format_size(total_size),
        "complete": complete,
        "has_manifest": bool(manifest),
        "warning": warning,
        "created_at": created_at,
        "books": db_counts.get("books"),
        "chapters": db_counts.get("audiobook_chapters"),
        "table_count": ((manifest or {}).get("dump") or {}).get("table_count"),
        "db_size_text": format_size(int(db_info.get("db_size_bytes") or 0)) if db_info.get("db_size_bytes") else "",
        "server_version": db_info.get("server_version", ""),
    }


@router.get("/backups")
def list_backups():
    """列出 B2 中的所有备份（按时间倒序，附带清单元数据）。"""
    if not _B2_AVAILABLE:
        return {"backups": [], "error": f"依赖未安装: {_B2_IMPORT_ERROR}"}
    try:
        _inject_config()
        missing = missing_b2_keys()
        if missing:
            return {"backups": [], "error": f"B2 配置不完整: {', '.join(missing)}"}
        objects = list_b2_objects_strict()
    except Exception as e:  # noqa: BLE001
        return {"backups": [], "error": str(e)}

    grouped: dict[str, list[dict]] = {}
    for obj in objects:
        key = obj.get("key") or ""
        if "/" not in key:
            continue
        folder = key.split("/", 1)[0]
        grouped.setdefault(folder, []).append(obj)

    result = []
    for folder in sorted(grouped.keys(), reverse=True):
        try:
            result.append(_describe_backup_folder(folder, grouped[folder]))
        except Exception as e:  # noqa: BLE001
            result.append({"folder": folder, "files": [], "file_count": 0, "total_size": 0,
                           "total_size_text": "0 B", "complete": False, "has_manifest": False,
                           "warning": f"读取失败: {e}"})
    return {"backups": result}


class VerifyRequest(BaseModel):
    folder: str


@router.post("/verify")
def verify_backup(body: VerifyRequest):
    """校验指定备份（下载到本地校验 SHA256/gzip/SQL，不改动 VPS）。"""
    if not _B2_AVAILABLE:
        raise HTTPException(status_code=500, detail=f"依赖未安装: {_B2_IMPORT_ERROR}")
    try:
        folder = validate_folder_name(body.folder)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    job = _start_job("verify", f"B2校验 {folder}",
                     lambda log: _verify_job(log, folder))
    return {"success": True, "message": f"开始校验备份 {folder}", **job}


class RestoreRequest(BaseModel):
    folder: str | None = None
    db_only: bool = False
    config_only: bool = False
    force: bool = False
    confirm: bool = False


@router.post("/restore")
def restore_backup(body: RestoreRequest):
    """恢复数据 — 校验 → 安全快照 → 单事务恢复 → 校验（失败自动回滚）。"""
    if not _B2_AVAILABLE:
        raise HTTPException(status_code=500, detail=f"依赖未安装: {_B2_IMPORT_ERROR}")
    if not body.confirm:
        raise HTTPException(status_code=400, detail="请确认恢复操作（confirm=true）")
    if body.db_only and body.config_only:
        raise HTTPException(status_code=400, detail="db_only 和 config_only 不能同时使用")
    folder = body.folder or None
    if folder:
        try:
            folder = validate_folder_name(folder)
        except ValueError as e:
            raise HTTPException(status_code=400, detail=str(e))

    label = "B2恢复"
    if body.db_only:
        label = "B2恢复(仅数据库)"
    elif body.config_only:
        label = "B2恢复(仅配置)"

    def _job(log):
        return _restore_job(log, folder, body.db_only, body.config_only, body.force)

    job = _start_job("restore", label, _job)
    return {"success": True, "message": f"正在恢复: {folder or '最新备份'}", **job}


@router.delete("/backups/{folder}")
def delete_backup(folder: str, confirm: bool = False):
    """删除 B2 中的某个备份。"""
    if not _B2_AVAILABLE:
        raise HTTPException(status_code=500, detail=f"依赖未安装: {_B2_IMPORT_ERROR}")
    if not confirm:
        raise HTTPException(status_code=400, detail="请确认删除操作（confirm=true）")
    try:
        folder = validate_folder_name(folder)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    if _script_state["running"]:
        raise HTTPException(status_code=409, detail="当前有任务正在执行，请稍后再删除")
    try:
        _inject_config()
        if missing_b2_keys():
            raise RuntimeError("B2 配置不完整")
        delete_backup_folder(folder)
    except Exception as e:  # noqa: BLE001
        raise HTTPException(status_code=500, detail=f"删除失败: {e}")
    return {"success": True, "message": f"已删除备份 {folder}", "folder": folder}


@router.get("/schedule")
def get_schedule():
    """获取定时备份配置与下次执行时间。"""
    schedule = _load_schedule()
    payload = dict(schedule)
    payload["next_run"] = _compute_next_run(schedule)
    payload["running"] = bool(_script_state["running"])
    return payload


class ScheduleUpdate(BaseModel):
    enabled: bool | None = None
    interval_hours: int | None = None


@router.post("/schedule")
def update_schedule(body: ScheduleUpdate):
    """更新定时备份配置。"""
    schedule = _load_schedule()
    if body.enabled is not None:
        schedule["enabled"] = body.enabled
        if body.enabled and not schedule.get("last_attempt") and not schedule.get("last_run"):
            schedule["last_attempt"] = None  # 首次开启后立即触发
    if body.interval_hours is not None:
        if not (1 <= int(body.interval_hours) <= 720):
            raise HTTPException(status_code=400, detail="interval_hours 必须在 1-720 之间")
        schedule["interval_hours"] = int(body.interval_hours)
    _save_schedule(schedule)
    payload = dict(schedule)
    payload["next_run"] = _compute_next_run(schedule)
    return {"success": True, "message": "定时备份配置已更新", "schedule": payload}


@router.get("/history")
def get_history(limit: int = 20):
    """最近的任务历史（备份/恢复/校验）。"""
    limit = max(1, min(limit, 100))
    entries: list[dict] = []
    if _HISTORY_FILE.exists():
        try:
            for line in _HISTORY_FILE.read_text(encoding="utf-8").splitlines()[-limit:]:
                line = line.strip()
                if not line:
                    continue
                try:
                    entries.append(json.loads(line))
                except Exception:  # noqa: BLE001
                    continue
        except Exception as e:  # noqa: BLE001
            return {"history": [], "error": str(e)}
    entries.reverse()  # 最新在前
    return {"history": entries}
