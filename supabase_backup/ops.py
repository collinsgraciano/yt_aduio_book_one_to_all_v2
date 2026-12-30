#!/usr/bin/env python3
"""B2 备份/恢复核心流程 — Web API 与命令行共用的一份实现。

设计要点：
  1. 备份：远端 pg_dump 使用 pipefail 捕获真实退出码 → 流式下载 → gzip/SQL 完整性校验
     → 收集数据库统计与文件哈希 → 上传 dump/配置 → 最后上传 manifest.json（原子提交标志）
     → 清理旧备份。任何一步失败都会清理残留文件并抛错。
  2. 恢复：下载后先校验哈希/gzip/SQL 结构，校验不通过绝不触碰生产库；
     恢复前强制在 VPS 本地生成当前库安全快照；
     恢复在单个事务中执行（ON_ERROR_STOP + --single-transaction），失败自动回滚；
     恢复后逐表核对行数，核心表异常时自动用恢复前快照回滚。
  3. 所有 SSH 命令参数使用 shlex.quote，配置路径经过合法性校验。
"""

from __future__ import annotations

import json
import os
import re
import shlex
import shutil
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path

from common import (
    get_vps_host, get_vps_port, get_vps_user,
    get_vps_container, get_vps_db_user, get_vps_db_name,
    get_vps_project_dir, get_vps_snapshot_dir,
    get_vps_web_container,
    get_vps_relay_container, get_vps_relay_config_path, get_b2_bucket,
    get_backup_keep, missing_b2_keys, missing_vps_keys,
    validate_project_dir, validate_folder_name,
    ssh_connect, run_remote, sftp_read, sftp_write, sftp_put_file, sftp_get_file,
    ensure_bucket, upload_to_b2, upload_file_to_b2,
    download_from_b2, download_file_from_b2, list_backup_folders,
    delete_backup_folder, timestamp_str, format_size,
    sha256_bytes, sha256_file, inspect_dump_file, parse_manifest,
)

BACKUP_VERSION = 3

# 逐表核对行数的关键表（恢复后与 manifest 对比）
# 注意：仅放核心业务/配置表，避免对 run_task_logs 等大表做全表 count(*) 拖慢备份
KEY_TABLES = [
    "books", "audiobook_chapters", "book_processing_states",
    "global_settings", "channels", "channel_configs", "channel_runtime_settings",
    "scheduled_tasks", "channel_view_snapshots", "run_tasks", "hf_jobs",
    "hf_worker_stats", "youtube_credentials",
]
# 其中任一表恢复后为空/缺失即判定恢复异常并自动回滚
CRITICAL_TABLES = [
    "books", "audiobook_chapters", "global_settings", "channels",
    "channel_runtime_settings", "channel_view_snapshots",
]

# 当前架构下 .env 必须具备的键（备份/恢复时用于校验与补齐）
# 前 5 个为冷恢复硬性校验键；BASE_URL / WORKER_URLS / COOKIE_SECURE 缺失时
# 在就地恢复中用当前 VPS .env 的值补齐，冷恢复由脚本重写 BASE_URL / 默认值兜底
REQUIRED_ENV_KEYS = (
    "POSTGRES_PASSWORD", "SECRET_KEY", "APP_PASSWORD",
    "RELAY_API_KEY", "RELAY_WEB_PASSWORD",
    "BASE_URL", "WORKER_URLS", "COOKIE_SECURE",
)

# 配置备份名 → 项目目录内相对路径（relay_config.json 单独按容器/卷写入，不在此表）
CONFIG_BACKUP_RELPATHS = {
    ".env": ".env",
    "docker-compose.yml": "docker-compose.yml",
    "b2_schedule.json": "backups/b2_schedule.json",
}
CONFIG_BACKUP_NAMES = [".env", "docker-compose.yml", "relay_config.json", "b2_schedule.json"]

BUCKET_FOLDER_RE = re.compile(r"^\d{8}_\d{6}$")
SNAPSHOT_KEEP = 3


# ═══════════════════════════════════════════════════
# 内部工具
# ═══════════════════════════════════════════════════

def _check_config(log) -> None:
    missing = missing_b2_keys()
    if missing:
        raise RuntimeError(f"B2 配置不完整，缺少: {', '.join(missing)}")
    missing_v = missing_vps_keys()
    if missing_v:
        raise RuntimeError(f"VPS 配置不完整，缺少: {', '.join(missing_v)}")


def _psql_json(ssh, sql: str, timeout: int = 60) -> dict:
    """在 VPS 的 PostgreSQL 容器中执行返回 JSON 的查询。"""
    container = get_vps_container()
    user = get_vps_db_user()
    db = get_vps_db_name()
    cmd = (
        f"docker exec {shlex.quote(container)} psql -U {shlex.quote(user)} -d {shlex.quote(db)} "
        f"-t -A -v ON_ERROR_STOP=1 -c {shlex.quote(sql)}"
    )
    rc, out, err = run_remote(ssh, cmd, timeout=timeout)
    if rc != 0:
        raise RuntimeError(f"psql 查询失败(rc={rc}): {err[:300]}")
    return json.loads(out.strip() or "{}")


def _collect_db_summary(ssh, log=None) -> dict:
    """收集数据库版本、大小与关键表精确行数。

    只统计当前库实际存在的 KEY_TABLES 表，兼容尚未执行新迁移的旧备份/旧库。
    """
    try:
        existing = _psql_json(
            ssh,
            "SELECT json_build_object('tables', COALESCE(("
            "SELECT json_agg(table_name) FROM information_schema.tables "
            "WHERE table_schema = 'public'), '[]'::json))",
            timeout=60,
        )
        existing_set = set(existing.get("tables") or [])
    except Exception as e:  # noqa: BLE001
        if log:
            log(f"  WARN: 读取表清单失败（回退为按 KEY_TABLES 统计）: {e}")
        existing_set = None

    tables = [t for t in KEY_TABLES if existing_set is None or t in existing_set]
    if not tables:
        return {}
    unions = " UNION ALL ".join(
        f"SELECT '{t}' AS t, count(*) AS c FROM public.{t}" for t in tables
    )
    sql = (
        "SELECT json_build_object("
        "'server_version', current_setting('server_version'), "
        "'db_size_bytes', pg_database_size(current_database()), "
        "'table_counts', COALESCE((SELECT json_object_agg(t, c) FROM (" + unions + ") s), '{}'::json)"
        ")"
    )
    try:
        data = _psql_json(ssh, sql, timeout=120)
        data["table_counts"] = {k: int(v) for k, v in (data.get("table_counts") or {}).items()}
        return data
    except Exception as e:  # noqa: BLE001
        if log:
            log(f"  WARN: 收集数据库统计失败（不影响恢复）: {e}")
        return {}


def _collect_applied_migrations(ssh, log=None) -> list[str]:
    """读取备份源库已应用的迁移版本列表（旧库无 schema_migrations 时返回空列表）。"""
    try:
        data = _psql_json(
            ssh,
            "SELECT COALESCE(json_agg(version ORDER BY version), '[]'::json) "
            "FROM public.schema_migrations",
            timeout=30,
        )
        return [str(v) for v in data] if isinstance(data, list) else []
    except Exception as e:  # noqa: BLE001
        if log:
            log(f"  WARN: 读取 schema_migrations 失败（忽略）: {e}")
        return []


def _remote_git_commit(ssh, project_dir: str, log=None) -> str:
    """读取备份源 VPS 项目目录当前 git commit（失败返回空字符串）。"""
    try:
        rc, out, _ = run_remote(
            ssh,
            f"git -C {shlex.quote(project_dir)} rev-parse HEAD",
            timeout=30,
        )
    except Exception as e:  # noqa: BLE001
        if log:
            log(f"  WARN: 读取 git commit 失败（忽略）: {e}")
        return ""
    if rc != 0:
        return ""
    commit = (out or "").strip().splitlines()[-1].strip() if out else ""
    return commit if len(commit) == 40 else ""


def _local_migration_versions() -> list[str]:
    """当前代码仓库 migrations/ 下的迁移版本（按文件名排序）。"""
    mig_dir = Path(__file__).resolve().parent.parent / "migrations"
    if not mig_dir.is_dir():
        return []
    return sorted(
        p.stem for p in mig_dir.glob("*.sql")
        if p.is_file() and not p.name.startswith("_")
    )


def _migration_compat_warnings(backup_versions: list[str] | None,
                               local_versions: list[str] | None = None) -> list[str]:
    """对比备份库已应用迁移与当前代码迁移，返回兼容性告警列表。

    - 备份缺少当前代码已有迁移：恢复后需补跑迁移（恢复流程会自动执行）
    - 备份包含当前代码没有的迁移：说明备份来自更新版本，旧代码可能不兼容
    """
    if not backup_versions:
        return []
    local = list(local_versions if local_versions is not None else _local_migration_versions())
    warnings: list[str] = []
    missing = [v for v in local if v not in backup_versions]
    unknown = [v for v in backup_versions if v not in local]
    if missing:
        warnings.append(
            "备份库缺少当前代码的迁移: " + ", ".join(missing)
            + "（恢复后将自动执行未应用迁移）"
        )
    if unknown:
        warnings.append(
            "备份库包含当前代码不存在的迁移: " + ", ".join(unknown)
            + "（备份可能来自更新版本代码，请确认代码版本后再恢复）"
        )
    return warnings


def _env_lines(data: bytes | None) -> list[str]:
    if not data:
        return []
    return data.decode("utf-8", "replace").splitlines()


def _extract_env_value(data: bytes | None, key: str) -> str | None:
    """从 .env 字节内容中提取指定键的值（跳过注释行）。"""
    for raw in _env_lines(data):
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, _, v = line.partition("=")
        if k.strip() == key:
            return v.strip()
    return None


def _merge_required_env(backup_data: bytes, current_data: bytes | None = None,
                        required_keys: tuple[str, ...] = REQUIRED_ENV_KEYS) -> tuple[bytes, list[str]]:
    """校验备份 .env 的必填键；缺失或为空的键优先用当前 VPS .env 的值补齐。

    返回 (合并后的 .env 字节, 告警列表)。备份已有的有效值不会被覆盖。
    """
    warnings: list[str] = []
    try:
        text = backup_data.decode("utf-8")
    except UnicodeDecodeError:
        return backup_data, ["备份 .env 不是合法 UTF-8，跳过必填键校验"]

    lines = text.splitlines()
    for key in required_keys:
        found_idx = None
        for idx, raw in enumerate(lines):
            line = raw.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            k, _, v = line.partition("=")
            if k.strip() == key:
                found_idx = idx
                if v.strip():
                    break
        has_value = found_idx is not None and lines[found_idx].partition("=")[2].strip() != ""
        if has_value:
            continue
        current_val = _extract_env_value(current_data, key)
        if current_val:
            if found_idx is not None:
                lines[found_idx] = f"{key}={current_val}"
            else:
                lines.append(f"{key}={current_val}")
            warnings.append(f"备份 .env 缺少 {key}，已保留当前 VPS .env 的值")
        else:
            warnings.append(f"备份 .env 缺少必填键 {key}，当前 VPS .env 也无值，请手动检查")

    merged = ("\n".join(lines) + ("\n" if lines else "")).encode("utf-8")
    return merged, warnings


def _config_file_content_check(meta: dict, data: bytes | None) -> tuple[bool, str]:
    """校验下载到的配置文件内容是否与 manifest 元数据一致（大小 + SHA256）。"""
    if data is None:
        return False, "下载失败"
    expected_size = meta.get("size")
    if expected_size and len(data) != int(expected_size):
        return False, f"大小与清单不一致（清单 {expected_size}，实际 {len(data)}）"
    expected_sha = meta.get("sha256")
    if expected_sha:
        actual_sha = sha256_bytes(data)
        if actual_sha != expected_sha:
            return False, f"SHA256 不一致（实际 {actual_sha[:12]}…）"
        return True, "存在、大小与 SHA256 一致"
    return True, "存在且大小一致（清单无 SHA256）"


def _remote_dump(ssh, remote_path: str, timeout: int = 900) -> None:
    """在 VPS 上执行 pg_dump | gzip，严格捕获 pg_dump 退出码。"""
    container = get_vps_container()
    user = get_vps_db_user()
    db = get_vps_db_name()
    inner = (
        "set -o pipefail; "
        f"docker exec {shlex.quote(container)} pg_dump -U {shlex.quote(user)} -d {shlex.quote(db)} "
        "--no-owner --no-privileges --clean --if-exists --encoding=UTF8 "
        f"| gzip -1 > {shlex.quote(remote_path)}"
    )
    rc, out, err = run_remote(ssh, "bash -c " + shlex.quote(inner), timeout=timeout)
    if rc != 0:
        raise RuntimeError(f"pg_dump 失败(rc={rc}): {(err or out)[:400]}")


def _remote_gzip_test(ssh, remote_path: str) -> int:
    rc, out, _ = run_remote(ssh, f"gzip -t {shlex.quote(remote_path)} && stat -c%s {shlex.quote(remote_path)}")
    if rc != 0:
        return 0
    try:
        return int(out.strip().splitlines()[-1])
    except Exception:  # noqa: BLE001
        return 0


def _remote_sha256(ssh, remote_path: str) -> str:
    rc, out, _ = run_remote(ssh, f"sha256sum {shlex.quote(remote_path)}")
    if rc != 0:
        return ""
    return out.split()[0].strip() if out else ""


def _remote_restore_dump(ssh, remote_gz: str, timeout: int = 1800) -> tuple[int, str, str]:
    """单事务恢复：ON_ERROR_STOP + --single-transaction，任何 SQL 错误全部回滚。"""
    container = get_vps_container()
    user = get_vps_db_user()
    db = get_vps_db_name()
    inner = (
        "set -o pipefail; "
        "{ echo \"SET lock_timeout = '30s';\"; gunzip -c " + shlex.quote(remote_gz) + "; } | "
        f"docker exec -i {shlex.quote(container)} psql -U {shlex.quote(user)} -d {shlex.quote(db)} "
        "-v ON_ERROR_STOP=1 --single-transaction -q -o /dev/null"
    )
    return run_remote(ssh, "bash -c " + shlex.quote(inner), timeout=timeout)


def _extract_sql_errors(text: str, limit: int = 8) -> str:
    lines = [l.strip() for l in (text or "").splitlines() if l.strip()]
    errs = [l for l in lines if "error" in l.lower() or "fatal" in l.lower() or "timeout" in l.lower()]
    picked = errs[:limit] if errs else lines[:limit]
    return " | ".join(picked)[:800]


def _count_active_tasks(ssh, log) -> dict:
    sql = (
        "SELECT json_build_object("
        "'run_tasks', (SELECT count(*) FROM public.run_tasks WHERE status IN ('queued','running','stopping')), "
        "'hf_jobs', (SELECT count(*) FROM public.hf_jobs WHERE status = 'processing')"
        ")"
    )
    try:
        return _psql_json(ssh, sql, timeout=30)
    except Exception as e:  # noqa: BLE001
        log(f"  WARN: 检查运行中任务失败（忽略）: {e}")
        return {}


def _prune_snapshots(ssh, snap_dir: str, log) -> None:
    """只保留最近 SNAPSHOT_KEEP 份恢复前快照。"""
    cmd = (
        f"ls -1t {shlex.quote(snap_dir)}/pre_restore_*.sql.gz 2>/dev/null "
        f"| tail -n +{SNAPSHOT_KEEP + 1} | xargs -r rm -f --"
    )
    try:
        run_remote(ssh, f"bash -c {shlex.quote(cmd)}", timeout=60)
    except Exception:  # noqa: BLE001
        pass


def _create_pre_restore_snapshot(ssh, log) -> tuple[str, int]:
    """在 VPS 本地生成恢复前的当前库安全快照，失败则中止恢复。"""
    snap_dir = get_vps_snapshot_dir()
    validate_project_dir(snap_dir)
    rc, _, err = run_remote(ssh, f"mkdir -p {shlex.quote(snap_dir)}")
    if rc != 0:
        raise RuntimeError(f"创建快照目录失败: {err[:200]}")
    ts = timestamp_str()
    snap_path = f"{snap_dir}/pre_restore_{ts}.sql.gz"
    log(f"  生成恢复前安全快照: {snap_path}")
    _remote_dump(ssh, snap_path, timeout=900)
    size = _remote_gzip_test(ssh, snap_path)
    if size <= 0:
        raise RuntimeError("恢复前安全快照生成失败（gzip 校验未通过），已中止恢复，生产库未改动")
    log(f"  OK: 恢复前快照 {format_size(size)}（保留最近 {SNAPSHOT_KEEP} 份）")
    _prune_snapshots(ssh, snap_dir, log)
    return snap_path, size


def _prune_old_backups(keep: int, current_folder: str, log) -> list[str]:
    """清理旧备份，只统计形如 YYYYMMDD_HHMMSS 的正式备份目录。"""
    deleted: list[str] = []
    try:
        folders = [f for f in list_backup_folders() if BUCKET_FOLDER_RE.match(f)]
    except Exception as e:  # noqa: BLE001
        log(f"  WARN: 列出旧备份失败，跳过清理: {e}")
        return deleted
    if len(folders) <= keep:
        log("  无需清理")
        return deleted
    for folder in folders[keep:]:
        if folder == current_folder:
            continue
        delete_backup_folder(folder)
        deleted.append(folder)
        log(f"  删除旧备份: {folder}")
    return deleted


def _relay_host_cfg_path(volume_dir: str) -> str:
    """将容器内 /data/xxx 路径映射为 relay-data 卷在宿主机上的文件路径。"""
    cfg_path = get_vps_relay_config_path()
    rel = cfg_path[len("/data/"):] if cfg_path.startswith("/data/") else os.path.basename(cfg_path)
    return f"{volume_dir.rstrip('/')}/{rel}"


def _read_relay_config(ssh) -> bytes:
    """读取中继运行配置 relay_config.json：优先容器内读取，回退 relay-data 卷文件。"""
    container = get_vps_relay_container()
    cfg_path = get_vps_relay_config_path()
    rc, out, _ = run_remote(
        ssh, f"docker exec {shlex.quote(container)} cat {shlex.quote(cfg_path)}", timeout=30
    )
    if rc == 0 and out.strip():
        return out.encode("utf-8")

    rc, out, _ = run_remote(ssh, "docker volume ls -q 2>/dev/null || true", timeout=30)
    for vol in [v.strip() for v in (out or "").splitlines() if v.strip()]:
        if not (vol == "relay-data" or vol.endswith("_relay-data")):
            continue
        rc2, mp, _ = run_remote(ssh, f"docker volume inspect -f '{{{{.Mountpoint}}}}' {shlex.quote(vol)}")
        if rc2 != 0 or not mp.strip():
            continue
        try:
            data = sftp_read(ssh, _relay_host_cfg_path(mp.strip()))
        except Exception:  # noqa: BLE001
            continue
        if data and data.strip():
            return data
    raise RuntimeError(f"容器 {container} 与 relay-data 卷中都未找到 {cfg_path}")


def _relay_volume_dir(ssh, project_dir: str, log) -> str:
    """定位（不存在则创建）relay-data 卷的宿主机目录。"""
    rc, out, _ = run_remote(ssh, "docker volume ls -q 2>/dev/null || true", timeout=30)
    vols = [v.strip() for v in (out or "").splitlines() if v.strip()]
    target = next((v for v in vols if v == "relay-data" or v.endswith("_relay-data")), "")
    if not target:
        name = Path(project_dir).name.strip().lower().replace(" ", "_") or "audiobook"
        target = f"{name}_relay-data"
        rc, _, err = run_remote(ssh, f"docker volume create {shlex.quote(target)}", timeout=30)
        if rc != 0:
            raise RuntimeError(f"创建 relay-data 卷 {target} 失败: {err[:200]}")
        log(f"  已创建 relay-data 卷: {target}（供中继容器首次启动挂载）")
    rc, mp, err = run_remote(ssh, f"docker volume inspect -f '{{{{.Mountpoint}}}}' {shlex.quote(target)}")
    if rc != 0 or not mp.strip():
        raise RuntimeError(f"无法定位 relay-data 卷 {target} 的目录: {err[:200]}")
    return mp.strip()


def _restore_relay_config(ssh, data: bytes, log, ts: str) -> None:
    """把 relay_config.json 写回中继容器（运行中优先）或 relay-data 卷，并让中继重载。"""
    container = get_vps_relay_container()
    cfg_path = get_vps_relay_config_path()
    remote_tmp = f"/tmp/audiobook_relay_config_{ts}.json"
    try:
        project_dir = validate_project_dir(get_vps_project_dir())
        sftp_write(ssh, remote_tmp, data)
        rc, out, _ = run_remote(
            ssh, f"docker inspect -f '{{{{.State.Running}}}}' {shlex.quote(container)} 2>/dev/null || true"
        )
        running = rc == 0 and out.strip() == "true"
        if running:
            run_remote(
                ssh,
                f"docker exec {shlex.quote(container)} sh -c "
                + shlex.quote(f"cp -p {cfg_path} {cfg_path}.bak_{ts} 2>/dev/null || true"),
            )
            rc, _, err = run_remote(
                ssh, f"docker cp {shlex.quote(remote_tmp)} {shlex.quote(container)}:{cfg_path}"
            )
            if rc != 0:
                raise RuntimeError(f"docker cp 写入 {container}:{cfg_path} 失败: {err[:200]}")
            rc, _, err = run_remote(ssh, f"docker restart {shlex.quote(container)}", timeout=120)
            if rc != 0:
                log(f"  WARN: relay_config.json 已写入但重启中继容器失败: {err[:200]}")
            else:
                log(f"  OK: relay_config.json 已恢复并重启中继容器 {container} 生效")
        else:
            mp = _relay_volume_dir(ssh, project_dir, log)
            host_cfg = _relay_host_cfg_path(mp)
            run_remote(
                ssh,
                f"cp -p {shlex.quote(host_cfg)} {shlex.quote(host_cfg)}.bak_{ts} 2>/dev/null || true",
            )
            rc, _, err = run_remote(
                ssh, f"cp {shlex.quote(remote_tmp)} {shlex.quote(host_cfg)} && chmod 644 {shlex.quote(host_cfg)}"
            )
            if rc != 0:
                raise RuntimeError(f"写入 relay-data 卷 {host_cfg} 失败: {err[:200]}")
            log("  OK: relay_config.json 已写入 relay-data 卷（中继容器启动时自动加载）")
    finally:
        try:
            run_remote(ssh, f"rm -f {shlex.quote(remote_tmp)}")
        except Exception:  # noqa: BLE001
            pass


def _build_files_meta(tmp_dir: Path, names: list[tuple[str, bytes | None]]) -> dict:
    """辅助：为内存中的小文件生成 manifest 条目。"""
    meta = {}
    for name, data in names:
        if data is None:
            continue
        meta[name] = {"size": len(data), "sha256": sha256_bytes(data)}
    return meta


# ═══════════════════════════════════════════════════
# 备份
# ═══════════════════════════════════════════════════

def do_backup(log=print, keep: int | None = None, tmp_dir: str | None = None) -> dict:
    """执行一次完整备份，返回摘要字典；失败抛出 RuntimeError。"""
    _check_config(log)
    try:
        project_dir = validate_project_dir(get_vps_project_dir())
    except ValueError as e:
        raise RuntimeError(str(e))

    keep = int(keep) if keep is not None else get_backup_keep()
    keep = max(1, keep)
    bucket = get_b2_bucket()

    ts = timestamp_str()
    work_dir = Path(tmp_dir or tempfile.gettempdir()) / f"b2_backup_{ts}"
    work_dir.mkdir(parents=True, exist_ok=True)
    dump_local = work_dir / "db_dump.sql.gz"

    log(f"[{ts}] === 开始 B2 备份 ===")
    log(f"  VPS: {get_vps_host()}  数据库: {get_vps_db_name()}  容器: {get_vps_container()}")
    log(f"  B2 Bucket: {bucket}  保留: {keep} 份")

    if not ensure_bucket():
        raise RuntimeError(f"B2 bucket 不可访问（{bucket}），请检查 Endpoint/密钥/Bucket 配置")

    remote_dump = f"/tmp/audiobook_b2_dump_{ts}.sql.gz"
    ssh = None
    uploaded_keys: list[str] = []
    try:
        log("连接 SSH ...")
        try:
            ssh = ssh_connect()
        except Exception as e:  # noqa: BLE001
            raise RuntimeError(f"SSH 连接失败: {e}")
        log("SSH 连接成功")

        # 1) 导出数据库（pipefail 捕获 pg_dump 真实退出码）
        log("\n--- 1/4 导出数据库 ---")
        _remote_dump(ssh, remote_dump)
        remote_size = _remote_gzip_test(ssh, remote_dump)
        if remote_size <= 0:
            raise RuntimeError("远端 dump 校验失败（文件为空或 gzip 损坏）")
        log(f"  OK: 远端 dump {format_size(remote_size)}")

        log("  下载中 ...")
        sftp_get_file(ssh, remote_dump, str(dump_local))
        log(f"  OK: 已下载 ({format_size(dump_local.stat().st_size)})")

        # 2) 完整性校验
        log("\n--- 2/4 校验备份完整性 ---")
        info = inspect_dump_file(str(dump_local))
        if not info["ok"]:
            raise RuntimeError(f"备份文件校验失败: {info['error']}")
        log(f"  OK: gzip/SQL 校验通过，共 {len(info['tables'])} 张表，解压后 {format_size(info['uncompressed_size'])}")
        log(f"  SHA256: {info['sha256']}")

        # 3) 收集数据库统计 + 配置文件
        log("\n--- 3/4 收集元数据与配置文件 ---")
        db_summary = _collect_db_summary(ssh, log)
        counts = db_summary.get("table_counts") or {}
        if counts:
            log(f"  books={counts.get('books', '?')}  chapters={counts.get('audiobook_chapters', '?')}  "
                f"global_settings={counts.get('global_settings', '?')}")

        config_bytes: dict[str, bytes] = {}
        config_errors: dict[str, str] = {}
        for name in (".env", "docker-compose.yml", "b2_schedule.json"):
            rel_path = CONFIG_BACKUP_RELPATHS.get(name, name)
            try:
                data = sftp_read(ssh, f"{project_dir}/{rel_path}")
                config_bytes[name] = data
                log(f"  OK: {name} ({format_size(len(data))})")
            except Exception as e:  # noqa: BLE001
                config_errors[name] = str(e)
                log(f"  WARN: 读取 {name} 失败: {e}")
        try:
            relay_data = _read_relay_config(ssh)
            config_bytes["relay_config.json"] = relay_data
            log(f"  OK: relay_config.json ({format_size(len(relay_data))})")
        except Exception as e:  # noqa: BLE001
            config_errors["relay_config.json"] = str(e)
            log(f"  WARN: 读取 relay_config.json 失败: {e}")

        git_commit = _remote_git_commit(ssh, project_dir, log)
        applied_migrations = _collect_applied_migrations(ssh, log)
        if git_commit:
            log(f"  OK: 源码版本 {git_commit[:12]}")
        if applied_migrations:
            log(f"  OK: 已应用迁移 {len(applied_migrations)} 个（最新 {applied_migrations[-1]}）")

        # 4) 上传（manifest 最后上传，作为备份完整的提交标志）
        log("\n--- 4/4 上传到 Backblaze B2 ---")
        dump_key = f"{ts}/db_dump.sql.gz"
        if not upload_file_to_b2(dump_key, str(dump_local), "application/gzip"):
            raise RuntimeError("上传 db_dump.sql.gz 失败")
        uploaded_keys.append(dump_key)
        log(f"  OK: db_dump.sql.gz ({format_size(info['size'])})")

        for name, data in config_bytes.items():
            key = f"{ts}/{name}"
            content_type = "text/yaml" if name == "docker-compose.yml" else "text/plain"
            if upload_to_b2(key, data, content_type):
                uploaded_keys.append(key)
                log(f"  OK: {name} ({format_size(len(data))})")
            else:
                config_errors[name] = "upload failed"
                log(f"  WARN: 上传 {name} 失败")

        manifest = {
            "manifest_version": BACKUP_VERSION,
            "backup_id": ts,
            "created_at": datetime.now(timezone.utc).isoformat(),
            "created_ts": int(time.time()),
            "source": {
                "vps_host": get_vps_host(),
                "db_name": get_vps_db_name(),
                "container": get_vps_container(),
                "project_dir": project_dir,
                "git_commit": git_commit,
            },
            "dump": {
                "filename": "db_dump.sql.gz",
                "size": info["size"],
                "uncompressed_size": info["uncompressed_size"],
                "sha256": info["sha256"],
                "gzip": True,
                "format": "pg_dump plain SQL (--clean --if-exists) gzip",
                "tables": info["tables"],
                "table_count": len(info["tables"]),
                "has_terminator": info["has_terminator"],
            },
            "config_files": _build_files_meta(
                work_dir,
                [(n, config_bytes.get(n)) for n in CONFIG_BACKUP_NAMES],
            ),
            "missing_config_files": config_errors,
            "db": {
                "server_version": db_summary.get("server_version", ""),
                "db_size_bytes": int(db_summary.get("db_size_bytes") or 0),
                "table_counts": counts,
                "applied_migrations": applied_migrations,
            },
        }
        manifest_bytes = json.dumps(manifest, ensure_ascii=False, indent=2).encode("utf-8")
        manifest_key = f"{ts}/manifest.json"
        if not upload_to_b2(manifest_key, manifest_bytes, "application/json"):
            raise RuntimeError("上传 manifest.json 失败")
        uploaded_keys.append(manifest_key)
        log("  OK: manifest.json")

        # 清理旧备份
        log(f"\n=== 清理旧备份 (保留最近 {keep} 份) ===")
        _prune_old_backups(keep, ts, log)

        log("\n=== 备份完成 ===")
        log(f"  备份 ID: {ts}")
        log(f"  B2 路径: {bucket}/{ts}/")
        log(f"  数据库 dump: {format_size(info['size'])}  SHA256={info['sha256'][:16]}…")
        log(f"  配置文件: {', '.join(config_bytes.keys()) or '(无)'}")

        return {
            "folder": ts,
            "bucket": bucket,
            "dump_size": info["size"],
            "sha256": info["sha256"],
            "manifest": manifest,
        }
    except Exception:
        # 任一步失败：清理本次已上传对象，避免留下“半成品备份”
        if uploaded_keys:
            log("清理本次上传的残留文件 ...")
            delete_backup_folder(ts)
        raise
    finally:
        if ssh is not None:
            try:
                run_remote(ssh, f"rm -f {shlex.quote(remote_dump)}")
            except Exception:  # noqa: BLE001
                pass
            ssh.close()
        shutil.rmtree(work_dir, ignore_errors=True)


# ═══════════════════════════════════════════════════
# 校验已有备份
# ═══════════════════════════════════════════════════

def verify_backup(log=print, folder: str | None = None, tmp_dir: str | None = None) -> dict:
    """下载并校验指定备份（不触碰 VPS/数据库）。返回 {ok, checks, ...}。"""
    _check_config(log)
    folder = _resolve_folder(folder, log, need_db=True)

    ts = timestamp_str()
    work_dir = Path(tmp_dir or tempfile.gettempdir()) / f"b2_verify_{ts}"
    work_dir.mkdir(parents=True, exist_ok=True)
    dump_local = work_dir / "db_dump.sql.gz"

    checks: list[dict] = []
    try:
        log(f"=== 校验备份: {folder} ===")
        objects = _list_folder_objects(folder)
        names = {o["key"].split("/")[-1]: o["size"] for o in objects if "/" in o["key"]}
        log(f"  文件: {', '.join(f'{k}({format_size(v)})' for k, v in names.items())}")

        checks.append({"name": "备份目录非空", "ok": bool(names), "detail": f"{len(names)} 个文件"})
        if not names:
            raise RuntimeError(f"备份 {folder} 中没有文件")

        manifest = None
        if "manifest.json" in names:
            manifest = parse_manifest(download_from_b2(f"{folder}/manifest.json"))
            checks.append({"name": "manifest.json 可解析", "ok": manifest is not None,
                           "detail": "清单存在" if manifest else "内容无法解析"})
        else:
            checks.append({"name": "manifest.json 存在", "ok": False, "detail": "旧版备份无清单，仅能做基础校验"})

        has_dump = "db_dump.sql.gz" in names
        checks.append({"name": "存在 db_dump.sql.gz", "ok": has_dump, "detail": format_size(names.get("db_dump.sql.gz", 0))})
        info = None
        if has_dump:
            log("  下载 db_dump.sql.gz ...")
            if not download_file_from_b2(f"{folder}/db_dump.sql.gz", str(dump_local)):
                checks.append({"name": "下载备份文件", "ok": False, "detail": "下载失败"})
            else:
                log("  校验 gzip 与 SQL 结构 ...")
                info = inspect_dump_file(str(dump_local))
                checks.append({"name": "gzip CRC 与 SQL 结构完整", "ok": bool(info["ok"]),
                               "detail": info["error"] or f"{len(info['tables'])} 张表，含结束标记"})
                if manifest:
                    md = manifest.get("dump") or {}
                    sha_ok = (not md.get("sha256")) or (md["sha256"] == info["sha256"])
                    size_ok = (not md.get("size")) or (int(md["size"]) == info["size"])
                    checks.append({"name": "SHA256 与清单一致", "ok": sha_ok,
                                   "detail": f"{info['sha256'][:16]}…"})
                    checks.append({"name": "文件大小与清单一致", "ok": size_ok,
                                   "detail": f"{info['size']} bytes"})
                    cfg_meta = manifest.get("config_files") or {}
                    for cname, meta in cfg_meta.items():
                        if cname not in names:
                            ok_cfg, detail_cfg = False, "缺失"
                        elif meta.get("size") and names[cname] != int(meta["size"]):
                            ok_cfg, detail_cfg = False, (
                                f"大小与清单不一致（清单 {meta['size']}，对象 {names[cname]}）"
                            )
                        else:
                            log(f"  下载配置文件 {cname} 校验 SHA256 ...")
                            cfg_data = download_from_b2(f"{folder}/{cname}")
                            ok_cfg, detail_cfg = _config_file_content_check(meta, cfg_data)
                        checks.append({"name": f"配置文件 {cname}", "ok": ok_cfg, "detail": detail_cfg})
        ok = all(c["ok"] for c in checks if not c["name"].startswith("manifest.json 存在"))
        log("\n=== 校验结果 ===")
        for c in checks:
            log(f"  [{'OK' if c['ok'] else 'FAIL'}] {c['name']}: {c['detail']}")
        log(f"  总体: {'通过，可用于恢复' if ok else '未通过'}")
        return {
            "ok": ok, "folder": folder, "checks": checks,
            "manifest": manifest, "dump_sha256": info["sha256"] if info else "",
        }
    finally:
        shutil.rmtree(work_dir, ignore_errors=True)


# ═══════════════════════════════════════════════════
# 恢复
# ═══════════════════════════════════════════════════

def _list_folder_objects(folder: str) -> list[dict]:
    from common import list_b2_objects_strict
    return [o for o in list_b2_objects_strict(prefix=f"{folder}/") if "/" in o["key"]]


def _resolve_folder(folder: str | None, log, need_db: bool = True) -> str:
    folders = list_backup_folders()
    if not folders:
        raise RuntimeError("B2 中没有备份")
    if folder:
        folder = validate_folder_name(folder)
        if folder not in folders:
            raise RuntimeError(f"备份 {folder} 不存在，可用: {', '.join(folders)}")
        return folder
    # 未指定：选择最新的一份可用备份（优先带 db_dump 的）
    for f in folders:
        files = {o["key"].split("/")[-1] for o in _list_folder_objects(f) if "/" in o["key"]}
        if (need_db and "db_dump.sql.gz" in files) or (not need_db and (".env" in files or "docker-compose.yml" in files)):
            return f
    raise RuntimeError("B2 中没有可用的完整备份（旧备份缺少 db_dump.sql.gz）")


def _repo_compose_bytes() -> bytes | None:
    """当前代码仓库内的 docker-compose.yml 内容（用于防止旧备份回退 compose）。"""
    path = Path(__file__).resolve().parent.parent / "docker-compose.yml"
    try:
        return path.read_bytes() if path.is_file() else None
    except OSError:
        return None


def _restore_config_files(ssh, folder: str, project_dir: str, log,
                          config_files: dict[str, bytes],
                          warnings: list[str] | None = None) -> list[str]:
    """将 .env / b2_schedule.json 原子写回 VPS，并保留 .bak_<ts> 备份。

    - docker-compose.yml 以仓库版本为准：与仓库一致则不覆盖；不一致则保留仓库版本并告警
    - .env 校验必填键，备份缺失的键用当前 VPS .env 补齐
    """
    restored: list[str] = []
    ts = timestamp_str()
    warn_list = warnings if warnings is not None else []
    for name, data in config_files.items():
        rel_path = CONFIG_BACKUP_RELPATHS.get(name, name)
        remote_path = f"{project_dir}/{rel_path}"
        backup_path = f"{remote_path}.bak_{ts}"
        tmp_path = f"{remote_path}.tmp_{ts}"

        if name == "docker-compose.yml":
            repo_data = _repo_compose_bytes()
            if repo_data is not None:
                if repo_data.strip() != data.strip():
                    msg = "备份 docker-compose.yml 与当前仓库版本不一致，已保留仓库版本（不覆盖）"
                    log(f"  WARN: {msg}")
                    warn_list.append(msg)
                else:
                    log("  OK: docker-compose.yml 与当前仓库一致，无需覆盖")
                continue

        if name == ".env":
            current_env = None
            try:
                current_env = sftp_read(ssh, f"{project_dir}/.env")
            except Exception:  # noqa: BLE001
                current_env = None
            data, env_warnings = _merge_required_env(data, current_env)
            for w in env_warnings:
                log(f"  WARN: {w}")
                warn_list.append(w)

        parent_dir = remote_path.rsplit("/", 1)[0] if "/" in remote_path else "."
        rc, _, err = run_remote(ssh, f"mkdir -p {shlex.quote(parent_dir)}")
        if rc != 0:
            raise RuntimeError(f"创建目录 {parent_dir} 失败: {err[:200]}")
        run_remote(ssh, f"cp -p {shlex.quote(remote_path)} {shlex.quote(backup_path)} 2>/dev/null || true")
        sftp_write(ssh, tmp_path, data)
        rc, _, err = run_remote(ssh, f"mv -f {shlex.quote(tmp_path)} {shlex.quote(remote_path)}")
        if rc != 0:
            raise RuntimeError(f"写入 {remote_path} 失败: {err[:200]}")
        restored.append(name)
        if rel_path != name:
            log(f"  OK: {name} 已恢复（→ {rel_path}，旧文件备份为 {rel_path}.bak_{ts}）")
        else:
            log(f"  OK: {name} 已恢复（旧文件备份为 {name}.bak_{ts}）")
    return restored


def _run_migrations_on_vps(ssh, log) -> list[str] | None:
    """恢复数据库后在 VPS 上即时执行未应用的版本化迁移。

    优先通过运行中的 Web 容器执行（与 Web 启动同一份 backend.migrations 代码）；
    容器不存在（如冷恢复部署前）返回 None，由后续 Web 启动时自动执行。
    """
    container = get_vps_web_container()
    rc, out, _ = run_remote(
        ssh,
        f"docker inspect -f '{{{{.State.Running}}}}' {shlex.quote(container)} 2>/dev/null || true",
        timeout=30,
    )
    if rc != 0 or (out or "").strip() != "true":
        log(f"  INFO: Web 容器 {container} 未运行，跳过即时迁移（Web 启动时会自动执行 migrations/）")
        return None

    script = (
        "import json; "
        "from backend.migrations import run_migrations; "
        "print('MIGRATIONS_RESULT=' + json.dumps(run_migrations(), ensure_ascii=False))"
    )
    rc, out, err = run_remote(
        ssh,
        f"docker exec {shlex.quote(container)} python -c {shlex.quote(script)}",
        timeout=180,
    )
    if rc != 0:
        detail = _extract_sql_errors(err or out)
        raise RuntimeError(f"恢复后数据库迁移失败: {detail}")
    applied: list[str] = []
    found_result = False
    for line in (out or "").splitlines():
        if line.startswith("MIGRATIONS_RESULT="):
            found_result = True
            try:
                result = json.loads(line[len("MIGRATIONS_RESULT="):])
                applied = [str(v) for v in (result.get("applied") or [])]
            except Exception:  # noqa: BLE001
                raise RuntimeError(f"恢复后数据库迁移结果无法解析: {line[:200]}")
    if not found_result:
        raise RuntimeError(
            f"恢复后数据库迁移未返回结果（MIGRATIONS_RESULT 缺失）: {(out or err or '').strip()[:200]}"
        )
    log(f"  OK: 数据库迁移已对齐当前代码（本次新应用 {len(applied)} 个: {', '.join(applied) or '无'}）")
    return applied


def do_restore(
    log=print,
    folder: str | None = None,
    db_only: bool = False,
    config_only: bool = False,
    force: bool = False,
    tmp_dir: str | None = None,
) -> dict:
    """从 B2 恢复备份到 VPS。返回摘要；失败抛出 RuntimeError。"""
    if db_only and config_only:
        raise RuntimeError("db_only 与 config_only 不能同时使用")
    _check_config(log)

    folder = _resolve_folder(folder, log, need_db=not config_only)
    log(f"=== 开始恢复备份: {folder} ===")
    log(f"  模式: {'仅数据库' if db_only else '仅配置文件' if config_only else '数据库 + 配置文件'}")

    ts = timestamp_str()
    work_dir = Path(tmp_dir or tempfile.gettempdir()) / f"b2_restore_{ts}"
    work_dir.mkdir(parents=True, exist_ok=True)
    dump_local = work_dir / "db_dump.sql.gz"

    summary: dict = {
        "folder": folder, "db_restored": False, "config_restored": [],
        "pre_restore_snapshot": "", "table_counts": {}, "warnings": [],
        "migrations": [],
    }

    try:
        objects = _list_folder_objects(folder)
        names = {o["key"].split("/")[-1]: o["size"] for o in objects if "/" in o["key"]}
        if not names:
            raise RuntimeError(f"备份 {folder} 中没有文件")

        # 读取清单（旧备份可能没有，允许降级但日志警告）
        manifest = None
        if "manifest.json" in names:
            manifest = parse_manifest(download_from_b2(f"{folder}/manifest.json"))
        if manifest is None:
            summary["warnings"].append("备份无 manifest.json（旧版备份），将执行基础完整性校验")
            log("  WARN: 备份无 manifest.json，执行基础完整性校验（gzip + SQL 结构）")
        elif not config_only:
            backup_migrations = ((manifest.get("db") or {}).get("applied_migrations") or [])
            for w in _migration_compat_warnings(backup_migrations):
                log(f"  WARN: {w}")
                summary["warnings"].append(w)

        # 下载并校验 dump —— 校验不通过绝不触碰生产库
        dump_info = None
        if not config_only:
            if "db_dump.sql.gz" not in names:
                raise RuntimeError("备份中没有 db_dump.sql.gz，无法恢复数据库")
            log("\n--- 1/5 下载并校验备份文件 ---")
            log(f"  下载 db_dump.sql.gz ({format_size(names['db_dump.sql.gz'])}) ...")
            if not download_file_from_b2(f"{folder}/db_dump.sql.gz", str(dump_local)):
                raise RuntimeError("从 B2 下载 db_dump.sql.gz 失败，已中止（生产库未改动）")

            log("  校验 SHA256 / gzip / SQL 结构 ...")
            dump_info = inspect_dump_file(str(dump_local))
            if not dump_info["ok"]:
                raise RuntimeError(f"备份文件校验失败，已中止恢复（生产库未改动）: {dump_info['error']}")
            if manifest:
                md = manifest.get("dump") or {}
                if md.get("sha256") and md["sha256"] != dump_info["sha256"]:
                    raise RuntimeError("备份文件 SHA256 与清单不一致，备份可能已损坏，已中止（生产库未改动）")
                if md.get("size") and int(md["size"]) != dump_info["size"]:
                    raise RuntimeError("备份文件大小与清单不一致，已中止（生产库未改动）")
            log(f"  OK: {len(dump_info['tables'])} 张表，SHA256 {dump_info['sha256'][:16]}…")

        # 配置文件内容
        config_files: dict[str, bytes] = {}
        if not db_only:
            for name in CONFIG_BACKUP_NAMES:
                if name in names:
                    data = download_from_b2(f"{folder}/{name}")
                    if data is not None:
                        config_files[name] = data
            if not config_files:
                log("  WARN: 备份中没有 .env / docker-compose.yml / relay_config.json / b2_schedule.json，跳过配置文件恢复")
                summary["warnings"].append("备份中没有配置文件")

        # 连接 SSH 执行
        log("\n--- 2/5 连接 VPS ---")
        try:
            ssh = ssh_connect()
        except Exception as e:  # noqa: BLE001
            raise RuntimeError(f"SSH 连接失败: {e}")
        try:
            log("  SSH 连接成功")

            # 运行中任务检查
            if not config_only:
                active = _count_active_tasks(ssh, log)
                n_run = int(active.get("run_tasks", 0) or 0)
                n_hf = int(active.get("hf_jobs", 0) or 0)
                if (n_run or n_hf) and not force:
                    raise RuntimeError(
                        f"检测到运行中的任务（run_tasks={n_run}, hf_jobs={n_hf}），"
                        "恢复会覆盖数据且与运行中任务冲突。请先停止任务后重试，或勾选「强制恢复」。"
                    )
                if n_run or n_hf:
                    log(f"  WARN: 强制恢复，忽略运行中任务（run_tasks={n_run}, hf_jobs={n_hf}）")
                    summary["warnings"].append(f"强制恢复时有运行中任务: run_tasks={n_run}, hf_jobs={n_hf}")

            # 恢复数据库
            if not config_only and dump_info is not None:
                log("\n--- 3/5 恢复数据库 ---")
                snap_path, snap_size = _create_pre_restore_snapshot(ssh, log)
                summary["pre_restore_snapshot"] = snap_path

                remote_gz = f"/tmp/audiobook_restore_{ts}.sql.gz"
                remote_log = f"/tmp/audiobook_restore_{ts}.log"
                try:
                    log("  上传备份到 VPS ...")
                    sftp_put_file(ssh, remote_gz, str(dump_local))
                    remote_sha = _remote_sha256(ssh, remote_gz)
                    if remote_sha != dump_info["sha256"]:
                        raise RuntimeError("上传到 VPS 的备份文件校验不一致，已中止恢复（生产库未改动）")
                    log(f"  OK: 上传完成并校验 SHA256 一致 ({format_size(dump_info['size'])})")

                    log("  执行单事务恢复（失败将自动回滚）...")
                    t0 = time.time()
                    rc, out, err = _remote_restore_dump(ssh, remote_gz)
                    elapsed = time.time() - t0
                    if rc != 0:
                        msg = _extract_sql_errors(err or out)
                        raise RuntimeError(
                            f"数据库恢复失败（耗时 {elapsed:.0f}s，事务已自动回滚，生产库保持原样）: {msg}"
                        )
                    log(f"  OK: 数据库恢复完成（耗时 {elapsed:.0f}s）")
                    summary["db_restored"] = True

                    # 恢复后校验
                    log("\n--- 4/5 恢复后数据校验 ---")
                    after = _collect_db_summary(ssh, log)
                    after_counts = after.get("table_counts") or {}
                    expected = ((manifest or {}).get("db") or {}).get("table_counts") or {}
                    critical_bad = []
                    for table in KEY_TABLES:
                        actual = after_counts.get(table)
                        exp = expected.get(table)
                        if exp is not None:
                            ok = actual == exp
                            mark = "OK" if ok else "MISMATCH"
                            log(f"  [{mark}] {table}: 备份={exp}  恢复后={actual}")
                            if not ok and table in CRITICAL_TABLES and exp > 0 and (actual is None or actual == 0):
                                critical_bad.append(f"{table}(备份={exp},恢复后={actual})")
                        elif actual is not None:
                            log(f"  [INFO] {table}: 恢复后={actual}（备份无清单，无法对比）")
                            if table in CRITICAL_TABLES and actual == 0:
                                critical_bad.append(f"{table}(恢复后=0)")
                    summary["table_counts"] = after_counts

                    if critical_bad:
                        log(f"  FAIL: 核心表校验异常: {', '.join(critical_bad)}，尝试用恢复前快照自动回滚 ...")
                        rc2, out2, err2 = _remote_restore_dump(ssh, snap_path)
                        if rc2 != 0:
                            raise RuntimeError(
                                f"恢复后核心表校验失败（{', '.join(critical_bad)}），且自动回滚失败: "
                                f"{_extract_sql_errors(err2 or out2)}。请手动使用快照恢复: {snap_path}"
                            )
                        raise RuntimeError(
                            f"恢复后核心表校验失败（{', '.join(critical_bad)}），已自动回滚到恢复前快照: {snap_path}"
                        )
                    log("  数据校验通过")

                    # 恢复旧备份时，需补齐备份之后新增的迁移（新表/新列）；
                    # 迁移失败（如旧数据不满足新唯一约束）按恢复失败处理并自动回滚到恢复前快照
                    log("\n--- 恢复后数据库迁移 ---")
                    try:
                        summary["migrations"] = _run_migrations_on_vps(ssh, log) or []
                    except Exception as e:  # noqa: BLE001
                        log(f"  FAIL: {e}，尝试用恢复前快照自动回滚 ...")
                        rc2, out2, err2 = _remote_restore_dump(ssh, snap_path)
                        if rc2 != 0:
                            raise RuntimeError(
                                f"恢复后数据库迁移失败（{e}），且自动回滚失败: "
                                f"{_extract_sql_errors(err2 or out2)}。请手动使用快照恢复: {snap_path}"
                            ) from e
                        raise RuntimeError(
                            f"恢复后数据库迁移失败（{e}），已自动回滚到恢复前快照: {snap_path}"
                        ) from e
                    if summary["migrations"]:
                        after_mig = _collect_db_summary(ssh, log)
                        summary["table_counts"] = after_mig.get("table_counts") or summary["table_counts"]
                finally:
                    try:
                        run_remote(ssh, f"rm -f {shlex.quote(remote_gz)} {shlex.quote(remote_log)}")
                    except Exception:  # noqa: BLE001
                        pass

            # 恢复配置文件
            if not db_only and config_files:
                log("\n--- 5/5 恢复配置文件 ---")
                try:
                    project_dir = validate_project_dir(get_vps_project_dir())
                except ValueError as e:
                    raise RuntimeError(str(e))
                restored = []
                relay_cfg = config_files.pop("relay_config.json", None)
                if config_files:
                    restored = _restore_config_files(
                        ssh, folder, project_dir, log, config_files, summary["warnings"]
                    )
                if relay_cfg is not None:
                    _restore_relay_config(ssh, relay_cfg, log, ts)
                    restored.append("relay_config.json")
                summary["config_restored"] = restored
                log("  注意: .env 变更需重启 Web 服务后生效（docker-compose.yml 以仓库版本为准）")
                log(f"    cd {project_dir} && docker compose up -d --force-recreate web")

            log("\n=== 恢复完成 ===")
            log(f"  备份: {folder}")
            if summary["db_restored"]:
                log(f"  恢复前快照: {snap_path}")
            if summary["config_restored"]:
                log(f"  已恢复配置: {', '.join(summary['config_restored'])}")
            return summary
        finally:
            ssh.close()
    finally:
        shutil.rmtree(work_dir, ignore_errors=True)
