#!/usr/bin/env python3
"""B2 云备份 — 共享工具模块。

包含: 配置加载、SSH 工具、Backblaze B2 S3 兼容 API、文件校验工具。
被 backup.py / restore.py / ops.py / Web API 共同引用。

配置优先级: init_config() 运行时注入 > os.environ > supabase_backup/.env > 默认值
"""

from __future__ import annotations

import os
import sys
import io
import re
import json
import gzip
import time
import hashlib
import paramiko
from pathlib import Path
from datetime import datetime

# ═══════════════════════════════════════════
# 路径
# ═══════════════════════════════════════════

SCRIPT_DIR = Path(__file__).resolve().parent
PROJECT_DIR = SCRIPT_DIR.parent

# ═══════════════════════════════════════════
# 配置加载
# ═══════════════════════════════════════════

_runtime_config: dict = {}
_dotenv_loaded = False


def _load_dotenv() -> None:
    """从 supabase_backup/.env 加载配置到 os.environ（不覆盖已有环境变量）。

    Web 服务通过 init_config() 注入配置，不会走到这里；
    CLI 直接运行 backup.py / restore.py 时自动读取同目录 .env。
    """
    global _dotenv_loaded
    if _dotenv_loaded:
        return
    _dotenv_loaded = True
    env_file = SCRIPT_DIR / ".env"
    if not env_file.is_file():
        return
    try:
        for raw in env_file.read_text(encoding="utf-8").splitlines():
            line = raw.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, _, value = line.partition("=")
            key = key.strip()
            value = value.strip().strip('"').strip("'")
            if key and key not in os.environ:
                os.environ[key] = value
    except Exception as e:  # noqa: BLE001
        print(f"WARN: 读取 .env 失败: {e}", flush=True)


def init_config(config: dict):
    """注入运行时配置。

    用于 Web API 调用时绕过 .env 文件，直接从 DB 传入配置。

    Args:
        config: 配置字典，键名与模块变量名一致，如 {"B2_ENDPOINT": "...", ...}
    """
    _runtime_config.clear()
    _runtime_config.update(config)


def _cfg(key: str, default: str = "") -> str:
    """读取配置：运行时注入 > 环境变量 / .env > 默认值。"""
    if key in _runtime_config and _runtime_config[key] not in (None, ""):
        return str(_runtime_config[key])
    _load_dotenv()
    return os.environ.get(key, default)


def _cfg_int(key: str, default: int = 0) -> int:
    val = _cfg(key, str(default))
    try:
        return int(val)
    except (ValueError, TypeError):
        return default


def _cfg_float(key: str, default: float = 0.0) -> float:
    val = _cfg(key, str(default))
    try:
        return float(val)
    except (ValueError, TypeError):
        return default


# ═══════════════════════════════════════════
# 配置访问（通过 _cfg 获取）
# ═══════════════════════════════════════════

def get_vps_host() -> str:
    return _cfg("VPS_HOST", "")

def get_vps_port() -> int:
    return _cfg_int("VPS_PORT", 22)

def get_vps_user() -> str:
    return _cfg("VPS_USER", "root")

def get_vps_pass() -> str:
    return _cfg("VPS_PASS", "")

def get_vps_container() -> str:
    return _cfg("VPS_CONTAINER", "audiobook_postgres")

def get_vps_db_user() -> str:
    return _cfg("VPS_DB_USER", "audiobook_app")

def get_vps_db_name() -> str:
    return _cfg("VPS_DB_NAME", "audiobook")

def get_vps_project_dir() -> str:
    return _cfg("VPS_PROJECT_DIR", "/root/audiobook")

def get_vps_snapshot_dir() -> str:
    """VPS 上恢复前安全快照的存放目录。"""
    return _cfg("VPS_SNAPSHOT_DIR", "/root/audiobook_restore_snapshots")

def get_vps_web_container() -> str:
    """Web 服务容器名（恢复后即时执行数据库迁移用）。"""
    return _cfg("VPS_WEB_CONTAINER", "audiobook_web")

def get_vps_relay_container() -> str:
    """HF 中继调度器容器名。"""
    return _cfg("VPS_RELAY_CONTAINER", "hf-vps-relay")

def get_vps_relay_config_path() -> str:
    """容器内中继配置文件路径（位于 /data 卷挂载点下）。"""
    return _cfg("VPS_RELAY_CONFIG_PATH", "/data/relay_config.json")

def get_b2_endpoint() -> str:
    return _cfg("B2_ENDPOINT", "")

def get_b2_key_id() -> str:
    return _cfg("B2_ACCESS_KEY_ID", "")

def get_b2_key_secret() -> str:
    return _cfg("B2_SECRET_ACCESS_KEY", "")

def get_b2_bucket() -> str:
    return _cfg("B2_BUCKET", "audiobook-backups")

def get_backup_keep() -> int:
    return _cfg_int("BACKUP_KEEP", 7)

def get_backup_interval_hours() -> float:
    return _cfg_float("BACKUP_INTERVAL_HOURS", 24)


def missing_b2_keys() -> list[str]:
    missing = []
    if not get_b2_endpoint():
        missing.append("B2_ENDPOINT")
    if not get_b2_key_id():
        missing.append("B2_ACCESS_KEY_ID")
    if not get_b2_key_secret():
        missing.append("B2_SECRET_ACCESS_KEY")
    return missing


def missing_vps_keys() -> list[str]:
    if not get_vps_pass():
        return ["VPS_PASS"]
    return []


def check_b2_config() -> bool:
    """检查 B2 配置是否完整。"""
    missing = missing_b2_keys()
    if missing:
        print(f"ERROR: 未配置 {', '.join(missing)}", flush=True)
        return False
    return True


def check_vps_config() -> bool:
    """检查 VPS SSH 配置是否完整。"""
    missing = missing_vps_keys()
    if missing:
        print(f"ERROR: 未配置 {', '.join(missing)}", flush=True)
        return False
    return True


def validate_project_dir(path: str) -> str:
    """校验项目目录为安全的绝对路径（防止路径穿越/注入）。"""
    if not path or not isinstance(path, str):
        raise ValueError("VPS_PROJECT_DIR 未配置")
    if not path.startswith("/") or ".." in path.split("/") or re.search(r"[;&|`$<>\"'\\\s]", path):
        raise ValueError(f"VPS_PROJECT_DIR 非法: {path!r}")
    return path.rstrip("/") or "/"


def validate_folder_name(folder: str) -> str:
    """校验备份文件夹名只包含安全字符。"""
    if not folder or not re.fullmatch(r"[A-Za-z0-9_.-]{1,80}", folder):
        raise ValueError(f"备份文件夹名非法: {folder!r}")
    return folder


# ═══════════════════════════════════════════
# SSH 工具
# ═══════════════════════════════════════════

def ssh_connect() -> paramiko.SSHClient:
    """连接 VPS SSH，返回 SSHClient。"""
    ssh = paramiko.SSHClient()
    ssh.set_missing_host_key_policy(paramiko.AutoAddPolicy())
    ssh.connect(
        get_vps_host(),
        port=get_vps_port(),
        username=get_vps_user(),
        password=get_vps_pass(),
        timeout=15,
    )
    return ssh


def run_remote(ssh: paramiko.SSHClient, cmd: str, timeout: int = 300) -> tuple[int, str, str]:
    """执行远程命令，返回 (exit_code, stdout, stderr)。"""
    stdin, stdout, stderr = ssh.exec_command(cmd, timeout=timeout)
    exit_code = stdout.channel.recv_exit_status()
    out = stdout.read().decode("utf-8", errors="replace").strip()
    err = stderr.read().decode("utf-8", errors="replace").strip()
    return exit_code, out, err


def sftp_read(ssh: paramiko.SSHClient, remote_path: str) -> bytes:
    """通过 SFTP 读取远程文件内容（仅用于小文件）。"""
    sftp = ssh.open_sftp()
    try:
        with sftp.open(remote_path, "rb") as f:
            return f.read()
    finally:
        sftp.close()


def sftp_write(ssh: paramiko.SSHClient, remote_path: str, data: bytes):
    """通过 SFTP 写入远程文件。"""
    sftp = ssh.open_sftp()
    try:
        with sftp.open(remote_path, "wb") as f:
            f.write(data)
    finally:
        sftp.close()


def sftp_put_file(ssh: paramiko.SSHClient, remote_path: str, local_path: str):
    """通过 SFTP 上传本地文件（流式，不占内存）。"""
    sftp = ssh.open_sftp()
    try:
        sftp.put(local_path, remote_path)
    finally:
        sftp.close()


def sftp_get_file(ssh: paramiko.SSHClient, remote_path: str, local_path: str):
    """通过 SFTP 下载远程文件到本地（流式，不占内存）。"""
    sftp = ssh.open_sftp()
    try:
        sftp.get(remote_path, local_path)
    finally:
        sftp.close()


# ═══════════════════════════════════════════
# Backblaze B2 S3 兼容 API
# ═══════════════════════════════════════════

def _get_s3_client():
    """创建 boto3 S3 客户端 (B2 S3 兼容 API)。"""
    import boto3
    from botocore.config import Config

    return boto3.client(
        "s3",
        endpoint_url=f"https://{get_b2_endpoint()}",
        aws_access_key_id=get_b2_key_id(),
        aws_secret_access_key=get_b2_key_secret(),
        config=Config(
            connect_timeout=30,
            read_timeout=600,
            retries={"max_attempts": 3},
        ),
    )


def ensure_bucket() -> bool:
    """确保 bucket 存在。B2 中 bucket 需在网页端创建，这里仅检查是否存在。"""
    try:
        s3 = _get_s3_client()
        s3.head_bucket(Bucket=get_b2_bucket())
        return True
    except Exception as e:
        err_str = str(e)
        bucket = get_b2_bucket()
        if "404" in err_str or "NoSuchBucket" in err_str:
            print(f"  ERROR: B2 bucket '{bucket}' 不存在，请在 B2 网页端创建", flush=True)
        elif "403" in err_str or "AccessDenied" in err_str:
            print(f"  ERROR: 无权访问 B2 bucket '{bucket}'，请检查密钥权限", flush=True)
        else:
            print(f"  ERROR: 检查 bucket 失败: {err_str[:200]}", flush=True)
        return False


def upload_to_b2(key: str, data: bytes, content_type: str = "application/octet-stream") -> bool:
    """上传内存中的数据到 B2（仅用于小文件）。"""
    try:
        s3 = _get_s3_client()
        s3.upload_fileobj(
            io.BytesIO(data),
            get_b2_bucket(),
            key,
            ExtraArgs={"ContentType": content_type},
        )
        return True
    except Exception as e:
        print(f"  FAIL: 上传 {key} 失败: {e}", flush=True)
        return False


def upload_file_to_b2(key: str, local_path: str, content_type: str = "application/octet-stream") -> bool:
    """上传本地文件到 B2（流式分片，不占内存，适用于大 dump）。"""
    try:
        s3 = _get_s3_client()
        s3.upload_file(
            local_path,
            get_b2_bucket(),
            key,
            ExtraArgs={"ContentType": content_type},
        )
        return True
    except Exception as e:
        print(f"  FAIL: 上传 {key} 失败: {e}", flush=True)
        return False


def download_from_b2(key: str) -> bytes | None:
    """从 B2 下载小文件到内存，返回 bytes。"""
    try:
        s3 = _get_s3_client()
        buf = io.BytesIO()
        s3.download_fileobj(get_b2_bucket(), key, buf)
        return buf.getvalue()
    except Exception as e:
        print(f"  FAIL: 下载 {key} 失败: {e}", flush=True)
        return None


def download_file_from_b2(key: str, local_path: str) -> bool:
    """从 B2 下载文件到本地（流式，不占内存）。"""
    try:
        s3 = _get_s3_client()
        s3.download_file(get_b2_bucket(), key, local_path)
        return True
    except Exception as e:
        print(f"  FAIL: 下载 {key} 失败: {e}", flush=True)
        return False


def list_b2_objects(prefix: str = "") -> list[dict]:
    """列出 B2 bucket 中的对象（异常时返回空列表，兼容旧调用）。"""
    try:
        return list_b2_objects_strict(prefix)
    except Exception:
        return []


def list_b2_objects_strict(prefix: str = "") -> list[dict]:
    """列出 B2 bucket 中的对象，失败时抛出异常。"""
    s3 = _get_s3_client()
    objects = []
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=get_b2_bucket(), Prefix=prefix):
        for obj in page.get("Contents", []):
            objects.append({
                "key": obj["Key"],
                "size": obj["Size"],
                "last_modified": obj.get("LastModified"),
            })
    return objects


def list_backup_folders() -> list[str]:
    """列出所有备份文件夹名（时间戳），按降序排列（最新在前）。"""
    objects = list_b2_objects_strict()
    folders = set()
    for obj in objects:
        key = obj["key"]
        if "/" in key:
            folders.add(key.split("/")[0])
    return sorted(folders, reverse=True)


def list_backup_files(folder: str) -> list[str]:
    """列出某个备份文件夹下的所有文件名。"""
    objects = list_b2_objects(prefix=f"{folder}/")
    files = []
    for obj in objects:
        key = obj["key"]
        filename = key.split("/")[-1] if "/" in key else key
        if filename:
            files.append(filename)
    return files


def delete_from_b2(key: str) -> bool:
    """删除 B2 中的文件。"""
    try:
        s3 = _get_s3_client()
        s3.delete_object(Bucket=get_b2_bucket(), Key=key)
        return True
    except Exception:
        return False


def delete_backup_folder(folder: str):
    """删除整个备份文件夹（逐个删除其中的文件）。"""
    objects = list_b2_objects(prefix=f"{folder}/")
    for obj in objects:
        delete_from_b2(obj["key"])


# ═══════════════════════════════════════════
# 校验与工具函数
# ═══════════════════════════════════════════

def timestamp_str() -> str:
    """返回当前时间戳字符串 (如 20260802_030000)。"""
    return datetime.now().strftime("%Y%m%d_%H%M%S")


def format_size(size_bytes: int) -> str:
    """格式化文件大小。"""
    if size_bytes < 1024:
        return f"{size_bytes} B"
    elif size_bytes < 1024 * 1024:
        return f"{size_bytes / 1024:.0f} KB"
    else:
        return f"{size_bytes / (1024 * 1024):.1f} MB"


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def sha256_file(path: str, chunk_size: int = 1024 * 1024) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        while True:
            chunk = f.read(chunk_size)
            if not chunk:
                break
            h.update(chunk)
    return h.hexdigest()


def inspect_dump_file(path: str) -> dict:
    """校验 gzip 压缩的 pg_dump 纯 SQL 文件。

    返回:
      {
        "ok": bool,
        "error": str,
        "size": 压缩文件字节数,
        "uncompressed_size": 解压后字节数,
        "sha256": 压缩文件 sha256,
        "tables": [从 CREATE TABLE 提取的表名],
        "has_terminator": 是否包含 pg_dump 结束标记,
        "core_tables_ok": 是否包含核心业务表,
      }

    同时验证 gzip CRC（完整解压一遍），可发现截断/损坏的备份。
    """
    result = {
        "ok": False, "error": "", "size": 0, "uncompressed_size": 0,
        "sha256": "", "tables": [], "has_terminator": False,
        "core_tables_ok": False,
    }
    try:
        result["size"] = os.path.getsize(path)
        result["sha256"] = sha256_file(path)
        if result["size"] == 0:
            result["error"] = "备份文件为空"
            return result

        head_limit = 8 * 1024 * 1024  # 前 8MB 足以覆盖全部 CREATE TABLE
        head_chunks = []
        head_len = 0
        tail = b""
        total = 0
        with gzip.open(path, "rb") as f:
            while True:
                chunk = f.read(1024 * 1024)
                if not chunk:
                    break
                total += len(chunk)
                if head_len < head_limit:
                    take = chunk[: head_limit - head_len]
                    head_chunks.append(take)
                    head_len += len(take)
                tail = (tail + chunk)[-4096:]
        result["uncompressed_size"] = total
        head = b"".join(head_chunks)
        tables = re.findall(rb"CREATE TABLE (?:public\.)?([A-Za-z0-9_]+) \(", head)
        result["tables"] = sorted({t.decode("ascii", "ignore") for t in tables})
        result["has_terminator"] = b"PostgreSQL database dump complete" in tail
        core = {"books", "audiobook_chapters", "global_settings"}
        result["core_tables_ok"] = core.issubset(set(result["tables"]))

        if total == 0:
            result["error"] = "解压后内容为空"
        elif not result["tables"]:
            result["error"] = "备份中未找到任何 CREATE TABLE 语句，可能不是有效的 pg_dump 文件"
        elif not result["core_tables_ok"]:
            missing = sorted(core - set(result["tables"]))
            result["error"] = f"备份缺少核心表: {', '.join(missing)}"
        elif not result["has_terminator"]:
            result["error"] = "备份缺少 pg_dump 结束标记，文件可能被截断"
        else:
            result["ok"] = True
    except (gzip.BadGzipFile, EOFError, OSError) as e:
        result["error"] = f"gzip 校验失败（文件损坏或被截断）: {e}"
    except Exception as e:  # noqa: BLE001
        result["error"] = f"校验异常: {e}"
    return result


def parse_manifest(data: bytes | None) -> dict | None:
    """解析 manifest.json 内容，非法时返回 None。"""
    if not data:
        return None
    try:
        obj = json.loads(data.decode("utf-8"))
        return obj if isinstance(obj, dict) else None
    except Exception:
        return None
