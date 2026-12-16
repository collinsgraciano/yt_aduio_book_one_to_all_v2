#!/usr/bin/env python3
"""B2 云备份恢复命令行入口（核心实现见 ops.py，与 Web 共用）。

用法:
  python restore.py list                          # 列出所有可用备份
  python restore.py restore                       # 恢复最新备份（数据库+配置）
  python restore.py restore 20261216_170942       # 恢复指定备份
  python restore.py restore --db-only             # 仅恢复数据库
  python restore.py restore --config-only         # 仅恢复配置文件
  python restore.py restore --force               # 忽略运行中任务检查
  python restore.py verify [ID]                   # 仅校验备份，不恢复
  python restore.py download 20261216_170942      # 仅下载到本地
"""

import sys
import os
import argparse
from pathlib import Path

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from common import (  # noqa: E402
    get_b2_bucket, list_backup_folders, list_b2_objects,
    download_file_from_b2, format_size, parse_manifest, download_from_b2,
    validate_folder_name,
)
from ops import do_restore, verify_backup  # noqa: E402

LOCAL_DOWNLOAD_DIR = Path(__file__).resolve().parent / "downloads"


def _configure_stdout():
    if sys.platform == "win32":
        try:
            sys.stdout.reconfigure(encoding="utf-8", errors="replace")
        except Exception:
            pass


def _log(msg):
    print(msg, flush=True)


def cmd_list():
    """列出 B2 中的所有备份。"""
    _configure_stdout()
    print(f"=== B2 备份列表 ({get_b2_bucket()}) ===\n", flush=True)
    try:
        folders = list_backup_folders()
    except Exception as e:  # noqa: BLE001
        print(f"ERROR: 列出备份失败: {e}", flush=True)
        return
    if not folders:
        print("  (空) 没有备份", flush=True)
        return
    for idx, folder in enumerate(folders):
        objs = list_b2_objects(prefix=f"{folder}/")
        tag = " (最新)" if idx == 0 else ""
        print(f"  [{idx}] {folder}{tag}", flush=True)
        manifest = None
        if any(o["key"].endswith("/manifest.json") for o in objs):
            manifest = parse_manifest(download_from_b2(f"{folder}/manifest.json"))
        if manifest:
            counts = (manifest.get("db") or {}).get("table_counts") or {}
            print(f"      books={counts.get('books', '?')} chapters={counts.get('audiobook_chapters', '?')}"
                  f" created={(manifest.get('created_at') or '')[:19]}", flush=True)
        else:
            print("      (旧版备份，无 manifest)", flush=True)
        for obj in objs:
            fname = obj["key"].split("/")[-1]
            print(f"      - {fname} ({format_size(obj['size'])})", flush=True)
        print(flush=True)
    print(f"共 {len(folders)} 份备份", flush=True)
    print(f"\n恢复: python restore.py restore {folders[0]}", flush=True)


def cmd_download(folder: str):
    """仅下载备份到本地目录（流式，不占内存）。"""
    _configure_stdout()
    try:
        folder = validate_folder_name(folder)
    except ValueError as e:
        print(f"ERROR: {e}", flush=True)
        return
    print(f"=== 下载备份 {folder} ===\n", flush=True)
    objs = [o for o in list_b2_objects(prefix=f"{folder}/") if "/" in o["key"]]
    if not objs:
        print(f"ERROR: 备份 {folder} 不存在或为空", flush=True)
        return
    local_dir = LOCAL_DOWNLOAD_DIR / folder
    local_dir.mkdir(parents=True, exist_ok=True)
    for obj in objs:
        name = obj["key"].split("/")[-1]
        if not name:
            continue
        local_path = local_dir / name
        ok = download_file_from_b2(obj["key"], str(local_path))
        print(f"  {name}: {'OK' if ok else 'FAIL'} ({format_size(obj['size'])}) -> {local_path}", flush=True)
    print(f"\n下载目录: {local_dir}", flush=True)


def cmd_verify(folder: str | None):
    _configure_stdout()
    try:
        res = verify_backup(_log, folder=folder)
        sys.exit(0 if res.get("ok") else 1)
    except Exception as e:  # noqa: BLE001
        _log(f"ERROR: 校验失败: {e}")
        sys.exit(1)


def cmd_restore(folder: str | None, db_only: bool, config_only: bool, force: bool):
    """从 B2 恢复备份到 VPS。"""
    _configure_stdout()
    if not db_only and not config_only:
        print("提示: 恢复前会自动生成 VPS 本地安全快照；恢复在单事务中执行，失败自动回滚。", flush=True)
    try:
        do_restore(_log, folder=folder, db_only=db_only, config_only=config_only, force=force)
        print("\nDone!", flush=True)
    except Exception as e:  # noqa: BLE001
        print(f"\nERROR: 恢复失败: {e}", flush=True)
        sys.exit(1)


def main():
    parser = argparse.ArgumentParser(
        description="audiobook B2 云备份恢复（与 Web 页面共用核心实现）",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
示例:
  python restore.py list                          # 列出所有备份
  python restore.py restore                       # 恢复最新备份 (数据库+配置)
  python restore.py restore 20261216_170942       # 恢复指定备份
  python restore.py restore --db-only             # 仅恢复数据库
  python restore.py restore --config-only         # 仅恢复配置文件
  python restore.py restore --force               # 忽略运行中任务检查
  python restore.py verify                        # 校验最新备份
  python restore.py download 20261216_170942      # 仅下载到本地
        """,
    )
    sub = parser.add_subparsers(dest="command", help="子命令")
    sub.add_parser("list", help="列出所有可用备份")

    p_restore = sub.add_parser("restore", help="恢复备份到 VPS")
    p_restore.add_argument("folder", nargs="?", default=None, help="备份文件夹名 (时间戳), 默认最新")
    p_restore.add_argument("--db-only", action="store_true", help="仅恢复数据库")
    p_restore.add_argument("--config-only", action="store_true", help="仅恢复配置文件")
    p_restore.add_argument("--force", action="store_true", help="忽略运行中任务检查（不推荐）")

    p_verify = sub.add_parser("verify", help="校验备份完整性（不恢复）")
    p_verify.add_argument("folder", nargs="?", default=None, help="备份文件夹名，默认最新")

    p_download = sub.add_parser("download", help="仅下载备份到本地")
    p_download.add_argument("folder", help="备份文件夹名 (时间戳)")

    args = parser.parse_args()
    if args.command == "list":
        cmd_list()
    elif args.command == "restore":
        if args.db_only and args.config_only:
            print("ERROR: --db-only 和 --config-only 不能同时使用", flush=True)
            sys.exit(1)
        cmd_restore(args.folder, args.db_only, args.config_only, args.force)
    elif args.command == "verify":
        cmd_verify(args.folder)
    elif args.command == "download":
        cmd_download(args.folder)
    else:
        parser.print_help()


if __name__ == "__main__":
    main()
