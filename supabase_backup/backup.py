#!/usr/bin/env python3
"""B2 云备份命令行入口（核心实现见 ops.py，与 Web 共用）。

用法:
  python backup.py backup             # 执行一次完整备份
  python backup.py verify [ID]        # 校验备份（默认最新）
  python backup.py daemon [-i 12]     # 定时守护进程（默认 24 小时）
  python backup.py list               # 列出 B2 中的备份
  python backup.py clean [--keep 7]   # 清理旧备份，保留最近 N 份

配置: 同目录 .env 或环境变量（VPS_HOST/VPS_PASS/B2_ENDPOINT/...）
"""

import sys
import os
import time
import argparse

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from common import (  # noqa: E402
    get_b2_bucket, get_backup_keep, get_backup_interval_hours,
    list_backup_folders, list_b2_objects, delete_backup_folder,
    format_size, parse_manifest, download_from_b2,
)
from ops import do_backup, verify_backup  # noqa: E402


def _configure_stdout():
    if sys.platform == "win32":
        try:
            sys.stdout.reconfigure(encoding="utf-8", errors="replace")
        except Exception:
            pass


def _log(msg):
    print(msg, flush=True)


def do_backup_cmd() -> bool:
    _configure_stdout()
    try:
        res = do_backup(_log, keep=get_backup_keep())
        _log(f"\nDone! 备份 ID: {res['folder']}")
        return True
    except Exception as e:  # noqa: BLE001
        _log(f"ERROR: 备份失败: {e}")
        return False


def do_verify_cmd(folder: str | None) -> bool:
    _configure_stdout()
    try:
        res = verify_backup(_log, folder=folder)
        return bool(res.get("ok"))
    except Exception as e:  # noqa: BLE001
        _log(f"ERROR: 校验失败: {e}")
        return False


def daemon_loop(interval_hours: float):
    """定时守护进程：每隔 interval_hours 执行一次备份。"""
    _configure_stdout()
    interval_seconds = interval_hours * 3600
    print("=== B2 备份守护进程启动 ===", flush=True)
    print(f"  备份间隔: {interval_hours} 小时", flush=True)
    print("  按 Ctrl+C 停止", flush=True)
    while True:
        try:
            do_backup_cmd()
        except Exception as e:  # noqa: BLE001
            print(f"\nERROR: 备份异常: {e}", flush=True)
        nxt = time.strftime("%H:%M:%S", time.localtime(time.time() + interval_seconds))
        print(f"\n下次备份约在: {nxt}（{interval_hours} 小时后）", flush=True)
        print("-" * 50, flush=True)
        try:
            time.sleep(interval_seconds)
        except KeyboardInterrupt:
            print("\n守护进程已停止", flush=True)
            break


def list_backups_cmd():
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
        manifest = None
        if any(o["key"].endswith("/manifest.json") for o in objs):
            manifest = parse_manifest(download_from_b2(f"{folder}/manifest.json"))
        print(f"  [{idx}] {folder}{tag}", flush=True)
        if manifest:
            counts = (manifest.get("db") or {}).get("table_counts") or {}
            print(f"      books={counts.get('books', '?')} chapters={counts.get('audiobook_chapters', '?')}"
                  f" tables={(manifest.get('dump') or {}).get('table_count', '?')}"
                  f" created={(manifest.get('created_at') or '')[:19]}", flush=True)
        else:
            print("      (旧版备份，无 manifest)", flush=True)
        for obj in objs:
            fname = obj["key"].split("/")[-1]
            print(f"      - {fname} ({format_size(obj['size'])})", flush=True)
        print(flush=True)
    print(f"共 {len(folders)} 份备份", flush=True)


def clean_old_backups(keep: int) -> list[str]:
    """清理旧备份，保留最近 keep 份，返回已删除的文件夹名列表。"""
    folders = [f for f in list_backup_folders()
               if len(f) == 15 and f[8] == "_" and f.replace("_", "").isdigit()]
    if len(folders) <= keep:
        return []
    to_delete = folders[keep:]
    for folder in to_delete:
        delete_backup_folder(folder)
    return to_delete


def do_clean_cmd(keep: int):
    _configure_stdout()
    print(f"=== 清理旧备份 (保留最近 {keep} 份) ===\n", flush=True)
    try:
        deleted = clean_old_backups(keep)
    except Exception as e:  # noqa: BLE001
        print(f"ERROR: 清理失败: {e}", flush=True)
        return
    if deleted:
        for d in deleted:
            print(f"  已删除: {d}", flush=True)
        print(f"\n共删除 {len(deleted)} 份旧备份", flush=True)
    else:
        print("  无需清理", flush=True)


def main():
    parser = argparse.ArgumentParser(
        description="audiobook B2 云备份（与 Web 页面共用核心实现）",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
示例:
  python backup.py backup           # 执行一次完整备份
  python backup.py verify           # 校验最新备份
  python backup.py verify 20261216_170942
  python backup.py daemon -i 12     # 每 12 小时备份一次
  python backup.py list             # 列出所有备份
  python backup.py clean --keep 7   # 清理旧备份, 保留 7 份
        """,
    )
    sub = parser.add_subparsers(dest="command", help="子命令")
    sub.add_parser("backup", help="执行一次完整备份")

    p_verify = sub.add_parser("verify", help="校验备份完整性（不恢复）")
    p_verify.add_argument("folder", nargs="?", default=None, help="备份文件夹名，默认最新")

    p_daemon = sub.add_parser("daemon", help="定时守护进程")
    p_daemon.add_argument("-i", "--interval", type=float, default=None,
                          help=f"备份间隔小时 (默认 {get_backup_interval_hours()})")

    sub.add_parser("list", help="列出 B2 中的备份")

    p_clean = sub.add_parser("clean", help="清理旧备份")
    p_clean.add_argument("--keep", type=int, default=None, help=f"保留备份数 (默认 {get_backup_keep()})")

    args = parser.parse_args()
    if args.command == "backup":
        sys.exit(0 if do_backup_cmd() else 1)
    elif args.command == "verify":
        sys.exit(0 if do_verify_cmd(args.folder) else 1)
    elif args.command == "daemon":
        interval = args.interval if args.interval is not None else get_backup_interval_hours()
        daemon_loop(interval)
    elif args.command == "list":
        list_backups_cmd()
    elif args.command == "clean":
        keep = args.keep if args.keep is not None else get_backup_keep()
        do_clean_cmd(keep)
    else:
        parser.print_help()


if __name__ == "__main__":
    main()
