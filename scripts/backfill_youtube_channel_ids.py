"""回填 channels.youtube_channel_id —— 给已授权频道补录其绑定的 YouTube 频道 ID。

用途：
  新建/授权频道时，`_verify_channel_name_against_youtube` 与 pending 自动建频道流程会
  把频道的 YouTube channel_id 写入 `channels.youtube_channel_id`（migration 007 新增列）。
  该列让「留空频道名 → 授权后自动获取频道名」模式可以按 YouTube 账号精确查重：
  即使系统频道名与 YouTube 真实标题不同（例如历史频道 test_RandomFun ↔ YouTube 标题 RandomFun），
  也能识别出是同一个 YouTube 频道、不重复创建。

  历史频道在加列前已完成授权，因此需要用本脚本调用 YouTube Data API
  （channels.list part=snippet&mine=true）补录一次。

运行方式（在 VPS Web 容器内，或已配置 DATABASE_URL 的环境）：
    docker cp scripts/backfill_youtube_channel_ids.py audiobook_web:/tmp/
    docker exec -w /app -e PYTHONPATH=/app audiobook_web python /tmp/backfill_youtube_channel_ids.py
    # 先看结果不写库：追加 --dry-run；只处理部分：追加 --limit 10
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from concurrent.futures import ThreadPoolExecutor, as_completed

import requests
from psycopg import sql

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from google.auth.transport.requests import Request as GoogleAuthRequest  # noqa: E402
from google.oauth2.credentials import Credentials  # noqa: E402

from backend.database import execute, fetch_all  # noqa: E402
from backend.services import oauth_service  # noqa: E402


def _load_rows(limit: int | None = None, only_missing: bool = True) -> list[dict]:
    where = "WHERE c.youtube_channel_id IS NULL OR c.youtube_channel_id = ''" if only_missing else ""
    limit_sql = f"LIMIT {int(limit)}" if limit else ""
    return fetch_all(sql.SQL(f"""
        SELECT c.channel_name, c.proxy, c.youtube_channel_id, yc.token_json
        FROM public.channels c
        JOIN public.youtube_credentials yc ON yc.channel_name = c.channel_name
        {where}
        ORDER BY c.created_at
        {limit_sql}
    """))


def _process(row: dict, dry_run: bool, refresh_tokens: bool) -> dict:
    name = row["channel_name"]
    proxy = str(row.get("proxy") or "").strip()
    proxy_dict = {"http": proxy, "https": proxy} if proxy else None
    token_info = row.get("token_json")
    if isinstance(token_info, str):
        token_info = json.loads(token_info)
    try:
        credentials = Credentials.from_authorized_user_info(token_info)
        refreshed = False
        if credentials.expired and credentials.refresh_token:
            session = requests.Session()
            if proxy_dict:
                session.proxies = proxy_dict
            credentials.refresh(GoogleAuthRequest(session=session))
            refreshed = True
            if refresh_tokens and not dry_run:
                oauth_service._upsert_youtube_credentials(name, json.loads(credentials.to_json()))
        identity = oauth_service._fetch_youtube_channel_identity({"token": credentials.token}, proxy_dict)
        yt_id = (identity.get("channel_id") or "").strip()
        title = identity.get("title") or ""
        if yt_id and not dry_run:
            execute(
                sql.SQL("UPDATE public.channels SET youtube_channel_id = %s WHERE channel_name = %s"),
                (yt_id, name),
            )
        return {"channel": name, "yt_id": yt_id, "title": title, "refreshed": refreshed, "err": ""}
    except Exception as exc:  # noqa: BLE001 - 单频道失败不影响其余回填
        return {"channel": name, "yt_id": "", "title": "", "refreshed": False, "err": f"{type(exc).__name__}: {exc}"}


def main() -> int:
    parser = argparse.ArgumentParser(description="回填 channels.youtube_channel_id")
    parser.add_argument("--dry-run", action="store_true", help="只查询不写库")
    parser.add_argument("--limit", type=int, default=0, help="最多处理多少个频道（0 表示全部）")
    parser.add_argument("--all", action="store_true", help="包含已有 youtube_channel_id 的频道（重算覆盖）")
    parser.add_argument("--workers", type=int, default=6, help="并发数")
    parser.add_argument("--no-save-token", action="store_true", help="刷新得到的 token 不回写 youtube_credentials")
    args = parser.parse_args()

    rows = _load_rows(limit=args.limit or None, only_missing=not args.all)
    print(f"待处理频道：{len(rows)}（dry_run={args.dry_run}）", flush=True)
    results: list[dict] = []
    with ThreadPoolExecutor(max_workers=max(1, args.workers)) as pool:
        futures = [
            pool.submit(_process, row, args.dry_run, not args.no_save_token)
            for row in rows
        ]
        for fut in as_completed(futures):
            results.append(fut.result())

    ok = [r for r in results if r["yt_id"] and not r["err"]]
    failed = [r for r in results if r["err"] or not r["yt_id"]]
    for r in sorted(results, key=lambda x: x["channel"]):
        status = "OK " if r["yt_id"] and not r["err"] else "ERR"
        print(f"[{status}] {r['channel']} -> {r['yt_id']} | {r['title']} | refreshed={r['refreshed']} {r['err']}", flush=True)

    by_id: dict[str, list[str]] = {}
    for r in ok:
        by_id.setdefault(r["yt_id"], []).append(r["channel"])
    dup_ids = {k: v for k, v in by_id.items() if len(v) > 1}
    print(f"\n成功：{len(ok)}，失败：{len(failed)}，去重后 YouTube 频道数：{len(by_id)}", flush=True)
    if dup_ids:
        print("注意：以下 YouTube 频道 ID 被多个系统频道绑定（可能是历史重复添加）：", flush=True)
        for yt_id, names in dup_ids.items():
            print(f"  {yt_id}: {'、'.join(names)}", flush=True)
    return 0 if not failed else 1


if __name__ == "__main__":
    raise SystemExit(main())
