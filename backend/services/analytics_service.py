"""频道播放量每日快照服务。

每天 06:00（北京时间）为每个启用且已授权的频道抓取一次频道累计播放量，
写入 channel_view_snapshots；日播放 = 本次累计 - 上一次快照，近7天播放 =
本次累计 - 7 天前（或更早最近一次）快照。页面只读表，不会触发抓取；
只有「刷新数据」按钮才会强制重新抓取。

数据源：YouTube Data API v3 channels.list(part=statistics, mine=true)。
Token 刷新与 API 请求全部走频道自身配置的代理（channels.proxy）。
"""

from __future__ import annotations

import json
import logging
import re
import threading
from calendar import monthrange
from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo

import requests
from psycopg import sql

from ..database import fetch_all, fetch_one, execute
from .oauth_service import _get_proxy_dict, _upsert_youtube_credentials

logger = logging.getLogger(__name__)

BJ_TZ = ZoneInfo("Asia/Shanghai")
SYNC_HOUR = 6
SYNC_MINUTE = 0
YOUTUBE_CHANNELS_API = "https://www.googleapis.com/youtube/v3/channels"
YOUTUBE_SCOPE = "https://www.googleapis.com/auth/youtube"

_sync_lock = threading.Lock()
_stop_event = threading.Event()
_thread: threading.Thread | None = None


def _today():
    """北京时间当前日期。"""
    return datetime.now(BJ_TZ).date()


def _next_sync_time(now: datetime) -> datetime:
    target = now.replace(hour=SYNC_HOUR, minute=SYNC_MINUTE, second=0, microsecond=0)
    if target <= now:
        target += timedelta(days=1)
    return target


# ═══════════════════════════════════════════════════════════
# 抓取
# ═══════════════════════════════════════════════════════════

def _fetch_channel_stats(channel_name: str) -> dict:
    """调 YouTube Data API 取频道累计统计。全程走频道代理。"""
    row = fetch_one(
        sql.SQL("SELECT token_json FROM public.youtube_credentials WHERE channel_name = %s"),
        (channel_name,),
    )
    if not row or not row.get("token_json"):
        raise RuntimeError("未找到 OAuth 凭证")

    token = row["token_json"]
    token_dict = json.loads(token) if isinstance(token, str) else token

    from google.auth.transport.requests import Request as GoogleAuthRequest
    from google.oauth2.credentials import Credentials

    creds = Credentials.from_authorized_user_info(token_dict, scopes=[YOUTUBE_SCOPE])
    proxies = _get_proxy_dict(channel_name) or None

    def _refresh():
        session = requests.Session()
        if proxies:
            session.proxies = proxies
        creds.refresh(GoogleAuthRequest(session=session))
        _upsert_youtube_credentials(channel_name, json.loads(creds.to_json()))

    if creds.expired and creds.refresh_token:
        _refresh()

    url = YOUTUBE_CHANNELS_API
    params = {"part": "statistics", "mine": "true"}
    headers = {"Authorization": f"Bearer {creds.token}"}
    resp = requests.get(url, params=params, headers=headers, proxies=proxies, timeout=20)

    # 401 且仍有 refresh_token：强制刷新一次后重试
    if resp.status_code == 401 and creds.refresh_token:
        creds.expiry = None
        _refresh()
        headers = {"Authorization": f"Bearer {creds.token}"}
        resp = requests.get(url, params=params, headers=headers, proxies=proxies, timeout=20)

    if resp.status_code == 403:
        raise RuntimeError(f"YouTube 返回 403，可能授权已失效: {resp.text[:120]}")
    if resp.status_code == 401:
        raise RuntimeError("YouTube 凭证已失效，请重新授权")
    resp.raise_for_status()

    items = (resp.json() or {}).get("items") or []
    if not items:
        raise RuntimeError("频道未返回统计数据")
    stats = items[0].get("statistics") or {}
    # 区分「playCount 缺失」与「播放量真的是 0」：缺失说明 API 返回不完整，
    # 抛错让本次快照失败，绝不把缺失写成 0（否则会把日播放打成大负数）。
    raw_views = stats.get("viewCount")
    if raw_views in (None, ""):
        raise RuntimeError("YouTube 未返回 viewCount（统计字段缺失），已跳过本次快照")
    subs = stats.get("subscriberCount")
    raw_videos = stats.get("videoCount")
    return {
        "channel_name": channel_name,
        "total_views": int(raw_views),
        "total_subs": int(subs) if subs not in (None, "") else None,
        "total_videos": int(raw_videos) if raw_videos not in (None, "") else None,
    }


def evaluate_snapshot(prev: dict | None, cur: dict) -> tuple[str, str | None]:
    """判断本次抓取结果是否应写入快照。

    返回 (action, warning)：
    - ("write", None)      正常写入
    - ("write", "…")       累计播放量回退但视频数同步减少 → 判定为频道真实变化（如视频被删/下架），
                           记录告警后仍写入
    - ("skip",  "…")       累计播放量下降但视频数未减少 → 疑似 YouTube API 抖动，跳过写入保留上次快照
    """
    if not prev:
        return "write", None
    prev_views = prev.get("total_views")
    cur_views = cur.get("total_views")
    if prev_views is None or cur_views is None or int(cur_views) >= int(prev_views):
        return "write", None

    prev_videos = prev.get("total_videos")
    cur_videos = cur.get("total_videos")
    drop = int(prev_views) - int(cur_views)
    videos_known = prev_videos is not None and cur_videos is not None
    if videos_known and int(cur_videos) < int(prev_videos):
        return "write", (
            f"累计播放量回退 {drop}（{prev_views} → {cur_views}），"
            f"视频数同步减少（{prev_videos} → {cur_videos}），判定为频道真实变化，仍写入快照"
        )
    return "skip", (
        f"累计播放量下降 {drop}（{prev_views} → {cur_views}）但视频数未减少"
        f"（{prev_videos} → {cur_videos}），疑似 YouTube API 抖动，跳过写入并保留上次快照"
    )


def sync_channel(channel_name: str) -> dict:
    """抓取单个频道并 UPSERT 今日快照。"""
    stats = _fetch_channel_stats(channel_name)
    stat_date = _today()
    prev = fetch_one(
        sql.SQL("""
            SELECT total_views, total_videos
            FROM public.channel_view_snapshots
            WHERE channel_name = %s AND stat_date < %s
            ORDER BY stat_date DESC
            LIMIT 1
        """),
        (channel_name, stat_date),
    )
    action, warning = evaluate_snapshot(dict(prev) if prev else None, stats)
    if action == "skip":
        logger.warning("[播放量] 频道 %s 跳过写入：%s", channel_name, warning)
        return {
            **stats,
            "stat_date": stat_date.isoformat(),
            "skipped": True,
            "warning": warning,
        }
    if warning:
        logger.warning("[播放量] 频道 %s 累计回退告警：%s", channel_name, warning)
    execute(
        sql.SQL("""
            INSERT INTO public.channel_view_snapshots
                (channel_name, stat_date, total_views, total_subs, total_videos, fetched_at)
            VALUES (%s, %s, %s, %s, %s, now())
            ON CONFLICT (channel_name, stat_date) DO UPDATE SET
                total_views  = EXCLUDED.total_views,
                total_subs   = EXCLUDED.total_subs,
                total_videos = EXCLUDED.total_videos,
                fetched_at   = now()
        """),
        (
            channel_name, stat_date,
            stats["total_views"], stats["total_subs"], stats["total_videos"],
        ),
    )
    return {**stats, "stat_date": stat_date.isoformat(), "skipped": False, "warning": warning}


def sync_all(force: bool = False) -> dict:
    """抓取全部启用频道。

    force=False（每日定时）：跳过今天已有快照的频道，天然幂等；
    force=True（手动点击刷新）：无视今日快照，全部重新抓取并覆盖。
    """
    if not _sync_lock.acquire(blocking=False):
        return {"ok": False, "message": "已有同步任务在执行，请稍后再试", "synced": 0, "total": 0, "failed": []}
    try:
        channels = fetch_all(sql.SQL("""
            SELECT c.channel_name
            FROM public.channels c
            JOIN public.youtube_credentials yc ON yc.channel_name = c.channel_name
            WHERE c.is_active = true
            ORDER BY c.channel_name
        """))
        if not force:
            today = _today()
            done = {
                r["channel_name"]
                for r in fetch_all(
                    sql.SQL("SELECT channel_name FROM public.channel_view_snapshots WHERE stat_date = %s"),
                    (today,),
                )
            }
            channels = [c for c in channels if c["channel_name"] not in done]

        synced = 0
        failed = []
        skipped = []
        for c in channels:
            name = c["channel_name"]
            try:
                res = sync_channel(name)
                if res.get("skipped"):
                    skipped.append({"channel_name": name, "warning": res.get("warning")})
                else:
                    synced += 1
                    logger.info("[播放量] 频道 %s 快照已更新", name)
            except Exception as e:
                failed.append({"channel_name": name, "error": str(e)[:200]})
                logger.warning("[播放量] 频道 %s 抓取失败: %s", name, e)

        return {"ok": True, "synced": synced, "failed": failed, "skipped": skipped, "total": len(channels)}
    finally:
        _sync_lock.release()


# ═══════════════════════════════════════════════════════════
# 查询（页面只读这个，不发任何 YouTube 请求）
# ═══════════════════════════════════════════════════════════

def get_overview() -> list[dict]:
    """返回每个频道的总播放 / 日播放 / 近7天播放等汇总行。"""
    rows = fetch_all(sql.SQL("""
        SELECT
            c.channel_name,
            c.display_name,
            c.group_name,
            c.is_active,
            c.created_at     AS channel_created_at,
            s.stat_date      AS snapshot_date,
            s.total_views,
            s.total_subs,
            s.total_videos,
            s.fetched_at,
            p.stat_date      AS prev_date,
            p.total_views    AS prev_views,
            w.stat_date      AS week_date,
            w.total_views    AS week_views
        FROM public.channels c
        LEFT JOIN LATERAL (
            SELECT stat_date, total_views, total_subs, total_videos, fetched_at
            FROM public.channel_view_snapshots s
            WHERE s.channel_name = c.channel_name
            ORDER BY s.stat_date DESC
            LIMIT 1
        ) s ON true
        LEFT JOIN LATERAL (
            SELECT s2.stat_date, s2.total_views
            FROM public.channel_view_snapshots s2
            WHERE s2.channel_name = c.channel_name
              AND s2.stat_date <= s.stat_date - 1
            ORDER BY s2.stat_date DESC
            LIMIT 1
        ) p ON true
        LEFT JOIN LATERAL (
            SELECT w.stat_date, w.total_views
            FROM public.channel_view_snapshots w
            WHERE w.channel_name = c.channel_name
              AND w.stat_date <= s.stat_date - 7
            ORDER BY w.stat_date DESC
            LIMIT 1
        ) w ON true
        ORDER BY s.total_views DESC NULLS LAST, c.channel_name
    """))

    result = []
    for r in rows:
        total = r.get("total_views")
        prev = r.get("prev_views")
        week = r.get("week_views")
        result.append({
            "channel_name": r["channel_name"],
            "display_name": r.get("display_name") or "",
            "group_name": r.get("group_name") or "",
            "is_active": r["is_active"],
            "channel_created_at": r["channel_created_at"].isoformat() if r.get("channel_created_at") else None,
            "snapshot_date": r["snapshot_date"].isoformat() if r.get("snapshot_date") else None,
            "total_views": int(total) if total is not None else None,
            "total_subs": int(r["total_subs"]) if r.get("total_subs") is not None else None,
            "total_videos": r.get("total_videos"),
            "fetched_at": r["fetched_at"].isoformat() if r.get("fetched_at") else None,
            "daily_views": (int(total) - int(prev)) if (total is not None and prev is not None) else None,
            "prev_date": r["prev_date"].isoformat() if r.get("prev_date") else None,
            "daily_span_days": (r["snapshot_date"] - r["prev_date"]).days if (r.get("snapshot_date") and r.get("prev_date")) else None,
            "weekly_views": (int(total) - int(week)) if (total is not None and week is not None) else None,
            "week_date": r["week_date"].isoformat() if r.get("week_date") else None,
            "weekly_span_days": (r["snapshot_date"] - r["week_date"]).days if (r.get("snapshot_date") and r.get("week_date")) else None,
        })
    return result


# ═══════════════════════════════════════════════════════════
# 按日播放统计（日历视图 / 折线图共用同一份月度数据）
# ═══════════════════════════════════════════════════════════

_MONTH_RE = re.compile(r"^(\d{4})-(0[1-9]|1[0-2])$")


def month_bounds(year: int, month: int) -> tuple[date, date, int]:
    """返回 (月初, 月末, 当月天数)。"""
    days = monthrange(year, month)[1]
    return date(year, month, 1), date(year, month, days), days


def shift_month(year: int, month: int, delta: int) -> tuple[int, int]:
    """月份加减 delta 个月，返回 (年, 月)。"""
    idx = year * 12 + (month - 1) + delta
    return idx // 12, idx % 12 + 1


def _fmt_month(year: int, month: int) -> str:
    return f"{year:04d}-{month:02d}"


def parse_month(month: str | None, today: date | None = None) -> tuple[int, int]:
    """解析 YYYY-MM；缺省取当前月（北京时间）。格式非法抛 ValueError。"""
    if month is None or str(month).strip() == "":
        t = today or _today()
        return t.year, t.month
    m = _MONTH_RE.match(str(month).strip())
    if not m:
        raise ValueError("月份格式应为 YYYY-MM（例如 2026-12）")
    year, mon = int(m.group(1)), int(m.group(2))
    if not (2000 <= year <= 2100):
        raise ValueError("年份超出支持范围（2000-2100）")
    return year, mon


def build_daily_series(
    year: int,
    month: int,
    rows: list[dict] | None,
    today: date,
    min_month: str | None = None,
    max_month: str | None = None,
) -> dict:
    """把按日聚合查询结果整理成整月逐日数据（日历与折线图共用）。

    rows 每项：stat_date、raw_daily_views（当日未回退频道的「累计 − 上次快照」之和）、
    excluded_views（当日回退频道的负值合计，<=0）、channel_count、regressed_channels。
    口径：某个频道当日累计回退时，其负值不计入当日总日播放（excluded_views 仅用于提示）。
    缺失的日期补 null（无快照）。
    """
    start, end, days_in_month = month_bounds(year, month)
    first_weekday = start.isoweekday()  # 周一=1 … 周日=7

    by_date: dict[date, dict] = {}
    for r in rows or []:
        d = r.get("stat_date")
        if isinstance(d, str):
            d = date.fromisoformat(d)
        if isinstance(d, datetime):
            d = d.date()
        if d is not None:
            by_date[d] = r

    days: list[dict] = []
    active_days = 0
    regressed_days = 0
    total_views = 0
    excluded_total = 0
    best_day: dict | None = None

    for day in range(1, days_in_month + 1):
        d = date(year, month, day)
        r = by_date.get(d)
        raw_val = r.get("raw_daily_views") if r else None
        item = {
            "date": d.isoformat(),
            "day": day,
            "daily_views": None,
            "excluded_views": 0,
            "has_data": False,
            "regressed": False,
            "regressed_channels": 0,
            "channels": 0,
            "is_today": d == today,
            "is_future": d > today,
        }
        if r is not None and raw_val is not None:
            included = max(int(raw_val), 0)
            excluded = min(int(r.get("excluded_views") or 0), 0)
            channels = int(r.get("channel_count") or 0)
            reg_channels = int(r.get("regressed_channels") or 0)
            regressed = reg_channels > 0
            item.update({
                "daily_views": included,
                "excluded_views": excluded,
                "has_data": True,
                "regressed": regressed,
                "regressed_channels": reg_channels,
                "channels": channels,
            })
            active_days += 1
            total_views += included
            excluded_total += excluded
            if regressed:
                regressed_days += 1
            if best_day is None or included > best_day["daily_views"]:
                best_day = {"date": d.isoformat(), "day": day, "daily_views": included}
        days.append(item)

    prev_y, prev_m = shift_month(year, month, -1)
    next_y, next_m = shift_month(year, month, 1)
    prev_month = _fmt_month(prev_y, prev_m)
    next_month = _fmt_month(next_y, next_m)
    cur_month = _fmt_month(year, month)
    if not min_month or min_month > cur_month:
        min_month = min_month or cur_month
    if not max_month:
        max_month = cur_month

    return {
        "month": cur_month,
        "month_label": f"{year}年{month}月",
        "year": year,
        "month_num": month,
        "days_in_month": days_in_month,
        "first_weekday": first_weekday,
        "today": today.isoformat(),
        "prev_month": prev_month,
        "next_month": next_month,
        "min_month": min_month,
        "max_month": max_month,
        "days": days,
        "summary": {
            "total_views": total_views if active_days else None,
            "excluded_views": excluded_total if active_days else None,
            "active_days": active_days,
            "avg_daily": round(total_views / active_days) if active_days else None,
            "regressed_days": regressed_days,
            "best_day": best_day,
        },
    }


def get_daily_stats(month: str | None = None) -> dict:
    """查询指定月份的逐日播放量。

    日播放口径与频道概览完全一致：每个频道当日「累计播放 − 上一次快照累计播放」；
    但累计回退的频道（差值为负）不计入总日播放，只统计未回退频道的正增量之和。
    某频道首次快照没有上一次快照，不计入该日。
    """
    year, mon = parse_month(month)
    start, end, _ = month_bounds(year, mon)
    today = _today()

    rows = fetch_all(
        sql.SQL("""
            WITH snap AS (
                SELECT
                    channel_name,
                    stat_date,
                    total_views,
                    LAG(total_views) OVER (
                        PARTITION BY channel_name ORDER BY stat_date
                    ) AS prev_views
                FROM public.channel_view_snapshots
                WHERE stat_date <= %s
            )
            SELECT
                stat_date,
                SUM(GREATEST(total_views - prev_views, 0)) AS raw_daily_views,
                SUM(LEAST(total_views - prev_views, 0))    AS excluded_views,
                COUNT(*) AS channel_count,
                COUNT(*) FILTER (WHERE total_views < prev_views) AS regressed_channels
            FROM snap
            WHERE stat_date >= %s AND prev_views IS NOT NULL
            GROUP BY stat_date
            ORDER BY stat_date
        """),
        (end, start),
    )

    bounds = fetch_one(sql.SQL("""
        SELECT MIN(stat_date) AS min_date, MAX(stat_date) AS max_date
        FROM public.channel_view_snapshots
    """))
    min_month = None
    if bounds and bounds.get("min_date"):
        min_month = _fmt_month(bounds["min_date"].year, bounds["min_date"].month)
    max_month = _fmt_month(today.year, today.month)

    return build_daily_series(year, mon, rows, today=today, min_month=min_month, max_month=max_month)


# ═══════════════════════════════════════════════════════════
# 每日定时线程（每天 06:00 一次 + 启动补跑当天缺失的快照）
# ═══════════════════════════════════════════════════════════

def _has_today_snapshot() -> bool:
    row = fetch_one(
        sql.SQL("SELECT 1 AS ok FROM public.channel_view_snapshots WHERE stat_date = %s LIMIT 1"),
        (_today(),),
    )
    return bool(row)


def _daily_loop():
    try:
        if not _has_today_snapshot():
            res = sync_all(force=False)
            logger.info("[播放量] 启动补跑完成: %s", res)
    except Exception as e:
        logger.warning("[播放量] 启动补跑失败: %s", e)

    while not _stop_event.is_set():
        now = datetime.now(BJ_TZ)
        wait_s = max(1.0, (_next_sync_time(now) - now).total_seconds())
        if _stop_event.wait(wait_s):
            break
        try:
            res = sync_all(force=False)
            logger.info("[播放量] 每日同步完成: %s", res)
        except Exception as e:
            logger.warning("[播放量] 每日同步失败: %s", e)


def start_daily_sync():
    global _thread
    if _thread is not None and _thread.is_alive():
        return
    _stop_event.clear()
    _thread = threading.Thread(target=_daily_loop, daemon=True, name="channel-views-daily-sync")
    _thread.start()
    logger.info("频道播放量每日同步线程已启动（每天 %02d:%02d）", SYNC_HOUR, SYNC_MINUTE)


def stop_daily_sync():
    global _thread
    _stop_event.set()
    if _thread is not None:
        _thread.join(timeout=5)
        _thread = None
