"""YouTube 发布排期共享算法 — 本机 pipeline 与 VPS 中继共用同一份实现。

只依赖标准库，便于 VPS 中继镜像单独 COPY 使用（不引入 google/psycopg 等重依赖）。

职责边界：
- 本模块只做「给定频道排期事实 + 每日上限 → 计算下一个可用发布槽位」的纯算法。
- 收集频道事实（调用 YouTube API）由调用方完成，再把 facts 传入 resolve_publish_schedule。
- daily_limit 由调用方决定来源：本机 pipeline 读 cfg.YOUTUBE_DAILY_PUBLISH_LIMIT；
  VPS 中继读请求参数 / 频道配置 / 全局配置，避免两处各自维护一份上限。
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

try:
    from zoneinfo import ZoneInfo

    YOUTUBE_SCHEDULE_LOCAL_TIMEZONE = ZoneInfo("Asia/Shanghai")
except Exception:  # pragma: no cover - tzdata 缺失时回退固定 UTC+8
    YOUTUBE_SCHEDULE_LOCAL_TIMEZONE = timezone(timedelta(hours=8))


def parse_youtube_datetime(value):
    """解析 YouTube API 日期时间为 UTC datetime，无法解析返回 None。"""
    text = str(value or "").strip()
    if not text:
        return None
    try:
        if text.endswith("Z"):
            text = text[:-1] + "+00:00"
        parsed = datetime.fromisoformat(text)
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        return parsed.astimezone(timezone.utc)
    except Exception:
        return None


def format_youtube_datetime_z(value):
    """格式化为 YouTube API 接受的 ISO8601 Z 格式。"""
    if not value:
        return ""
    parsed = value if isinstance(value, datetime) else parse_youtube_datetime(value)
    if not parsed:
        return ""
    return parsed.astimezone(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def build_daily_publish_slots(target_date, base_publish_at_local, daily_limit, tz=None):
    """构建某天的发布槽位列表（在 base 时刻到当天 23:55 之间均匀分布）。"""
    tz = tz or YOUTUBE_SCHEDULE_LOCAL_TIMEZONE
    daily_limit = max(1, int(daily_limit or 1))
    base_time = base_publish_at_local.timetz().replace(microsecond=0)
    day_start = datetime.combine(target_date, base_time, tzinfo=tz).replace(microsecond=0)
    day_end = day_start.replace(hour=23, minute=55, second=0, microsecond=0)
    if day_end <= day_start:
        day_end = day_start + timedelta(minutes=10 * max(0, daily_limit - 1))

    if daily_limit <= 1:
        return [day_start]

    interval_seconds = max(600, int((day_end - day_start).total_seconds() // max(1, daily_limit - 1)))
    slots = []
    for slot_index in range(daily_limit):
        candidate = day_start + timedelta(seconds=interval_seconds * slot_index)
        if candidate > day_end:
            candidate = day_end
        candidate = candidate.replace(microsecond=0)
        if slots and candidate <= slots[-1]:
            candidate = (slots[-1] + timedelta(minutes=10)).replace(microsecond=0)
        slots.append(candidate)
    return slots


def resolve_publish_schedule(
    facts,
    *,
    privacy_status="unlisted",
    schedule_after_hours=0,
    daily_limit=3,
    tz=None,
    now_utc=None,
    logger=None,
):
    """计算发布排期。

    参数:
        facts: collect_channel_publish_schedule_facts 的结果，需包含
            published_count_by_local_date / future_count_by_local_date /
            future_publish_times_by_local_date / latest_future_publish_at / video_count
        privacy_status: YouTube 隐私状态；非 'schedule' 时直接返回空排期
        schedule_after_hours: 基础排期延迟小时数（最小 1）
        daily_limit: 每日发布上限（>=1）
        tz: 本地时区，默认 Asia/Shanghai
        now_utc: 当前 UTC 时间（测试可注入）
        logger: 可选的 logger，用于输出排期决策日志

    返回 dict:
        publish_at / schedule_reason / local_publish_at / base_publish_at / latest_future_publish_at
    """
    tz = tz or YOUTUBE_SCHEDULE_LOCAL_TIMEZONE
    empty = {
        "publish_at": "",
        "schedule_reason": "",
        "local_publish_at": "",
        "base_publish_at": "",
        "latest_future_publish_at": "",
    }
    normalized_privacy = str(privacy_status or "unlisted").strip().lower()
    if normalized_privacy != "schedule":
        return empty

    facts = facts or {}
    daily_limit = max(1, int(daily_limit or 3))
    hours = max(1, int(schedule_after_hours or 0))
    now_utc = now_utc or datetime.now(timezone.utc)
    base_publish_at_utc = (now_utc + timedelta(hours=hours)).replace(microsecond=0)
    base_publish_at_local = base_publish_at_utc.astimezone(tz).replace(microsecond=0)

    latest_future_publish_at = facts.get("latest_future_publish_at")
    published_count_by_local_date = facts.get("published_count_by_local_date") or {}
    future_count_by_local_date = facts.get("future_count_by_local_date") or {}
    future_publish_times_by_local_date = facts.get("future_publish_times_by_local_date") or {}

    schedule_reason = "base_schedule"
    final_publish_at_local = base_publish_at_local
    final_publish_at_utc = base_publish_at_utc

    candidate_day = base_publish_at_local.date()
    base_day = candidate_day
    found_slot = False
    for day_offset in range(370):
        current_day = candidate_day + timedelta(days=day_offset)
        local_day_key = current_day.isoformat()
        reserved_count = int(published_count_by_local_date.get(local_day_key, 0) or 0) + int(
            future_count_by_local_date.get(local_day_key, 0) or 0
        )
        if reserved_count >= daily_limit:
            continue

        occupied_times = list(future_publish_times_by_local_date.get(local_day_key, []) or [])
        slots = build_daily_publish_slots(current_day, base_publish_at_local, daily_limit, tz=tz)
        earliest_allowed = base_publish_at_local if current_day == base_day else slots[0]
        for slot in slots:
            if slot < earliest_allowed:
                continue
            if any(abs((slot - occupied).total_seconds()) < 60 for occupied in occupied_times):
                continue
            final_publish_at_local = slot
            final_publish_at_utc = slot.astimezone(timezone.utc).replace(microsecond=0)
            schedule_reason = f"daily_slot_{reserved_count + 1}_of_{daily_limit}"
            found_slot = True
            break

        if not found_slot and reserved_count < daily_limit:
            fallback_anchor = max([earliest_allowed] + occupied_times) if occupied_times else earliest_allowed
            fallback_slot = (fallback_anchor + timedelta(minutes=10)).replace(microsecond=0)
            if fallback_slot.date() == current_day:
                final_publish_at_local = fallback_slot
                final_publish_at_utc = fallback_slot.astimezone(timezone.utc).replace(microsecond=0)
                schedule_reason = f"daily_fallback_{reserved_count + 1}_of_{daily_limit}"
                found_slot = True

        if found_slot:
            break

    publish_at = format_youtube_datetime_z(final_publish_at_utc)
    base_publish_at = format_youtube_datetime_z(base_publish_at_utc)
    latest_future_text = format_youtube_datetime_z(latest_future_publish_at) if latest_future_publish_at else ""

    if logger is not None:
        logger.info(
            "📅 YouTube 排期决策：reason=%s | 本地发布时间=%s | UTC发布时间=%s | 基础UTC=%s | 最晚未来定时=%s | 已扫描视频=%d",
            schedule_reason,
            final_publish_at_local.isoformat(),
            publish_at,
            base_publish_at,
            latest_future_text or "无",
            int(facts.get("video_count", 0) or 0),
        )

    return {
        "publish_at": publish_at,
        "schedule_reason": schedule_reason,
        "local_publish_at": final_publish_at_local.isoformat(),
        "base_publish_at": base_publish_at,
        "latest_future_publish_at": latest_future_text,
    }
