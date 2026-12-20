"""YouTube 共享排期算法单测（本机 pipeline 与 VPS 中继共用同一份实现）。"""

from datetime import datetime, timezone

from pipeline import youtube_schedule as ys


def _local_dt(text: str) -> datetime:
    return datetime.fromisoformat(text).replace(tzinfo=ys.YOUTUBE_SCHEDULE_LOCAL_TIMEZONE)


def test_non_schedule_privacy_returns_empty():
    facts = {"published_count_by_local_date": {}, "video_count": 0}
    for privacy in ("unlisted", "private", "public", ""):
        result = ys.resolve_publish_schedule(facts, privacy_status=privacy)
        assert result["publish_at"] == ""
        assert result["schedule_reason"] == ""


def test_base_schedule_without_existing_videos():
    now_utc = datetime(2026, 1, 1, 0, 0, tzinfo=timezone.utc)  # 上海 08:00
    result = ys.resolve_publish_schedule(
        {"published_count_by_local_date": {}, "video_count": 0},
        privacy_status="schedule",
        schedule_after_hours=2,
        daily_limit=3,
        now_utc=now_utc,
    )
    # base = 上海 10:00 => UTC 02:00，首个槽位即 base
    assert result["publish_at"] == "2026-01-01T02:00:00Z"
    assert result["local_publish_at"].startswith("2026-01-01T10:00:00")
    assert result["schedule_reason"] == "daily_slot_1_of_3"


def test_exhausted_day_moves_to_next_day_first_slot():
    now_utc = datetime(2026, 1, 1, 0, 0, tzinfo=timezone.utc)
    result = ys.resolve_publish_schedule(
        {
            "published_count_by_local_date": {"2026-01-01": 3},
            "future_count_by_local_date": {},
            "video_count": 3,
        },
        privacy_status="schedule",
        schedule_after_hours=2,
        daily_limit=3,
        now_utc=now_utc,
    )
    assert result["publish_at"] == "2026-01-02T02:00:00Z"
    assert result["schedule_reason"] == "daily_slot_1_of_3"


def test_occupied_slot_picks_next_slot_same_day():
    now_utc = datetime(2026, 1, 1, 0, 0, tzinfo=timezone.utc)
    occupied_local = _local_dt("2026-01-01T10:00:00")
    result = ys.resolve_publish_schedule(
        {
            "published_count_by_local_date": {},
            "future_count_by_local_date": {"2026-01-01": 1},
            "future_publish_times_by_local_date": {"2026-01-01": [occupied_local]},
            "video_count": 1,
        },
        privacy_status="schedule",
        schedule_after_hours=2,
        daily_limit=3,
        now_utc=now_utc,
    )
    assert result["publish_at"] == "2026-01-01T08:57:30Z"
    assert result["schedule_reason"] == "daily_slot_2_of_3"


def test_daily_limit_one_schedules_at_base_and_next_day():
    now_utc = datetime(2026, 1, 1, 0, 0, tzinfo=timezone.utc)
    result = ys.resolve_publish_schedule(
        {
            "published_count_by_local_date": {"2026-01-01": 1},
            "video_count": 1,
        },
        privacy_status="schedule",
        schedule_after_hours=2,
        daily_limit=1,
        now_utc=now_utc,
    )
    assert result["publish_at"] == "2026-01-02T02:00:00Z"
    assert result["schedule_reason"] == "daily_slot_1_of_1"


def test_parse_and_format_helpers():
    parsed = ys.parse_youtube_datetime("2026-01-01T02:00:00Z")
    assert parsed == datetime(2026, 1, 1, 2, 0, tzinfo=timezone.utc)
    assert ys.format_youtube_datetime_z(parsed) == "2026-01-01T02:00:00Z"
    assert ys.parse_youtube_datetime("bad") is None
    assert ys.format_youtube_datetime_z(None) == ""
