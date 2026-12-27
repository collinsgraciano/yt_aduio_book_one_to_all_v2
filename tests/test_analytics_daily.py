"""播放统计「按日数据」单测：月份解析、整月补齐、回退处理、口径一致。"""

from datetime import date

import pytest

from backend.services import analytics_service as svc


def _row(d, raw, channels=2, regressed=0):
    return {
        "stat_date": date.fromisoformat(d),
        "raw_daily_views": raw,
        "channel_count": channels,
        "regressed_channels": regressed,
    }


def test_parse_month_default_and_valid():
    assert svc.parse_month(None, today=date(2026, 12, 27)) == (2026, 12)
    assert svc.parse_month("", today=date(2026, 12, 27)) == (2026, 12)
    assert svc.parse_month("2026-02") == (2026, 2)
    assert svc.parse_month(" 2025-11 ") == (2025, 11)


@pytest.mark.parametrize("bad", ["2026-13", "2026-00", "2026-1", "202612", "abcd-12", "1999-01", "2026-12-01"])
def test_parse_month_invalid(bad):
    with pytest.raises(ValueError):
        svc.parse_month(bad)


def test_month_bounds_leap_year():
    start, end, days = svc.month_bounds(2024, 2)
    assert start == date(2024, 2, 1)
    assert end == date(2024, 2, 29)
    assert days == 29
    assert svc.month_bounds(2026, 12)[2] == 31


def test_shift_month_cross_year():
    assert svc.shift_month(2026, 12, 1) == (2027, 1)
    assert svc.shift_month(2026, 1, -1) == (2025, 12)
    assert svc.shift_month(2026, 12, -11) == (2026, 1)


def test_build_daily_series_full_month_and_summary():
    rows = [
        _row("2026-12-01", 100, channels=2),
        _row("2026-12-02", -50, channels=2, regressed=1),
        _row("2026-12-05", 0, channels=3),
        _row("2026-12-27", 200, channels=4),
    ]
    data = svc.build_daily_series(
        2026, 12, rows, today=date(2026, 12, 27),
        min_month="2026-11", max_month="2026-12",
    )

    assert data["month"] == "2026-12"
    assert data["month_label"] == "2026年12月"
    assert data["first_weekday"] == 2  # 2026-12-01 周二
    assert data["days_in_month"] == 31
    assert len(data["days"]) == 31
    assert data["prev_month"] == "2026-11"
    assert data["next_month"] == "2027-01"
    assert data["min_month"] == "2026-11"
    assert data["max_month"] == "2026-12"

    d1, d2, d3, d5 = data["days"][0], data["days"][1], data["days"][2], data["days"][4]
    assert d1["daily_views"] == 100 and d1["has_data"] and not d1["regressed"]
    assert d1["channels"] == 2 and not d1["is_future"]
    # 累计回退：展示 0 并标记，原始负值保留
    assert d2["daily_views"] == 0 and d2["raw_daily_views"] == -50
    assert d2["has_data"] and d2["regressed"]
    # 真实 0 播放：有数据但不是回退
    assert d5["daily_views"] == 0 and d5["has_data"] and not d5["regressed"]
    # 无快照日期：null
    assert d3["daily_views"] is None and not d3["has_data"]

    today_item = data["days"][26]
    assert today_item["is_today"] and not today_item["is_future"]
    assert data["days"][27]["is_future"] and data["days"][27]["daily_views"] is None

    s = data["summary"]
    assert s["total_views"] == 300
    assert s["raw_total_views"] == 250
    assert s["active_days"] == 4
    assert s["avg_daily"] == 75
    assert s["regressed_days"] == 1
    assert s["best_day"] == {"date": "2026-12-27", "day": 27, "daily_views": 200}


def test_build_daily_series_empty_month():
    data = svc.build_daily_series(
        2026, 12, [], today=date(2026, 12, 27),
        min_month=None, max_month="2026-12",
    )
    assert len(data["days"]) == 31
    assert all(d["daily_views"] is None and not d["has_data"] for d in data["days"])
    s = data["summary"]
    assert s["total_views"] is None and s["avg_daily"] is None
    assert s["active_days"] == 0 and s["best_day"] is None
    # min_month 缺省回落到当前查询月份
    assert data["min_month"] == "2026-12"


def test_build_daily_series_accepts_string_dates():
    rows = [{"stat_date": "2026-02-01", "raw_daily_views": 7, "channel_count": 1}]
    data = svc.build_daily_series(2026, 2, rows, today=date(2026, 2, 10), max_month="2026-02")
    assert data["days"][0]["daily_views"] == 7
    assert data["days_in_month"] == 28


def test_get_daily_stats_queries_month_and_bounds(monkeypatch):
    captured = {}

    def fake_fetch_all(stmt, params=None):
        captured["all_params"] = params
        return [_row("2026-12-01", 42, channels=1)]

    def fake_fetch_one(stmt, params=None):
        return {"min_date": date(2026, 10, 5), "max_date": date(2026, 12, 27)}

    monkeypatch.setattr(svc, "fetch_all", fake_fetch_all)
    monkeypatch.setattr(svc, "fetch_one", fake_fetch_one)
    monkeypatch.setattr(svc, "_today", lambda: date(2026, 12, 27))

    data = svc.get_daily_stats("2026-12")
    assert captured["all_params"] == (date(2026, 12, 31), date(2026, 12, 1))
    assert data["month"] == "2026-12"
    assert data["min_month"] == "2026-10"
    assert data["max_month"] == "2026-12"
    assert data["days"][0]["daily_views"] == 42
    assert data["summary"]["total_views"] == 42


def test_get_daily_stats_rejects_bad_month():
    with pytest.raises(ValueError):
        svc.get_daily_stats("2026-13")
