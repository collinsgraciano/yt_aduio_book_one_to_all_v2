"""YouTube 12 小时时长上限防护单测：时长解析、BGM padding 计入分片、上传前拦截。"""

import pytest

import pipeline.config as cfg
from pipeline import youtube as yt
from pipeline.audio import (
    estimate_chapter_duration_seconds,
    estimate_effective_chapter_duration_seconds,
    get_bgm_padding_seconds_per_chapter,
)
from pipeline.pipeline import _extract_chapters_from_book_data
from pipeline.runtime import parse_duration_to_seconds
from pipeline.state import build_split_part_plans, build_split_plan_signature


# ─── 时长解析 ───

def test_parse_duration_to_seconds_supports_fraction_and_colons():
    assert parse_duration_to_seconds("04:24") == 264
    assert parse_duration_to_seconds("01:02:03") == 3723
    assert parse_duration_to_seconds("04:24.5") == 265
    assert parse_duration_to_seconds("3600") == 3600
    assert parse_duration_to_seconds("bad") == 0
    assert parse_duration_to_seconds(None) == 0


def test_estimate_chapter_duration_handles_string_and_millisecond_fields():
    assert estimate_chapter_duration_seconds({"duration_seconds": "01:00:00"}) == 3600
    assert estimate_chapter_duration_seconds({"long": "04:24.5"}) == 265
    assert estimate_chapter_duration_seconds({"timeMillisecond": 90000}) == 90
    assert estimate_chapter_duration_seconds({"durationSeconds": "02:00"}) == 120
    assert (
        estimate_chapter_duration_seconds({})
        == cfg.UNKNOWN_CHAPTER_DURATION_FALLBACK_SECONDS
    )


def test_extract_chapters_normalizes_string_and_millisecond_durations():
    book_data = {
        "chapters_data": [
            {"id": 1, "title": "a", "duration_seconds": "01:00:00"},
            {"id": 2, "title": "b", "duration": "bad", "durationSeconds": "04:24"},
            {"id": 3, "title": "c", "timeMillisecond": 90000},
        ]
    }
    chapters = _extract_chapters_from_book_data(book_data)
    assert [c["duration_seconds"] for c in chapters] == [3600, 264, 90]


# ─── BGM padding 计入分片 ───

def test_bgm_padding_seconds_per_chapter(monkeypatch, tmp_path):
    music_dir = tmp_path / "music"
    music_dir.mkdir()
    monkeypatch.setattr(cfg, "ENABLE_BGM_MIX", True)
    monkeypatch.setattr(cfg, "MUSIC_DIR", str(music_dir))
    monkeypatch.setattr(cfg, "BGM_DUCKING_MODE", "sidechain")
    monkeypatch.setattr(cfg, "BGM_INTRO_OUTRO_SECONDS", 15)
    assert get_bgm_padding_seconds_per_chapter() == 30
    assert estimate_effective_chapter_duration_seconds({"duration_seconds": 420}) == 450

    monkeypatch.setattr(cfg, "BGM_DUCKING_MODE", "amix")
    assert get_bgm_padding_seconds_per_chapter() == 0

    monkeypatch.setattr(cfg, "BGM_DUCKING_MODE", "sidechain")
    monkeypatch.setattr(cfg, "ENABLE_BGM_MIX", False)
    assert get_bgm_padding_seconds_per_chapter() == 0


def test_split_plan_counts_bgm_padding_and_caps_thresholds(monkeypatch, tmp_path):
    music_dir = tmp_path / "music"
    music_dir.mkdir()
    monkeypatch.setattr(cfg, "ENABLE_BGM_MIX", True)
    monkeypatch.setattr(cfg, "MUSIC_DIR", str(music_dir))
    monkeypatch.setattr(cfg, "BGM_DUCKING_MODE", "sidechain")
    monkeypatch.setattr(cfg, "BGM_INTRO_OUTRO_SECONDS", 15)
    monkeypatch.setattr(cfg, "LONG_AUDIO_SPLIT_TRIGGER_HOURS", 12.0)
    monkeypatch.setattr(cfg, "LONG_AUDIO_PART_TARGET_HOURS", 11.8)

    # 原始元数据合计 42000s（11h40m）未超 12h；BGM 每章 +30s 后 45000s，必须触发分片
    chapters = [
        {"id": i + 1, "title": f"第{i + 1}章", "duration_seconds": 420}
        for i in range(100)
    ]
    plan = build_split_part_plans(chapters)

    assert plan["bgm_padding_seconds_per_chapter"] == 30
    assert plan["estimated_total_seconds"] == 45000
    assert plan["split_mode"] is True
    assert plan["split_trigger_seconds"] <= cfg.YOUTUBE_MAX_PLANNED_DURATION_SECONDS
    assert plan["part_target_seconds"] <= cfg.YOUTUBE_MAX_PLANNED_DURATION_SECONDS
    for part in plan["parts"]:
        assert part["estimated_duration_seconds"] <= plan["part_target_seconds"]
        for item in part["items"]:
            assert item["estimated_seconds"] == item["raw_estimated_seconds"] + 30


def test_split_plan_signature_changes_with_bgm_intro_outro(monkeypatch, tmp_path):
    music_dir = tmp_path / "music"
    music_dir.mkdir()
    monkeypatch.setattr(cfg, "ENABLE_BGM_MIX", True)
    monkeypatch.setattr(cfg, "MUSIC_DIR", str(music_dir))
    monkeypatch.setattr(cfg, "BGM_DUCKING_MODE", "sidechain")
    chapters = [
        {"id": 1, "title": "a", "long": "10:00"},
        {"id": 2, "title": "b", "long": "10:00"},
    ]

    monkeypatch.setattr(cfg, "BGM_INTRO_OUTRO_SECONDS", 5)
    plan1 = build_split_part_plans(chapters)
    sig1 = build_split_plan_signature(chapters, plan1)

    monkeypatch.setattr(cfg, "BGM_INTRO_OUTRO_SECONDS", 15)
    plan2 = build_split_part_plans(chapters)
    sig2 = build_split_plan_signature(chapters, plan2)

    assert sig1 != sig2


# ─── 上传前时长拦截 ───

def test_validate_video_duration_for_youtube(monkeypatch):
    monkeypatch.setattr(yt, "probe_video_duration_seconds", lambda _path: 43200)
    assert yt.validate_video_duration_for_youtube("video.mp4") == 43200

    monkeypatch.setattr(yt, "probe_video_duration_seconds", lambda _path: 43201)
    with pytest.raises(RuntimeError, match="超过 YouTube 上限"):
        yt.validate_video_duration_for_youtube("video.mp4")


def test_validate_video_duration_allows_unknown_probe(monkeypatch):
    monkeypatch.setattr(yt, "probe_video_duration_seconds", lambda _path: None)
    assert yt.validate_video_duration_for_youtube("video.mp4") is None


def test_upload_to_youtube_detailed_rejects_oversize_before_relay(monkeypatch):
    monkeypatch.setattr(yt, "probe_video_duration_seconds", lambda _path: 44000)
    monkeypatch.setattr(cfg, "YOUTUBE_OAUTH_BASE", "http://127.0.0.1:1")
    with pytest.raises(RuntimeError, match="超过 YouTube 上限"):
        yt.upload_to_youtube_detailed(
            video_path="dummy.mp4",
            title="标题",
            description="描述",
            tags="标签",
            cover_path="",
            channel_name="测试频道",
        )
