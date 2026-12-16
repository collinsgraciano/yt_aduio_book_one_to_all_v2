"""pipeline 纯逻辑单测：章节提取、分片计划、完成状态判定、停止信号、文本集合解析。"""

import pipeline.config as cfg
from pipeline.pipeline import _extract_chapters_from_book_data
from pipeline.runtime import normalize_text_items
from pipeline.state import build_split_part_plans, evaluate_split_completion_state
from pipeline.stop import StopRequested, is_stop_signal


# ─── 章节提取 ───

def test_extract_chapters_new_format():
    book_data = {
        "chapters_data": [
            {"id": 1, "title": "第一章", "mp3Url": "https://a/1.mp3", "duration_seconds": 100},
            {"id": 2, "title": "第二章", "mp3Url": "https://a/2.mp3"},
        ]
    }
    chapters = _extract_chapters_from_book_data(book_data)
    assert [c["id"] for c in chapters] == [1, 2]
    assert chapters[0]["title"] == "第一章"
    assert chapters[0]["mp3Url"] == "https://a/1.mp3"


def test_extract_chapters_nested_book_info_legacy_fields():
    book_data = {
        "bookInfo": {
            "tingChapterList": [
                {"tingChapterId": "123", "chapterName": "序章", "playUrl": "https://b/x.mp3"},
            ]
        }
    }
    chapters = _extract_chapters_from_book_data(book_data)
    assert len(chapters) == 1
    assert chapters[0]["id"] == 123
    assert chapters[0]["title"] == "序章"
    assert chapters[0]["mp3Url"] == "https://b/x.mp3"


def test_extract_chapters_handles_invalid_input():
    assert _extract_chapters_from_book_data(None) == []
    assert _extract_chapters_from_book_data({}) == []
    assert _extract_chapters_from_book_data({"chapters_data": "not-a-list"}) == []


# ─── 分片计划 ───

def _make_chapters(count: int, seconds: int) -> list[dict]:
    return [
        {"id": i + 1, "title": f"第{i + 1}章", "duration_seconds": seconds}
        for i in range(count)
    ]


def test_build_split_part_plans_short_book_not_split(monkeypatch):
    monkeypatch.setattr(cfg, "LONG_AUDIO_SPLIT_TRIGGER_HOURS", 12.0)
    monkeypatch.setattr(cfg, "LONG_AUDIO_PART_TARGET_HOURS", 11.8)
    chapters = _make_chapters(6, 3600)  # 6 小时，未超过 12 小时触发线
    plan = build_split_part_plans(chapters)
    assert plan["split_mode"] is False
    assert len(plan["parts"]) == 1
    assert plan["parts"][0]["chapter_start_index"] == 1
    assert plan["parts"][0]["chapter_end_index"] == 6


def test_build_split_part_plans_splits_and_keeps_order(monkeypatch):
    monkeypatch.setattr(cfg, "LONG_AUDIO_SPLIT_TRIGGER_HOURS", 10.0)
    monkeypatch.setattr(cfg, "LONG_AUDIO_PART_TARGET_HOURS", 5.0)
    chapters = _make_chapters(12, 3600)  # 12 小时 > 10 小时，按 5 小时切片
    plan = build_split_part_plans(chapters)
    assert plan["split_mode"] is True
    assert len(plan["parts"]) >= 2

    # 每个分片不超过目标时长，章节索引连续且无遗漏
    seen_indexes = []
    for part in plan["parts"]:
        assert part["estimated_duration_seconds"] <= 5 * 3600
        indexes = [item["source_index"] for item in part["items"]]
        assert indexes[0] == part["chapter_start_index"]
        assert indexes[-1] == part["chapter_end_index"]
        seen_indexes.extend(indexes)
    assert seen_indexes == list(range(1, 13))


# ─── 完成状态判定 ───

def test_evaluate_split_completion_requires_all_parts(monkeypatch):
    monkeypatch.setattr(cfg, "ENABLE_YOUTUBE_UPLOAD", False)
    monkeypatch.setattr(cfg, "ENABLE_VIDEO_GENERATION", False)
    state = {
        "mode": "standard",
        "part_count": 2,
        "parts": [{"status": "completed"}, {"status": "pending"}],
    }
    info = evaluate_split_completion_state(state)
    assert info["part_count"] == 2
    assert info["completed_part_count"] == 1
    assert info["all_parts_completed"] is False
    assert info["fully_completed"] is False

    state["parts"][1]["status"] = "completed"
    info2 = evaluate_split_completion_state(state)
    assert info2["all_parts_completed"] is True
    assert info2["fully_completed"] is True


# ─── 停止信号 ───

def test_stop_signal_detection():
    assert is_stop_signal(StopRequested()) is True
    assert is_stop_signal(StopRequested("自定义文案")) is True
    assert is_stop_signal("用户手动停止") is True
    assert is_stop_signal(RuntimeError("用户手动停止")) is True
    assert is_stop_signal(RuntimeError("网络超时")) is False
    assert is_stop_signal("") is False
    assert is_stop_signal(None) is False


# ─── 文本集合解析 ───

def test_normalize_text_items_formats():
    assert normalize_text_items(None) == []
    assert normalize_text_items("") == []
    assert normalize_text_items("a,b") == ["a", "b"]
    assert normalize_text_items(["a", "b"]) == ["a", "b"]
    assert normalize_text_items('{"a","b"}') == ["a", "b"]
    assert normalize_text_items('{"a,b","c"}') == ["a,b", "c"]
