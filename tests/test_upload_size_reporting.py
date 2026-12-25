"""上传文件大小汇报（分片明细 + 顶层汇总）单测。

覆盖：
- 分片视频大小在生成后落库（part_state.video_size_bytes），缺失时回退 stat 文件；
- build_part_result_record 输出每片 video_size_bytes；
- sync_result_from_split_state 汇总已完成分片的 upload_total_bytes；
- Worker 结果层新增 upload_total_bytes / upload_total_mb / part_upload_sizes。
"""

import importlib.util
import pathlib
import sys

import pytest

from pipeline.pipeline import (
    BookResult,
    _part_upload_size_bytes,
    _safe_local_file_size_bytes,
    build_part_result_record,
    sync_result_from_split_state,
)

ROOT = pathlib.Path(__file__).resolve().parents[1]
WORKER_DIR = ROOT / "hf_workers" / "unified_worker"


@pytest.fixture(scope="module")
def worker_app():
    sys.path.insert(0, str(WORKER_DIR))
    try:
        spec = importlib.util.spec_from_file_location(
            "unified_worker_app_upload_size_test", WORKER_DIR / "app.py"
        )
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
    finally:
        if str(WORKER_DIR) in sys.path:
            sys.path.remove(str(WORKER_DIR))
    return mod


def _split_plan():
    return {
        "parts": [
            {
                "part_index": 1,
                "chapter_start_index": 0,
                "chapter_end_index": 0,
                "items": [{"chapter_id": "c1"}],
                "estimated_duration_seconds": 100,
            },
            {
                "part_index": 2,
                "chapter_start_index": 1,
                "chapter_end_index": 1,
                "items": [{"chapter_id": "c2"}],
                "estimated_duration_seconds": 100,
            },
        ]
    }


def test_safe_file_size_bytes_handles_missing_and_existing(tmp_path):
    assert _safe_local_file_size_bytes("") == 0
    assert _safe_local_file_size_bytes(str(tmp_path / "missing.mp4")) == 0

    target = tmp_path / "part_01_final.mp4"
    target.write_bytes(b"x" * 1234)
    assert _safe_local_file_size_bytes(str(target)) == 1234


def test_part_upload_size_prefers_persisted_value(tmp_path):
    target = tmp_path / "part.mp4"
    target.write_bytes(b"y" * 4096)

    # 持久化值优先于现场 stat（文件已被清理时也能保留历史大小）
    assert _part_upload_size_bytes({"video_size_bytes": 987654, "video_path": str(target)}) == 987654
    # 旧状态没有该字段时回退 stat 现存文件
    assert _part_upload_size_bytes({"video_path": str(target)}) == 4096
    # 文件已清理且无持久化值 -> 0，不抛异常
    assert _part_upload_size_bytes({"video_path": str(tmp_path / "gone.mp4")}) == 0
    assert _part_upload_size_bytes(None) == 0


def test_build_part_result_record_includes_video_size_bytes(tmp_path):
    video = tmp_path / "part_01_final.mp4"
    video.write_bytes(b"z" * 2048)
    record = build_part_result_record(
        _split_plan()["parts"][0],
        {"status": "completed", "video_path": str(video), "youtube_url": "https://youtu.be/a"},
    )
    assert record["video_size_bytes"] == 2048

    record_persisted = build_part_result_record(
        _split_plan()["parts"][0],
        {"status": "completed", "video_size_bytes": 555555},
    )
    assert record_persisted["video_size_bytes"] == 555555


def test_sync_result_from_split_state_sums_completed_parts():
    result = BookResult(book_id="30089712", book_name="测试书")
    state = {
        "mode": "split_upload",
        "part_count": 2,
        "parts": [
            {
                "part_index": 1,
                "status": "completed",
                "video_path": "",
                "video_size_bytes": 1048576,
                "youtube_url": "https://youtu.be/a",
            },
            {
                "part_index": 2,
                "status": "pending",
                "video_path": "",
                "video_size_bytes": 524288,
                "youtube_url": "",
            },
        ],
    }

    sync_result_from_split_state(result, state, _split_plan())

    # 仅统计已完成分片；未完成分片即使已有临时视频大小也不计入上传总量
    assert result.upload_total_bytes == 1048576
    assert result.completed_part_count == 1
    assert [item["video_size_bytes"] for item in result.part_results] == [1048576, 524288]


def test_worker_result_serializes_part_sizes_and_totals(worker_app):
    result = BookResult(book_id="30089712", book_name="测试书")
    result.part_count = 2
    result.completed_part_count = 2
    result.part_results = [
        {"part_index": 1, "status": "completed", "video_size_bytes": 1048576, "youtube_url": "https://youtu.be/a"},
        {"part_index": 2, "status": "completed", "video_size_bytes": 2097152, "youtube_url": "https://youtu.be/b"},
    ]
    result.upload_total_bytes = 3145728

    items = worker_app._serialize_split_upload_sizes(result)
    assert items == [
        {
            "part_index": 1,
            "status": "completed",
            "video_size_bytes": 1048576,
            "video_size_mb": 1.0,
            "youtube_url": "https://youtu.be/a",
        },
        {
            "part_index": 2,
            "status": "completed",
            "video_size_bytes": 2097152,
            "video_size_mb": 2.0,
            "youtube_url": "https://youtu.be/b",
        },
    ]

    failure = worker_app._build_pipeline_failure_result(result, "30089712", "测试书", 7360)
    assert failure["upload_total_bytes"] == 3145728
    assert failure["upload_total_mb"] == 3.0
    assert failure["part_upload_sizes"] == items

    # 非分片任务不输出分片明细
    single = BookResult(book_id="1", book_name="单本", upload_total_bytes=1024 * 1024)
    single_result = worker_app._build_pipeline_failure_result(single, "1", "单本", 10)
    assert single_result["upload_total_bytes"] == 1048576
    assert single_result["upload_total_mb"] == 1.0
    assert single_result["part_upload_sizes"] == []


def test_single_book_finalize_records_upload_size_via_podcast_patch(tmp_path):
    """单本模式：运行时生效的是 podcast 覆盖版 finalize_book_result，也必须记录 MP4 字节数。

    回归 job 567（铁浆 30073816）：podcast 版单本分支漏了 upload_total_bytes 赋值，
    导致 success 任务 upload_total_mb 为 0。
    """
    import pipeline  # noqa: F401  触发 podcast monkey-patch 安装
    from pipeline import pipeline as pipeline_mod
    from pipeline.podcast import finalize_book_result as podcast_finalize

    # 确认运行时确实用的是 podcast 覆盖版
    assert pipeline_mod.finalize_book_result is podcast_finalize

    video = tmp_path / "铁浆_final.mp4"
    video.write_bytes(b"v" * 3072)
    audio = tmp_path / "铁浆_mixed.mp3"
    audio.write_bytes(b"a" * 16)

    result = BookResult(book_id="30073816", book_name="铁浆")
    result.merged_audio_path = str(audio)
    result.video_path = str(video)
    result.youtube_url = "https://youtu.be/020SmN5xdS4"

    result = podcast_finalize(result, str(tmp_path))

    assert result.video_ready is True
    assert result.success is True
    assert result.upload_total_bytes == 3072

