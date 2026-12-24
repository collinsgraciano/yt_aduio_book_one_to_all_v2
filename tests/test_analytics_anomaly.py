"""播放量快照异常判定单测：累计回退 / API 抖动跳过。"""

from backend.services.analytics_service import evaluate_snapshot


def _prev(views, videos):
    return {"total_views": views, "total_videos": videos}


def test_first_snapshot_always_writes():
    action, warning = evaluate_snapshot(None, {"total_views": 0, "total_videos": 6})
    assert action == "write" and warning is None


def test_growth_writes_without_warning():
    action, warning = evaluate_snapshot(_prev(100, 5), {"total_views": 150, "total_videos": 5})
    assert action == "write" and warning is None


def test_flat_writes_without_warning():
    action, warning = evaluate_snapshot(_prev(100, 5), {"total_views": 100, "total_videos": 5})
    assert action == "write" and warning is None


def test_real_drop_with_fewer_videos_writes_with_warning():
    # 一笔书廊案例：1219/12 → 0/6，视频数同步减少 → 判定真实变化，仍写入
    action, warning = evaluate_snapshot(_prev(1219, 12), {"total_views": 0, "total_videos": 6})
    assert action == "write"
    assert warning and "回退" in warning


def test_drop_without_video_change_is_skipped():
    # 落墨有声案例：11→8 但视频数增加 → 疑似 API 抖动，跳过写入
    action, warning = evaluate_snapshot(_prev(11, 5), {"total_views": 8, "total_videos": 7})
    assert action == "skip"
    assert warning and "跳过" in warning


def test_drop_with_unknown_videos_is_skipped():
    action, warning = evaluate_snapshot(_prev(50, None), {"total_views": 20, "total_videos": 5})
    assert action == "skip" and warning
