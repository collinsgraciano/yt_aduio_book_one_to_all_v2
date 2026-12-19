"""定时调度纯逻辑单测：cron 计算、随机窗口、参数校验。"""

from datetime import datetime, timezone

import pytest

from backend.services import scheduler_service as ss


def test_normalize_schedule_mode():
    assert ss.normalize_schedule_mode(None) == "cron"
    assert ss.normalize_schedule_mode("") == "cron"
    assert ss.normalize_schedule_mode("CRON") == "cron"
    assert ss.normalize_schedule_mode("daily_random") == "daily_random"
    with pytest.raises(ValueError):
        ss.normalize_schedule_mode("weekly")


def test_compute_next_run_cron_utc():
    base = datetime(2026, 1, 1, 0, 0, tzinfo=timezone.utc)
    nxt = ss.compute_next_run({"schedule_mode": "cron", "cron_expr": "0 9 * * *"}, from_time=base)
    assert nxt == datetime(2026, 1, 1, 9, 0, tzinfo=timezone.utc)

    nxt2 = ss.compute_next_run({"schedule_mode": "cron", "cron_expr": "30 8 * * *"},
                               from_time=datetime(2026, 1, 1, 9, 0, tzinfo=timezone.utc))
    assert nxt2 == datetime(2026, 1, 2, 8, 30, tzinfo=timezone.utc)


def test_hhmm_parse_and_format():
    assert ss._parse_hhmm("09:30") == 570
    assert ss._parse_hhmm("0:00") == 0
    assert ss._parse_hhmm("24:00") is None
    assert ss._parse_hhmm("ab:cd") is None
    assert ss._format_hhmm(570) == "09:30"
    assert ss._format_hhmm(1440) == "00:00"


def test_validate_random_window():
    assert ss.validate_random_window("09:00", "10:30") == (540, 630)
    with pytest.raises(ValueError):
        ss.validate_random_window("10:00", "10:00")  # 结束必须晚于开始
    with pytest.raises(ValueError):
        ss.validate_random_window("23:00", "01:00")  # 不支持跨天
    with pytest.raises(ValueError):
        ss.validate_random_window("", "10:00")


def test_daily_random_stays_inside_window():
    local_tz = ss._local_tz()
    base_local = datetime.now(local_tz).replace(hour=8, minute=0, second=0, microsecond=0)
    base_utc = base_local.astimezone(timezone.utc)

    task = {"schedule_mode": "daily_random", "random_start": "09:00", "random_end": "09:30"}
    chosen = ss.compute_next_run(task, from_time=base_utc)
    chosen_local = chosen.astimezone(local_tz)
    assert chosen.tzinfo is not None
    assert chosen_local.date() == base_local.date()
    minutes = chosen_local.hour * 60 + chosen_local.minute
    assert 9 * 60 <= minutes <= 9 * 60 + 30

    # next_day=True：强制落在明天的窗口内（同一天最多执行一次）
    tomorrow = ss.compute_next_run(task, from_time=base_utc, next_day=True).astimezone(local_tz)
    assert tomorrow.date() == base_local.date().fromordinal(base_local.date().toordinal() + 1)
    assert 9 * 60 <= tomorrow.hour * 60 + tomorrow.minute <= 9 * 60 + 30


def test_build_auto_task_kwargs_from_template():
    template = {
        "name": "模板任务",
        "category": "文学小说",
        "group_name": "A组",
        "config_overrides": {
            "PROJECT_FLAG": "雾隐书途",
            "TARGET_CATEGORY": "文学小说",
            "MAX_PROCESS_COUNT": 1,
        },
        "schedule_mode": "cron",
        "cron_expr": "0 3 * * *",
        "is_enabled": False,
    }
    kw = ss.build_auto_task_kwargs(template, "新频道X")
    assert kw["channel_name"] == "新频道X"
    assert kw["schedule_mode"] == "daily_random"
    assert (kw["random_start"], kw["random_end"]) == ("01:00", "23:00")
    assert kw["cron_expr"] == ""
    assert kw["is_enabled"] is True
    assert kw["name"] == "模板任务"
    assert kw["category"] == "文学小说"
    assert kw["group_name"] == "A组"
    assert kw["config_overrides"]["PROJECT_FLAG"] == "新频道X"
    assert kw["config_overrides"]["TARGET_CATEGORY"] == "文学小说"
    # 不修改模板原始字典
    assert template["config_overrides"]["PROJECT_FLAG"] == "雾隐书途"

    # config_overrides 为 JSON 字符串 / 缺失时也能处理
    kw2 = ss.build_auto_task_kwargs({"config_overrides": '{"PROJECT_FLAG": "旧"}'}, "C2")
    assert kw2["config_overrides"] == {"PROJECT_FLAG": "C2"}
    kw3 = ss.build_auto_task_kwargs({}, "C3")
    assert kw3["config_overrides"] is None
    assert kw3["category"] == "" and kw3["group_name"] == ""

    # 生成的窗口本身是合法的随机窗口
    sm, em = ss.validate_random_window(kw["random_start"], kw["random_end"])
    assert sm == 60 and em == 23 * 60


def test_normalize_auto_task_config():
    # 空/非法输入回落到默认值
    assert ss.normalize_auto_task_config(None) == {
        "enabled": True, "template_id": 18, "random_start": "01:00", "random_end": "23:00",
    }
    assert ss.normalize_auto_task_config("bad")["template_id"] == 18
    # 正常配置原样保留并规范化 HH:MM
    cfg = ss.normalize_auto_task_config({
        "enabled": False, "template_id": "19", "random_start": "2:05", "random_end": "22:30",
    })
    assert cfg == {"enabled": False, "template_id": 19, "random_start": "02:05", "random_end": "22:30"}
    # 非法模板 ID / 非法窗口回落到默认值
    bad = ss.normalize_auto_task_config({
        "enabled": True, "template_id": -1, "random_start": "23:00", "random_end": "01:00",
    })
    assert bad["template_id"] == 18
    assert (bad["random_start"], bad["random_end"]) == ("01:00", "23:00")


def test_batch_set_overrides_merge_replace_clear(monkeypatch):
    rows = {
        1: {"schedule_id": 1, "config_overrides": {"A": 1, "B": "x"}},
        2: {"schedule_id": 2, "config_overrides": None},
    }
    calls = []

    def fake_fetch_all(statement, params=None):
        return [dict(rows[i]) for i in (params[0] if params else []) if i in rows]

    def fake_execute(statement, params=None):
        new_val, sid = params
        rows[sid]["config_overrides"] = new_val.obj if new_val is not None else None
        calls.append((sid, params[0]))
        return 1

    monkeypatch.setattr(ss, "fetch_all", fake_fetch_all)
    monkeypatch.setattr(ss, "execute", fake_execute)

    # merge：只改 C、删除 A，保留 B；不存在的任务计入 skipped
    res = ss.batch_set_scheduled_tasks_overrides([1, 2, 99], {"A": None, "C": True}, mode="merge")
    assert res["updated"] == 2 and res["skipped"] == 1 and res["keys"] == ["C"]
    assert rows[1]["config_overrides"] == {"B": "x", "C": True}
    assert rows[2]["config_overrides"] == {"C": True}

    # 合并后无变化的任务计入 skipped
    calls.clear()
    res = ss.batch_set_scheduled_tasks_overrides([2], {"C": True}, mode="merge")
    assert res["updated"] == 0 and res["skipped"] == 1 and not calls

    # replace：整体替换；空对象 = 清除全部覆盖（写入 None）
    calls.clear()
    res = ss.batch_set_scheduled_tasks_overrides([1, 2], {"D": 2}, mode="replace")
    assert res["updated"] == 2 and rows[1]["config_overrides"] == {"D": 2} and rows[2]["config_overrides"] == {"D": 2}
    calls.clear()
    res = ss.batch_set_scheduled_tasks_overrides([1, 2], {}, mode="replace")
    assert res["updated"] == 2 and res["cleared"] == 2 and rows[1]["config_overrides"] is None and rows[2]["config_overrides"] is None
    assert all(v is None for _, v in calls)

    with pytest.raises(ValueError):
        ss.batch_set_scheduled_tasks_overrides([1], {"X": [1]}, mode="merge")
    with pytest.raises(ValueError):
        ss.batch_set_scheduled_tasks_overrides([1], {}, mode="bad")
