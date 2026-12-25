"""定时调度纯逻辑单测：cron 计算、随机窗口、参数校验。"""

from datetime import datetime, timedelta, timezone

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


def test_interval_next_run_within_jitter():
    """daily_random 间隔：锚点 + 24 小时 ± 30 分钟。"""
    anchor = datetime(2026, 1, 1, 12, 0, tzinfo=timezone.utc)
    for _ in range(50):
        nxt = ss._interval_next_run(anchor)
        assert nxt.tzinfo is not None
        delta = nxt - anchor
        low = timedelta(hours=24, minutes=-ss.INTERVAL_JITTER_MINUTES)
        high = timedelta(hours=24, minutes=ss.INTERVAL_JITTER_MINUTES)
        assert low <= delta <= high
        assert nxt.second == 0 and nxt.microsecond == 0

    # 无时区锚点按 UTC 处理
    naive = ss._interval_next_run(datetime(2026, 1, 1, 12, 0))
    assert naive.tzinfo is not None


def test_compute_next_run_after_execution():
    """执行完成后：daily_random 按「执行时刻 + 24h ± 30min」排下一次；cron 从执行时刻起算。"""
    executed = datetime(2026, 1, 1, 12, 0, tzinfo=timezone.utc)
    random_task = {"schedule_mode": "daily_random", "random_start": "01:00", "random_end": "23:00"}
    for _ in range(20):
        nxt = ss._compute_next_run_after_execution(random_task, executed)
        delta = nxt - executed
        assert timedelta(hours=23, minutes=30) <= delta <= timedelta(hours=24, minutes=30)
        # 不会在 24 小时后跑进随机窗口的其它时间点（不受窗口影响）
        assert nxt >= executed + timedelta(hours=23, minutes=30)

    cron_task = {"schedule_mode": "cron", "cron_expr": "0 9 * * *"}
    assert ss._compute_next_run_after_execution(cron_task, executed) == \
        datetime(2026, 1, 2, 9, 0, tzinfo=timezone.utc)


def test_enable_daily_random_keeps_24h_interval():
    """启用/恢复时：距上次执行不足约 24 小时则排在「上次执行 + 24h ± 30min」，
    已超过约 24 小时或从未执行则回落到随机窗口（打散用）。"""
    local_tz = ss._local_tz()
    base_local = datetime.now(local_tz).replace(hour=8, minute=0, second=0, microsecond=0)
    base_utc = base_local.astimezone(timezone.utc)
    task = {"schedule_mode": "daily_random", "random_start": "09:00", "random_end": "09:30"}

    # 3 小时前刚执行过 → 必须排在 约 21 小时后（last_run + 24h ± 30min），不能马上又在今天窗口执行
    ran_recently = {**task, "last_run_at": base_utc - timedelta(hours=3)}
    nxt = ss._compute_next_run_on_enable(ran_recently, from_time=base_utc)
    delta = nxt - ran_recently["last_run_at"]
    assert timedelta(hours=23, minutes=30) <= delta <= timedelta(hours=24, minutes=30)
    assert nxt > base_utc

    # 30 小时前执行过（已超过 24h ± 30min）→ 回落到随机窗口（今天 09:00–09:30，因为基准 08:00 还没到）
    ran_long_ago = {**task, "last_run_at": base_utc - timedelta(hours=30)}
    nxt2 = ss._compute_next_run_on_enable(ran_long_ago, from_time=base_utc).astimezone(local_tz)
    assert nxt2.date() == base_local.date()
    assert 9 * 60 <= nxt2.hour * 60 + nxt2.minute <= 9 * 60 + 30

    # 从未执行过 → 随机窗口（今天）
    nxt3 = ss._compute_next_run_on_enable(task, from_time=base_utc).astimezone(local_tz)
    assert nxt3.date() == base_local.date()
    assert 9 * 60 <= nxt3.hour * 60 + nxt3.minute <= 9 * 60 + 30

    # 上次执行是 24.5 小时后仍在窗口外也满足间隔约束的边界：20 小时前执行过但「+24h-30min」已在未来
    ran_20h = {**task, "last_run_at": base_utc - timedelta(hours=20)}
    nxt4 = ss._compute_next_run_on_enable(ran_20h, from_time=base_utc)
    delta4 = nxt4 - ran_20h["last_run_at"]
    assert timedelta(hours=23, minutes=30) <= delta4 <= timedelta(hours=24, minutes=30)

    # cron 模式行为不变：从当前时刻起算下一个未来触发点，不受 last_run_at 影响
    cron_task = {"schedule_mode": "cron", "cron_expr": "0 9 * * *", "last_run_at": base_utc}
    assert ss._compute_next_run_on_enable(cron_task, from_time=base_utc) == \
        ss.compute_next_run(cron_task, from_time=base_utc)


def test_record_run_result_uses_interval_for_daily_random(monkeypatch):
    """_record_run_result：daily_random 执行后 next_run_at ≈ now + 24h ± 30min，并写回 last_run_at。"""
    captured = {}

    def fake_fetch_one(statement, params=None):
        return {"cron_expr": "", "is_enabled": True, "schedule_mode": "daily_random",
                "random_start": "01:00", "random_end": "23:00"}

    def fake_execute(statement, params=None):
        captured["params"] = params
        return 1

    monkeypatch.setattr(ss, "fetch_one", fake_fetch_one)
    monkeypatch.setattr(ss, "execute", fake_execute)

    before = datetime.now(timezone.utc)
    ss._record_run_result(42, "success", "投递 3 个任务")
    after = datetime.now(timezone.utc)
    last_run, status, message, next_run, sid = captured["params"]
    assert sid == 42 and status == "success" and message == "投递 3 个任务"
    assert before - timedelta(seconds=1) <= last_run <= after + timedelta(seconds=1)
    delta = next_run - last_run
    assert timedelta(hours=23, minutes=30) <= delta <= timedelta(hours=24, minutes=30)

    # 已禁用任务：next_run_at 置空
    captured.clear()
    monkeypatch.setattr(ss, "fetch_one", lambda s, p=None: fake_fetch_one(s, p) | {"is_enabled": False})
    ss._record_run_result(42, "failed", "x")
    assert captured["params"][3] is None


def test_set_enabled_uses_no_duplicate_schedule(monkeypatch):
    """set_scheduled_task_enabled 启用刚执行过的随机任务时，next_run_at 排在约 24 小时后而非窗口内。"""
    now = datetime.now(timezone.utc)
    last_run = now - timedelta(hours=2)
    row = {
        "schedule_id": 7,
        "is_enabled": False,
        "schedule_mode": "daily_random",
        "random_start": "00:00",
        "random_end": "23:59",
        "last_run_at": last_run,
    }
    captured = {}

    def fake_fetch_one(statement, params=None):
        return dict(row)

    def fake_execute(statement, params=None):
        captured["enabled"], captured["next_run"], captured["sid"] = params
        return 1

    monkeypatch.setattr(ss, "fetch_one", fake_fetch_one)
    monkeypatch.setattr(ss, "execute", fake_execute)

    res = ss.set_scheduled_task_enabled(7, True)
    assert res["changed"] is True
    assert captured["enabled"] is True and captured["sid"] == 7
    delta = captured["next_run"] - last_run
    assert timedelta(hours=23, minutes=30) <= delta <= timedelta(hours=24, minutes=30)

    # 已处于目标状态 → 幂等跳过，不写库
    row["is_enabled"] = True
    captured.clear()
    res2 = ss.set_scheduled_task_enabled(7, True)
    assert res2["changed"] is False and not captured


def test_compute_skip_today_next_run_daily_random():
    """跳过今天（daily_random）：下次 ≈ now + 24h ± 30min，且一定落在明天（按传入时区）。"""
    task = {"schedule_mode": "daily_random", "random_start": "01:00", "random_end": "23:00"}
    # 北京时间 2026-01-01 14:00（UTC 06:00）
    now = datetime(2026, 1, 1, 6, 0, tzinfo=timezone.utc)
    for _ in range(20):
        nxt = ss.compute_skip_today_next_run(task, now=now, tz_offset_minutes=480)
        delta = nxt - now
        assert timedelta(hours=23, minutes=30) <= delta <= timedelta(hours=24, minutes=30)
        # 明天（北京时间 2026-01-02 00:00 = UTC 2026-01-01 16:00）之后
        assert nxt >= datetime(2026, 1, 1, 16, 0, tzinfo=timezone.utc)

    # 边界：北京时间刚过 0:10（UTC 前一天 16:10），now+24h-30min 仍落在今天（北京时间 23:40）
    now_edge = datetime(2025, 12, 31, 16, 10, tzinfo=timezone.utc)
    tomorrow_start = datetime(2026, 1, 1, 16, 0, tzinfo=timezone.utc)  # 北京 2026-01-02 00:00
    nxt_edge = ss.compute_skip_today_next_run(task, now=now_edge, tz_offset_minutes=480)
    assert tomorrow_start <= nxt_edge <= tomorrow_start + timedelta(minutes=60)


def test_compute_skip_today_next_run_cron():
    """跳过今天（cron）：跳过今天剩余触发点，取明天（按传入时区）第一个触发点。"""
    now = datetime(2026, 1, 1, 6, 0, tzinfo=timezone.utc)  # 北京 2026-01-01 14:00

    # 每天 UTC 09:00（北京 17:00，今天还没到）→ 跳过后取明天 UTC 09:00
    nxt = ss.compute_skip_today_next_run(
        {"schedule_mode": "cron", "cron_expr": "0 9 * * *"}, now=now, tz_offset_minutes=480)
    assert nxt == datetime(2026, 1, 2, 9, 0, tzinfo=timezone.utc)

    # UTC 23:30（北京次日 07:30）→ 已属于明天，跳过后仍取今天 UTC 23:30（即北京明天 07:30）
    nxt2 = ss.compute_skip_today_next_run(
        {"schedule_mode": "cron", "cron_expr": "30 23 * * *"}, now=now, tz_offset_minutes=480)
    assert nxt2 == datetime(2026, 1, 1, 23, 30, tzinfo=timezone.utc)

    # 每天 UTC 00:00（北京 08:00）→ 跳过后取次日 UTC 00:00
    nxt3 = ss.compute_skip_today_next_run(
        {"schedule_mode": "cron", "cron_expr": "0 0 * * *"}, now=now, tz_offset_minutes=480)
    assert nxt3 == datetime(2026, 1, 2, 0, 0, tzinfo=timezone.utc)


def test_skip_scheduled_task_today(monkeypatch):
    """skip_scheduled_task_today：仅当启用且下次执行在今天时才改排到明天。"""
    now = datetime(2026, 1, 1, 6, 0, tzinfo=timezone.utc)  # 北京 2026-01-01 14:00
    base_row = {
        "schedule_id": 9, "is_enabled": True, "schedule_mode": "daily_random",
        "random_start": "01:00", "random_end": "23:00",
        "next_run_at": datetime(2026, 1, 1, 12, 0, tzinfo=timezone.utc),  # 北京今天 20:00
    }
    captured = {}
    row = dict(base_row)

    def fake_fetch_one(statement, params=None):
        return dict(row) if row else None

    def fake_execute(statement, params=None):
        captured["params"] = params
        return 1

    monkeypatch.setattr(ss, "fetch_one", fake_fetch_one)
    monkeypatch.setattr(ss, "execute", fake_execute)

    res = ss.skip_scheduled_task_today(9, tz_offset_minutes=480, now=now)
    assert res["changed"] is True and res["schedule_id"] == 9
    new_next, sid = captured["params"]
    assert sid == 9
    delta = new_next - now
    assert timedelta(hours=23, minutes=30) <= delta <= timedelta(hours=24, minutes=30)

    # 下次执行已不在今天（北京时间明天）→ 不改库
    captured.clear()
    row = {**base_row, "next_run_at": datetime(2026, 1, 2, 12, 0, tzinfo=timezone.utc)}
    res2 = ss.skip_scheduled_task_today(9, tz_offset_minutes=480, now=now)
    assert res2["changed"] is False and not captured and "无需跳过" in res2["message"]

    # 已禁用 → 不改库
    row = {**base_row, "is_enabled": False}
    res3 = ss.skip_scheduled_task_today(9, tz_offset_minutes=480, now=now)
    assert res3["changed"] is False and not captured and "已禁用" in res3["message"]

    # 任务不存在 → ValueError
    row = None
    with pytest.raises(ValueError):
        ss.skip_scheduled_task_today(9, tz_offset_minutes=480, now=now)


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
