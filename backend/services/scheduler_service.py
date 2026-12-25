"""定时任务调度服务 — 定时触发 HF 外包任务。

在后台线程中定期扫描 scheduled_tasks 表，
到期的任务自动调用 VPS 中继 /api/seed-jobs 投递 HF 外包任务。
"""

from __future__ import annotations

import json
import logging
import random
import re
import threading
import time
from datetime import datetime, timezone, timedelta, time as dtime
from concurrent.futures import ThreadPoolExecutor, as_completed

from psycopg import sql
from psycopg.types.json import Jsonb

from ..database import fetch_one, fetch_all, execute

logger = logging.getLogger(__name__)

_CHECK_INTERVAL = 30  # 扫描间隔（秒）
_MAX_CONCURRENT = 5   # 到期任务最大并发执行数
_BATCH_LIMIT = 20     # 批量操作单次最多处理任务数（防止一次请求过久）

_scheduler_thread: threading.Thread | None = None
_stop_event = threading.Event()
_rand = random.SystemRandom()

# HF 外包任务记录定时清理（每小时一次，删除 7 天前的 hf_jobs 记录）
_HF_CLEANUP_INTERVAL = 3600
_last_hf_cleanup_at = 0.0


# ═══════════════════════════════════════════════════════════
# Cron 工具 + 调度规则（固定 Cron / 约 24 小时一次·随机错峰）
# ═══════════════════════════════════════════════════════════

SCHEDULE_MODE_CRON = "cron"
SCHEDULE_MODE_DAILY_RANDOM = "daily_random"
# daily_random（约 24 小时间隔 + 随机错峰）：
# 每次执行完成后按「实际执行时间 + 24 小时 ± INTERVAL_JITTER_MINUTES 分钟」排下一次，
# 随机仅用于错峰避免频道扎堆；random_start/random_end 窗口仅用于首次执行 / 长期停用后恢复时打散。
INTERVAL_HOURS = 24
INTERVAL_JITTER_MINUTES = 30
_HHMM_RE = re.compile(r"^(\d{1,2}):(\d{2})$")


def _calc_next_run(cron_expr: str, from_time: datetime | None = None) -> datetime:
    """使用 croniter 计算下次运行时间（UTC）。"""
    from croniter import croniter
    if from_time is None:
        from_time = datetime.now(timezone.utc)
    cron = croniter(cron_expr, from_time)
    return cron.get_next(datetime)


def _validate_cron(cron_expr: str) -> bool:
    """校验 cron 表达式是否合法。"""
    from croniter import croniter
    return croniter.is_valid(cron_expr)


def normalize_schedule_mode(mode) -> str:
    """规范化调度方式：cron（固定 Cron）/ daily_random（约 24 小时一次 + 随机错峰）。"""
    m = (mode or "").strip().lower()
    if m in ("", SCHEDULE_MODE_CRON):
        return SCHEDULE_MODE_CRON
    if m == SCHEDULE_MODE_DAILY_RANDOM:
        return SCHEDULE_MODE_DAILY_RANDOM
    raise ValueError(f"不支持的调度方式: {mode}（仅支持 cron / daily_random）")


def _parse_hhmm(value: str) -> int | None:
    """解析 HH:MM 为当天分钟数（0-1439），格式非法返回 None。"""
    s = (value or "").strip()
    if not s:
        return None
    m = _HHMM_RE.match(s)
    if not m:
        return None
    h, mi = int(m.group(1)), int(m.group(2))
    if h > 23 or mi > 59:
        return None
    return h * 60 + mi


def _format_hhmm(minutes: int) -> str:
    minutes = int(minutes) % (24 * 60)
    return f"{minutes // 60:02d}:{minutes % 60:02d}"


def validate_random_window(random_start: str, random_end: str) -> tuple[int, int]:
    """校验随机窗口 [开始, 结束]（HH:MM，同一天内，左闭右闭，分钟粒度）。返回分钟数。"""
    sm = _parse_hhmm(random_start)
    em = _parse_hhmm(random_end)
    if sm is None:
        raise ValueError(f"随机开始时间格式应为 HH:MM（当前: {random_start or '空'}）")
    if em is None:
        raise ValueError(f"随机结束时间格式应为 HH:MM（当前: {random_end or '空'}）")
    if sm >= em:
        raise ValueError("随机结束时间必须晚于开始时间（不支持跨天窗口，如 23:00–01:00）")
    return sm, em


def _local_tz():
    return datetime.now().astimezone().tzinfo


def _slot_dt(day, minutes: int, local_tz) -> datetime:
    """按本地日期 + 当天分钟数构造带时区的 datetime（秒为 0）。"""
    return datetime.combine(day, dtime(minutes // 60, minutes % 60), tzinfo=local_tz)


def random_window_slots(random_start: str, random_end: str,
                        from_time: datetime | None = None,
                        next_day: bool = False) -> tuple[datetime, datetime]:
    """计算下一次随机窗口的最早/最晚可选时间（带本地时区，分钟粒度）。

    - next_day=False：从当前时刻起，若今天窗口尚未结束则可选今天剩余分钟，否则顺延到明天完整窗口；
      当前分钟已开始，为保证下次执行严格晚于当前时间，候选从下一分钟算起。
    - next_day=True：强制选择「明天」的完整窗口（仅保留给特殊场景；daily_random 的执行后重排
      已改为「执行时刻 + 24 小时 ± 随机错峰」，不再使用该参数）。
    """
    sm, em = validate_random_window(random_start, random_end)
    local_tz = _local_tz()
    now_local = from_time.astimezone(local_tz) if from_time else datetime.now(local_tz)
    if next_day:
        day = now_local.date() + timedelta(days=1)
        low, high = sm, em
    else:
        next_slot = now_local.hour * 60 + now_local.minute + 1
        if next_slot <= em:
            day = now_local.date()
            low, high = max(sm, next_slot), em
        else:
            day = now_local.date() + timedelta(days=1)
            low, high = sm, em
    return _slot_dt(day, low, local_tz), _slot_dt(day, high, local_tz)


def pick_random_next_run(random_start: str, random_end: str,
                         from_time: datetime | None = None,
                         next_day: bool = False) -> datetime:
    """在窗口内随机取一个分钟点作为下次执行时间（返回 UTC）。"""
    earliest, latest = random_window_slots(random_start, random_end, from_time, next_day)
    low = earliest.hour * 60 + earliest.minute
    high = latest.hour * 60 + latest.minute
    minute = _rand.randint(low, high)
    chosen = _slot_dt(earliest.date(), minute, earliest.tzinfo)
    return chosen.astimezone(timezone.utc)


def compute_next_run(task: dict, from_time: datetime | None = None, next_day: bool = False) -> datetime:
    """按任务的调度规则计算下次运行时间（UTC）。

    - cron 模式：croniter 从 from_time 起算下一次；
    - daily_random 模式：在 [random_start, random_end] 窗口内随机取一个分钟点
      （用于首次执行 / 长期停用后恢复时打散；正常执行后的重排见 _compute_next_run_after_execution）。
    """
    mode = normalize_schedule_mode(task.get("schedule_mode"))
    if mode == SCHEDULE_MODE_DAILY_RANDOM:
        return pick_random_next_run(
            task.get("random_start") or "", task.get("random_end") or "",
            from_time=from_time, next_day=next_day,
        )
    return _calc_next_run((task.get("cron_expr") or "").strip(), from_time)


def _interval_next_run(anchor: datetime) -> datetime:
    """按「锚点时间 + 24 小时 ± 随机错峰」计算下一次执行时间（UTC）。"""
    if anchor.tzinfo is None:
        anchor = anchor.replace(tzinfo=timezone.utc)
    offset = _rand.randint(-INTERVAL_JITTER_MINUTES, INTERVAL_JITTER_MINUTES)
    return anchor + timedelta(hours=INTERVAL_HOURS, minutes=offset)


def _compute_next_run_after_execution(task: dict, executed_at: datetime) -> datetime:
    """执行完成后计算下次运行时间（UTC）。

    - cron：从执行时刻起算下一个触发点；
    - daily_random：执行时刻 + 24 小时 ± 随机错峰（每个频道约 24 小时执行一次）。
    """
    mode = normalize_schedule_mode(task.get("schedule_mode"))
    if mode == SCHEDULE_MODE_DAILY_RANDOM:
        return _interval_next_run(executed_at)
    return compute_next_run(task, from_time=executed_at)


def _compute_next_run_on_enable(task: dict, from_time: datetime | None = None) -> datetime:
    """启用/恢复任务时计算下次运行时间（UTC）。

    - cron：从当前时刻起算下一个未来触发点（不补跑）；
    - daily_random（约 24 小时间隔 + 随机错峰）：若「上次执行时间 + 24 小时 ± 随机错峰」
      尚未到来，则排在该时刻（保证与上次间隔约 24 小时、不会几小时内重复执行）；
      否则（从未执行 / 距上次已超过约 24 小时）回落到随机窗口：在今天剩余窗口
      （窗口已过则明天）内随机选一个时间点，把新任务或长期停用后恢复的任务打散，
      避免集中扎堆。
    """
    mode = normalize_schedule_mode(task.get("schedule_mode"))
    now = from_time or datetime.now(timezone.utc)
    if mode == SCHEDULE_MODE_DAILY_RANDOM:
        last_run = task.get("last_run_at")
        if last_run is not None:
            try:
                candidate = _interval_next_run(last_run)
                if candidate > now:
                    return candidate
            except (TypeError, ValueError, AttributeError):
                pass
        return compute_next_run(task, from_time=from_time)
    return compute_next_run(task, from_time=from_time)


def _day_bounds(now: datetime, tz_offset_minutes: int | None = None) -> tuple[datetime, datetime]:
    """返回 now 所在自然日的 [今天 00:00, 明天 00:00)（UTC）。

    tz_offset_minutes 为调用方（浏览器）时区偏移分钟数（东八区 = 480）；不传时用服务器本地时区。
    """
    if tz_offset_minutes is None:
        tz = _local_tz()
    else:
        offset = max(-12 * 60, min(14 * 60, int(tz_offset_minutes)))
        tz = timezone(timedelta(minutes=offset))
    now_local = now.astimezone(tz)
    today_start = now_local.replace(hour=0, minute=0, second=0, microsecond=0)
    tomorrow_start = today_start + timedelta(days=1)
    return today_start.astimezone(timezone.utc), tomorrow_start.astimezone(timezone.utc)


def compute_skip_today_next_run(task: dict, now: datetime | None = None,
                                tz_offset_minutes: int | None = None) -> datetime:
    """计算「跳过今天」后的下次执行时间（UTC）。

    - daily_random：按「当前时刻 + 24 小时 ± 随机错峰」排下一次（约 24 小时后、落在明天）；
      极端情况下（刚过当地 0 点的半小时内）若仍落在今天，则顺延到明天 00:00–01:00 之间。
    - cron：从今天结束起算，取明天（或更晚）的第一个 Cron 触发点，跳过今天剩余触发。
    """
    if now is None:
        now = datetime.now(timezone.utc)
    elif now.tzinfo is None:
        now = now.replace(tzinfo=timezone.utc)
    _, tomorrow_start = _day_bounds(now, tz_offset_minutes)
    mode = normalize_schedule_mode(task.get("schedule_mode"))
    if mode == SCHEDULE_MODE_DAILY_RANDOM:
        candidate = _interval_next_run(now)
        if candidate >= tomorrow_start:
            return candidate
        return tomorrow_start + timedelta(minutes=_rand.randint(0, 60))
    return _calc_next_run((task.get("cron_expr") or "").strip(),
                          from_time=tomorrow_start - timedelta(seconds=1))


def _normalize_schedule_inputs(schedule_mode, cron_expr, random_start, random_end) -> dict:
    """校验并规范化调度规则字段；cron 模式清空随机窗口，random 模式清空 cron_expr。"""
    mode = normalize_schedule_mode(schedule_mode)
    if mode == SCHEDULE_MODE_DAILY_RANDOM:
        sm, em = validate_random_window(random_start, random_end)
        return {
            "schedule_mode": mode,
            "cron_expr": "",
            "random_start": _format_hhmm(sm),
            "random_end": _format_hhmm(em),
        }
    cron_expr = (cron_expr or "").strip()
    if not _validate_cron(cron_expr):
        raise ValueError(f"无效的 cron 表达式: {cron_expr}")
    return {"schedule_mode": mode, "cron_expr": cron_expr, "random_start": "", "random_end": ""}


# ═══════════════════════════════════════════════════════════
# CRUD
# ═══════════════════════════════════════════════════════════

def list_groups() -> list[dict]:
    """获取所有分组及其任务数量。"""
    return fetch_all(
        sql.SQL("""
            SELECT group_name, COUNT(*) AS task_count
            FROM public.scheduled_tasks
            WHERE group_name != ''
            GROUP BY group_name
            ORDER BY group_name
        """)
    )


def list_scheduled_tasks(group_name: str = "") -> list[dict]:
    """获取所有定时任务（可选按分组筛选）。"""
    if group_name:
        return fetch_all(
            sql.SQL("""
                SELECT st.*, c.display_name AS channel_display_name
                FROM public.scheduled_tasks st
                LEFT JOIN public.channels c ON c.channel_name = st.channel_name
                WHERE st.group_name = %s
                ORDER BY st.created_at DESC
            """),
            (group_name,),
        )
    return fetch_all(
        sql.SQL("""
            SELECT st.*, c.display_name AS channel_display_name
            FROM public.scheduled_tasks st
            LEFT JOIN public.channels c ON c.channel_name = st.channel_name
            ORDER BY st.created_at DESC
        """)
    )


def create_scheduled_task(
    channel_name: str,
    cron_expr: str = "",
    name: str = "",
    category: str = "",
    group_name: str = "",
    config_overrides: dict | None = None,
    is_enabled: bool = True,
    schedule_mode: str = SCHEDULE_MODE_CRON,
    random_start: str = "",
    random_end: str = "",
) -> dict:
    """创建定时任务。支持固定 Cron 或 daily_random（约 24 小时一次 + 随机错峰）两种调度方式。"""
    channel_name = channel_name.strip()
    if not channel_name:
        raise ValueError("频道名不能为空")
    sched = _normalize_schedule_inputs(schedule_mode, cron_expr, random_start, random_end)

    # 检查频道是否存在
    channel = fetch_one(
        sql.SQL("SELECT channel_name FROM public.channels WHERE channel_name = %s"),
        (channel_name,),
    )
    if not channel:
        raise ValueError(f"频道 {channel_name} 不存在")

    next_run = compute_next_run(sched) if is_enabled else None

    row = fetch_one(
        sql.SQL("""
            INSERT INTO public.scheduled_tasks
                (name, channel_name, cron_expr, category, group_name, config_overrides, is_enabled, next_run_at,
                 schedule_mode, random_start, random_end)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            RETURNING *
        """),
        (name, channel_name, sched["cron_expr"], category, group_name,
         Jsonb(config_overrides) if config_overrides else None, is_enabled, next_run,
         sched["schedule_mode"], sched["random_start"], sched["random_end"]),
    )
    logger.info("创建定时任务: channel=%s mode=%s rule=%s enabled=%s group=%s overrides=%s",
                channel_name, sched["schedule_mode"],
                f"random {sched['random_start']}-{sched['random_end']}" if sched["schedule_mode"] == SCHEDULE_MODE_DAILY_RANDOM else f"cron[{sched['cron_expr']}]",
                is_enabled, group_name or "(无)", bool(config_overrides))
    return row


def create_scheduled_tasks_batch(
    channel_names: list[str],
    cron_expr: str = "",
    name: str = "",
    category: str = "",
    group_name: str = "",
    config_overrides: dict | None = None,
    is_enabled: bool = True,
    schedule_mode: str = SCHEDULE_MODE_CRON,
    random_start: str = "",
    random_end: str = "",
) -> list[dict]:
    """批量为多个频道创建相同的定时任务（随机模式每个任务独立随机时间点）。"""
    results = []
    for ch in channel_names:
        try:
            task = create_scheduled_task(
                ch, cron_expr, name, category, group_name, config_overrides, is_enabled,
                schedule_mode, random_start, random_end,
            )
            results.append({"channel_name": ch, "ok": True, "task": task})
        except ValueError as e:
            results.append({"channel_name": ch, "ok": False, "error": str(e)})
    logger.info("批量创建定时任务: %d 成功, %d 失败",
                sum(1 for r in results if r["ok"]),
                sum(1 for r in results if not r["ok"]))
    return results


# ═══════════════════════════════════════════════════════════
# 新增频道自动创建定时任务（模板默认 #18，可在网页「默认配置」中修改）
# ═══════════════════════════════════════════════════════════

# 配置存储键（global_settings）
AUTO_TASK_CONFIG_KEY = "AUTO_CHANNEL_TASK_CONFIG"
# 默认值：模板任务 ID（scheduled_tasks.schedule_id）+ 随机时间窗口（每天 01:00–23:00）
AUTO_TASK_TEMPLATE_ID = 18
AUTO_TASK_RANDOM_START = "01:00"
AUTO_TASK_RANDOM_END = "23:00"


def _default_auto_task_config() -> dict:
    return {
        "enabled": True,
        "template_id": AUTO_TASK_TEMPLATE_ID,
        "random_start": AUTO_TASK_RANDOM_START,
        "random_end": AUTO_TASK_RANDOM_END,
    }


def normalize_auto_task_config(cfg: dict | None) -> dict:
    """校验并规范化自动任务配置；缺失或非法字段回落到默认值（纯函数，便于单测）。"""
    out = _default_auto_task_config()
    if not isinstance(cfg, dict):
        return out
    if "enabled" in cfg:
        out["enabled"] = bool(cfg["enabled"])
    try:
        tid = int(cfg.get("template_id"))
        if tid > 0:
            out["template_id"] = tid
    except (TypeError, ValueError):
        pass
    try:
        sm, em = validate_random_window(cfg.get("random_start") or "", cfg.get("random_end") or "")
        out["random_start"] = _format_hhmm(sm)
        out["random_end"] = _format_hhmm(em)
    except ValueError:
        pass
    return out


def get_auto_task_config() -> dict:
    """读取新增频道自动任务配置（global_settings，缺省回落默认值）。"""
    row = fetch_one(
        sql.SQL("SELECT setting_value FROM public.global_settings WHERE setting_key = %s"),
        (AUTO_TASK_CONFIG_KEY,),
    )
    if not row or not row.get("setting_value"):
        return _default_auto_task_config()
    val = row["setting_value"]
    try:
        if isinstance(val, str):
            val = json.loads(val)
    except (json.JSONDecodeError, TypeError):
        return _default_auto_task_config()
    return normalize_auto_task_config(val)


def save_auto_task_config(cfg: dict) -> dict:
    """保存新增频道自动任务配置到 global_settings。非法参数抛 ValueError。"""
    if not isinstance(cfg, dict):
        raise ValueError("配置格式错误")
    enabled = bool(cfg.get("enabled", True))
    try:
        tid = int(cfg.get("template_id"))
    except (TypeError, ValueError):
        raise ValueError("模板任务 ID 应为正整数")
    if tid <= 0:
        raise ValueError("模板任务 ID 应为正整数")
    sm, em = validate_random_window(cfg.get("random_start") or "", cfg.get("random_end") or "")
    saved = {
        "enabled": enabled,
        "template_id": tid,
        "random_start": _format_hhmm(sm),
        "random_end": _format_hhmm(em),
    }
    execute(
        sql.SQL("""
            INSERT INTO public.global_settings (setting_key, setting_value, updated_at)
            VALUES (%s, %s, now())
            ON CONFLICT (setting_key)
            DO UPDATE SET setting_value = EXCLUDED.setting_value, updated_at = now()
        """),
        (AUTO_TASK_CONFIG_KEY, json.dumps(saved, ensure_ascii=False)),
    )
    logger.info("保存新增频道自动任务配置: 模板 #%s, 窗口 %s–%s, 启用=%s",
                tid, saved["random_start"], saved["random_end"], enabled)
    return saved


def build_auto_task_kwargs(template: dict, channel_name: str,
                           random_start: str = AUTO_TASK_RANDOM_START,
                           random_end: str = AUTO_TASK_RANDOM_END) -> dict:
    """由模板任务构造 create_scheduled_task 的参数（纯函数，便于单测）。

    复制模板的 name / category / group_name / config_overrides；
    config_overrides 中的 PROJECT_FLAG 替换为新频道名；
    调度规则固定为 daily_random（首次在 random_start–random_end 窗口内随机打散，
    之后每次执行完按「执行时刻 + 24 小时 ± 随机错峰」排下一次），启用状态。
    """
    overrides = template.get("config_overrides") or None
    if overrides and not isinstance(overrides, dict):
        try:
            overrides = json.loads(overrides) if isinstance(overrides, str) else None
        except (json.JSONDecodeError, TypeError):
            overrides = None
    if isinstance(overrides, dict):
        overrides = dict(overrides)
        overrides["PROJECT_FLAG"] = channel_name
    return {
        "channel_name": channel_name,
        "cron_expr": "",
        "name": template.get("name") or "",
        "category": template.get("category") or "",
        "group_name": template.get("group_name") or "",
        "config_overrides": overrides,
        "is_enabled": True,
        "schedule_mode": SCHEDULE_MODE_DAILY_RANDOM,
        "random_start": random_start,
        "random_end": random_end,
    }


def create_auto_task_for_channel(channel_name: str) -> dict | None:
    """新增频道后自动创建定时任务（模板与随机窗口读取 global_settings 配置）。

    配置关闭、模板任务不存在时返回 None（记录日志），不阻塞频道创建。
    """
    cfg = get_auto_task_config()
    if not cfg["enabled"]:
        logger.info("自动创建定时任务已关闭，跳过频道 %s", channel_name)
        return None
    template = fetch_one(
        sql.SQL("SELECT * FROM public.scheduled_tasks WHERE schedule_id = %s"),
        (cfg["template_id"],),
    )
    if not template:
        logger.warning("自动创建定时任务跳过：模板任务 #%s 不存在", cfg["template_id"])
        return None
    task = create_scheduled_task(**build_auto_task_kwargs(
        template, channel_name, cfg["random_start"], cfg["random_end"]))
    logger.info("新增频道 %s 已自动创建定时任务 #%s（模板 #%s，每天 %s–%s 随机时间点）",
                channel_name, task["schedule_id"], cfg["template_id"],
                cfg["random_start"], cfg["random_end"])
    return task


def update_scheduled_task(
    schedule_id: int,
    channel_name: str | None = None,
    cron_expr: str | None = None,
    name: str | None = None,
    category: str | None = None,
    group_name: str | None = None,
    config_overrides: dict | None = None,
    schedule_mode: str | None = None,
    random_start: str | None = None,
    random_end: str | None = None,
) -> dict:
    """更新定时任务。调度规则变化（cron/随机窗口/模式）时重算下次执行时间。"""
    existing = fetch_one(
        sql.SQL("SELECT * FROM public.scheduled_tasks WHERE schedule_id = %s"),
        (schedule_id,),
    )
    if not existing:
        raise ValueError(f"定时任务 {schedule_id} 不存在")

    updates = {}
    if channel_name is not None:
        channel_name = channel_name.strip()
        if not channel_name:
            raise ValueError("频道名不能为空")
        ch = fetch_one(
            sql.SQL("SELECT channel_name FROM public.channels WHERE channel_name = %s"),
            (channel_name,),
        )
        if not ch:
            raise ValueError(f"频道 {channel_name} 不存在")
        updates["channel_name"] = channel_name

    if name is not None:
        updates["name"] = name

    if category is not None:
        updates["category"] = category

    if group_name is not None:
        updates["group_name"] = group_name

    if config_overrides is not None:
        updates["config_overrides"] = Jsonb(config_overrides) if config_overrides else None

    # 调度规则：任一字段传入即整体规范化校验；未传则沿用库中现有值
    schedule_touched = any(v is not None for v in (schedule_mode, cron_expr, random_start, random_end))
    if schedule_touched:
        sched = _normalize_schedule_inputs(
            existing.get("schedule_mode") if schedule_mode is None else schedule_mode,
            existing.get("cron_expr") if cron_expr is None else cron_expr,
            existing.get("random_start") if random_start is None else random_start,
            existing.get("random_end") if random_end is None else random_end,
        )
        updates.update(sched)

    if not updates:
        return existing

    final_mode = updates.get("schedule_mode", existing.get("schedule_mode") or SCHEDULE_MODE_CRON)
    is_enabled = existing["is_enabled"]
    if not is_enabled:
        updates["next_run_at"] = None
    elif schedule_touched or final_mode == SCHEDULE_MODE_CRON or existing.get("next_run_at") is None:
        # cron 模式沿用原行为（任何编辑都从当前时刻重算下一次）；
        # 随机模式仅在调度规则变更/缺少下次时间时重新随机，改名称/分组不会打乱已排好的时间点；
        # daily_random 调度规则变更时：距上次执行不足约 24 小时则仍排在「上次执行 + 24h ± 错峰」，
        # 超过约 24 小时或从未执行则回落到随机窗口（打散）
        merged = {**existing, **updates}
        updates["next_run_at"] = _compute_next_run_on_enable(merged)

    updates["updated_at"] = datetime.now(timezone.utc)

    set_parts = sql.SQL(", ").join(
        sql.SQL("{} = {}").format(sql.Identifier(k), sql.Placeholder())
        for k in updates.keys()
    )
    execute(
        sql.SQL("UPDATE public.scheduled_tasks SET {} WHERE schedule_id = %s").format(set_parts),
        tuple(updates.values()) + (schedule_id,),
    )
    logger.info("更新定时任务 %s: %s", schedule_id, list(updates.keys()))
    return fetch_one(
        sql.SQL("SELECT * FROM public.scheduled_tasks WHERE schedule_id = %s"),
        (schedule_id,),
    )


def delete_scheduled_task(schedule_id: int) -> dict:
    """删除定时任务。"""
    count = execute(
        sql.SQL("DELETE FROM public.scheduled_tasks WHERE schedule_id = %s"),
        (schedule_id,),
    )
    return {"schedule_id": schedule_id, "deleted": count > 0}


def delete_scheduled_tasks(schedule_ids: list[int]) -> dict:
    """批量删除定时任务。"""
    if not schedule_ids:
        return {"deleted": 0, "total": 0}
    deleted = 0
    for sid in schedule_ids:
        result = delete_scheduled_task(sid)
        if result["deleted"]:
            deleted += 1
    logger.info("批量删除定时任务: %d/%d", deleted, len(schedule_ids))
    return {"deleted": deleted, "total": len(schedule_ids)}


def delete_all_scheduled_tasks() -> dict:
    """删除所有定时任务。"""
    count = execute(sql.SQL("DELETE FROM public.scheduled_tasks"))
    logger.info("删除所有定时任务: %d 条", count)
    return {"deleted": count}


def toggle_scheduled_task(schedule_id: int) -> dict:
    """启用/禁用定时任务。"""
    existing = fetch_one(
        sql.SQL("SELECT * FROM public.scheduled_tasks WHERE schedule_id = %s"),
        (schedule_id,),
    )
    if not existing:
        raise ValueError(f"定时任务 {schedule_id} 不存在")

    new_enabled = not existing["is_enabled"]
    next_run = _compute_next_run_on_enable(existing) if new_enabled else None

    execute(
        sql.SQL("UPDATE public.scheduled_tasks SET is_enabled = %s, next_run_at = %s, updated_at = now() WHERE schedule_id = %s"),
        (new_enabled, next_run, schedule_id),
    )
    logger.info("定时任务 %s %s", schedule_id, "启用" if new_enabled else "禁用")
    return fetch_one(
        sql.SQL("SELECT * FROM public.scheduled_tasks WHERE schedule_id = %s"),
        (schedule_id,),
    )


def set_scheduled_task_enabled(schedule_id: int, enabled: bool) -> dict:
    """将定时任务设置为启用/禁用（幂等：状态已一致时不改动，避免重复随机/重算 next_run）。"""
    existing = fetch_one(
        sql.SQL("SELECT * FROM public.scheduled_tasks WHERE schedule_id = %s"),
        (schedule_id,),
    )
    if not existing:
        raise ValueError(f"定时任务 {schedule_id} 不存在")
    enabled = bool(enabled)
    if bool(existing["is_enabled"]) == enabled:
        return {"schedule_id": schedule_id, "changed": False, "task": existing}
    next_run = _compute_next_run_on_enable(existing) if enabled else None
    execute(
        sql.SQL("UPDATE public.scheduled_tasks SET is_enabled = %s, next_run_at = %s, updated_at = now() WHERE schedule_id = %s"),
        (enabled, next_run, schedule_id),
    )
    logger.info("定时任务 %s 批量%s", schedule_id, "启用" if enabled else "禁用")
    return {"schedule_id": schedule_id, "changed": True, "task": fetch_one(
        sql.SQL("SELECT * FROM public.scheduled_tasks WHERE schedule_id = %s"), (schedule_id,))}


def skip_scheduled_task_today(schedule_id: int, tz_offset_minutes: int | None = None,
                              now: datetime | None = None) -> dict:
    """跳过该任务今天的定时执行：把下次执行顺延到明天，今天不再自动执行。

    适用于「用立即执行测试过，不想今天再自动执行一次」的场景：
    - 已禁用或下次执行本来就不在今天 → changed=False，不改库；
    - daily_random → 当前时刻 + 24 小时 ± 随机错峰；cron → 明天第一个触发点。
    """
    now = now or datetime.now(timezone.utc)
    existing = fetch_one(
        sql.SQL("SELECT * FROM public.scheduled_tasks WHERE schedule_id = %s"),
        (schedule_id,),
    )
    if not existing:
        raise ValueError(f"定时任务 {schedule_id} 不存在")
    if not existing.get("is_enabled"):
        return {
            "schedule_id": schedule_id, "changed": False, "next_run_at": existing.get("next_run_at"),
            "task": existing,
            "message": "任务已禁用，无需跳过（启用后会重新安排下次执行时间）",
        }
    next_run = existing.get("next_run_at")
    if next_run is not None and next_run.tzinfo is None:
        next_run = next_run.replace(tzinfo=timezone.utc)
    today_start, tomorrow_start = _day_bounds(now, tz_offset_minutes)
    if next_run is None or next_run < today_start or next_run >= tomorrow_start:
        return {
            "schedule_id": schedule_id, "changed": False, "next_run_at": existing.get("next_run_at"),
            "task": existing,
            "message": "下次执行已不在今天，无需跳过",
        }
    new_next = compute_skip_today_next_run(existing, now=now, tz_offset_minutes=tz_offset_minutes)
    execute(
        sql.SQL("UPDATE public.scheduled_tasks SET next_run_at = %s, updated_at = now() WHERE schedule_id = %s"),
        (new_next, schedule_id),
    )
    logger.info("定时任务 %s 跳过今天：next_run_at %s → %s", schedule_id, next_run, new_next)
    task = fetch_one(
        sql.SQL("SELECT * FROM public.scheduled_tasks WHERE schedule_id = %s"),
        (schedule_id,),
    )
    return {
        "schedule_id": schedule_id, "changed": True, "next_run_at": new_next,
        "task": task, "message": "已跳过今天，下次执行已顺延到明天",
    }


def batch_skip_scheduled_tasks_today(schedule_ids: list[int],
                                     tz_offset_minutes: int | None = None) -> dict:
    """批量跳过今天的定时执行（逐条处理，已禁用/下次不在今天的计入 skipped）。"""
    now = datetime.now(timezone.utc)
    updated = skipped = 0
    results = []
    for sid in schedule_ids:
        try:
            r = skip_scheduled_task_today(sid, tz_offset_minutes=tz_offset_minutes, now=now)
            changed = bool(r.get("changed"))
            if changed:
                updated += 1
            else:
                skipped += 1
            results.append({
                "schedule_id": sid,
                "changed": changed,
                "next_run_at": r.get("next_run_at"),
                "message": r.get("message") or "",
                "task": r.get("task"),
            })
        except ValueError as e:
            skipped += 1
            results.append({"schedule_id": sid, "changed": False, "message": str(e)})
    logger.info("批量跳过今天定时任务: 顺延 %d, 跳过 %d / 共 %d", updated, skipped, len(schedule_ids))
    return {"updated": updated, "skipped": skipped, "total": len(schedule_ids), "results": results}


def batch_set_scheduled_tasks_enabled(schedule_ids: list[int], enabled: bool) -> dict:
    """批量启用/禁用定时任务。状态已一致的任务计入 skipped（不会重算下次时间）。"""
    updated = skipped = 0
    for sid in schedule_ids:
        try:
            r = set_scheduled_task_enabled(sid, enabled)
            if r["changed"]:
                updated += 1
            else:
                skipped += 1
        except ValueError:
            skipped += 1
    logger.info("批量%s定时任务: 更新 %d, 跳过 %d / 共 %d", "启用" if enabled else "禁用", updated, skipped, len(schedule_ids))
    return {"updated": updated, "skipped": skipped, "total": len(schedule_ids), "enabled": bool(enabled)}


def batch_set_scheduled_tasks_group(schedule_ids: list[int], group_name: str) -> dict:
    """批量修改定时任务分组（留空 = 清除分组）。"""
    group_name = (group_name or "").strip()
    if not schedule_ids:
        return {"updated": 0, "skipped": 0, "total": 0, "group_name": group_name}
    updated = execute(
        sql.SQL("UPDATE public.scheduled_tasks SET group_name = %s, updated_at = now() WHERE schedule_id = ANY(%s)"),
        (group_name, list(schedule_ids)),
    )
    logger.info("批量修改定时任务分组: 更新 %d / 共 %d → %s", updated, len(schedule_ids), group_name or "(清除分组)")
    return {"updated": updated, "skipped": len(schedule_ids) - updated, "total": len(schedule_ids), "group_name": group_name}


def batch_set_scheduled_tasks_overrides(
    schedule_ids: list[int],
    config_overrides: dict | None = None,
    mode: str = "merge",
) -> dict:
    """批量修改定时任务的运行配置覆盖（config_overrides）。

    - mode="merge"（默认）：把 config_overrides 合并到各任务现有覆盖中；
      值为 None 表示删除该配置项的覆盖。
    - mode="replace"：用 config_overrides 整体替换；为空/None 表示清除全部覆盖。
    只修改运行配置，不影响调度时间、分组等其它字段。
    """
    mode = (mode or "merge").strip().lower()
    if mode not in ("merge", "replace"):
        raise ValueError("不支持的批量修改方式，仅支持 merge / replace")
    if config_overrides is not None and not isinstance(config_overrides, dict):
        raise ValueError("config_overrides 必须是对象")
    incoming: dict = {}
    for k, v in (config_overrides or {}).items():
        key = str(k)
        if v is None:
            incoming[key] = None
            continue
        if isinstance(v, (dict, list)):
            raise ValueError(f"配置项 {key} 的值必须是标量（字符串/数字/布尔）")
        incoming[key] = v

    ids = list(dict.fromkeys(schedule_ids))
    if not ids:
        return {"updated": 0, "skipped": 0, "cleared": 0, "total": 0, "mode": mode, "keys": []}

    rows = fetch_all(
        sql.SQL("SELECT schedule_id, config_overrides FROM public.scheduled_tasks WHERE schedule_id = ANY(%s)"),
        (ids,),
    )
    by_id = {r["schedule_id"]: r for r in rows}
    updated = skipped = cleared = 0
    for sid in ids:
        row = by_id.get(sid)
        if not row:
            skipped += 1
            continue
        existing = row.get("config_overrides")
        if isinstance(existing, str):
            try:
                existing = json.loads(existing)
            except Exception:
                existing = None
        existing = dict(existing) if isinstance(existing, dict) else {}

        if mode == "replace":
            new = {k: v for k, v in incoming.items() if v is not None}
        else:
            new = dict(existing)
            for k, v in incoming.items():
                if v is None:
                    new.pop(k, None)
                else:
                    new[k] = v

        new = new or None
        old = existing or None
        if new == old:
            skipped += 1
            continue
        execute(
            sql.SQL("UPDATE public.scheduled_tasks SET config_overrides = %s, updated_at = now() WHERE schedule_id = %s"),
            (Jsonb(new) if new else None, sid),
        )
        updated += 1
        if not new:
            cleared += 1
    keys = sorted(k for k, v in incoming.items() if v is not None)
    logger.info(
        "批量修改定时任务运行配置(%s): 更新 %d, 跳过 %d, 清除 %d / 共 %d，配置项: %s",
        mode, updated, skipped, cleared, len(ids), keys or "(无)",
    )
    return {
        "updated": updated, "skipped": skipped, "cleared": cleared,
        "total": len(ids), "mode": mode, "keys": keys,
    }


def batch_run_scheduled_tasks_now(schedule_ids: list[int], limit: int = _BATCH_LIMIT) -> dict:
    """批量立即执行定时任务（逐个投递，不影响各任务下次调度时间）。"""
    ids = list(schedule_ids)
    run_ids = ids[:limit]
    results, succeeded, failed = [], 0, 0
    for sid in run_ids:
        try:
            res = run_scheduled_task_now(sid)
            result = res.get("result") or {}
            ok = bool(result.get("ok"))
            msg = f"投递 {result.get('inserted', 0)} 个任务" if ok else (result.get("error") or "执行失败")
            results.append({"schedule_id": sid, "channel_name": res.get("channel_name"), "ok": ok, "message": msg})
            if ok:
                succeeded += 1
            else:
                failed += 1
        except ValueError as e:
            failed += 1
            results.append({"schedule_id": sid, "ok": False, "message": str(e)})
    logger.info("批量立即执行定时任务: 成功 %d, 失败 %d / 共 %d", succeeded, failed, len(ids))
    return {
        "total": len(ids), "executed": len(run_ids),
        "succeeded": succeeded, "failed": failed,
        "truncated": len(ids) > limit, "limit": limit,
        "results": results,
    }


def clone_scheduled_task(schedule_id: int, suffix: str = " (副本)") -> dict:
    """克隆定时任务：复制全部配置（含调度规则/覆盖），副本默认禁用，需手动启用。"""
    existing = fetch_one(
        sql.SQL("SELECT * FROM public.scheduled_tasks WHERE schedule_id = %s"),
        (schedule_id,),
    )
    if not existing:
        raise ValueError(f"定时任务 {schedule_id} 不存在")
    base_name = (existing.get("name") or "").strip()
    new_name = f"{base_name}{suffix}" if base_name else f"任务#{existing['schedule_id']}{suffix}"
    row = fetch_one(
        sql.SQL("""
            INSERT INTO public.scheduled_tasks
                (name, channel_name, cron_expr, category, group_name, config_overrides, is_enabled, next_run_at,
                 schedule_mode, random_start, random_end)
            VALUES (%s, %s, %s, %s, %s, %s, false, NULL, %s, %s, %s)
            RETURNING *
        """),
        (new_name, existing["channel_name"], existing.get("cron_expr") or "",
         existing.get("category") or "", existing.get("group_name") or "",
         Jsonb(existing["config_overrides"]) if existing.get("config_overrides") else None,
         existing.get("schedule_mode") or SCHEDULE_MODE_CRON,
         existing.get("random_start") or "", existing.get("random_end") or ""),
    )
    logger.info("克隆定时任务 %s → #%s (%s)，副本默认禁用", schedule_id, row.get("schedule_id"), new_name)
    return row


def clone_scheduled_tasks(schedule_ids: list[int], limit: int = _BATCH_LIMIT) -> dict:
    """批量克隆定时任务（副本默认禁用）。"""
    ids = list(schedule_ids)
    created, skipped, cloned_ids = [], 0, []
    for sid in ids[:limit]:
        try:
            row = clone_scheduled_task(sid)
            created.append(row)
            cloned_ids.append(row["schedule_id"])
        except ValueError:
            skipped += 1
    logger.info("批量克隆定时任务: 成功 %d, 跳过 %d / 共 %d", len(created), skipped, len(ids))
    return {"created": len(created), "skipped": skipped, "total": len(ids),
            "truncated": len(ids) > limit, "limit": limit,
            "schedule_ids": cloned_ids, "tasks": created}


def run_scheduled_task_now(schedule_id: int) -> dict:
    """手动触发定时任务（不改变 next_run_at，不打乱既有调度排期）。"""
    existing = fetch_one(
        sql.SQL("SELECT * FROM public.scheduled_tasks WHERE schedule_id = %s"),
        (schedule_id,),
    )
    if not existing:
        raise ValueError(f"定时任务 {schedule_id} 不存在")

    result = _execute_scheduled_task(existing, manual=True)
    return {
        "schedule_id": schedule_id,
        "channel_name": existing["channel_name"],
        "result": result,
    }


# ═══════════════════════════════════════════════════════════
# 执行逻辑
# ═══════════════════════════════════════════════════════════

def _execute_scheduled_task(task: dict, manual: bool = False) -> dict:
    """执行单个定时任务 — 调用 VPS 中继 /api/seed-jobs 投递 HF 外包任务。

    筛选/入队 SQL 仅在中继保留一份实现（不再做「直写数据库」伪降级）；
    中继不可用时明确记录失败原因，待下次调度重试。
    manual=True 表示手动触发：只更新最近一次执行结果，不改写 next_run_at / last_run_at，
    避免手动执行提前/跳过正式调度。
    """
    schedule_id = task["schedule_id"]
    channel_name = task["channel_name"]

    # 重新检查任务是否仍启用（用户可能在调度器拾取后、执行前禁用了任务）
    current = fetch_one(
        sql.SQL("SELECT is_enabled FROM public.scheduled_tasks WHERE schedule_id = %s"),
        (schedule_id,),
    )
    if not current or not current["is_enabled"]:
        logger.info("[定时任务 %s] 任务已被禁用，跳过执行", schedule_id)
        return {"ok": False, "error": "任务已被禁用"}

    category = task.get("category") or ""
    config_overrides = task.get("config_overrides") or None
    if config_overrides and not isinstance(config_overrides, dict):
        import json
        try:
            config_overrides = json.loads(config_overrides) if isinstance(config_overrides, str) else None
        except (json.JSONDecodeError, TypeError):
            config_overrides = None

    logger.info("[定时任务 %s] 执行: channel=%s category=%s overrides=%s", schedule_id, channel_name, category or "(全部)", bool(config_overrides))

    try:
        # 尝试 VPS 中继路径
        from ..api.shared import get_vps_relay_url
        import requests

        relay_url = get_vps_relay_url()
        result = None

        if not relay_url:
            result = {"ok": False, "error": "未配置 VPS_RELAY_URL，无法投递 HF 外包任务"}
        else:
            try:
                seed_payload = {"channel_name": channel_name, "category": category}
                if config_overrides:
                    seed_payload["config_overrides"] = config_overrides
                from ..api.shared import relay_auth_headers
                resp = requests.post(
                    f"{relay_url}/api/seed-jobs",
                    json=seed_payload,
                    timeout=30,
                    headers=relay_auth_headers(),
                )
                result = resp.json()
            except Exception as e:
                logger.warning("[定时任务 %s] VPS 中继请求失败: %s", schedule_id, e)
                result = {"ok": False, "error": f"VPS 中继投递失败: {type(e).__name__}: {e}"}

        # 记录执行结果
        status = "success" if result.get("ok", result.get("inserted", 0) >= 0) else "failed"
        message = f"投递 {result.get('inserted', 0)} 个任务" if result.get("ok") else result.get("error", "未知结果")

        if manual:
            _record_manual_run_result(schedule_id, status, message)
        else:
            _record_run_result(schedule_id, status, message)
        logger.info("[定时任务 %s] 完成%s: %s", schedule_id, "（手动）" if manual else "", message)
        return result

    except Exception as e:
        error_msg = f"{type(e).__name__}: {e}"
        if manual:
            _record_manual_run_result(schedule_id, "failed", error_msg[:500])
        else:
            _record_run_result(schedule_id, "failed", error_msg[:500])
        logger.error("[定时任务 %s] 执行失败: %s", schedule_id, error_msg)
        return {"ok": False, "error": error_msg}


def _record_manual_run_result(schedule_id: int, status: str, message: str):
    """手动触发的执行结果：只更新状态/消息，不改动 last_run_at 与 next_run_at。"""
    execute(
        sql.SQL("""
            UPDATE public.scheduled_tasks
            SET last_run_status = %s,
                last_run_message = %s,
                updated_at = now()
            WHERE schedule_id = %s
        """),
        (status, f"[手动] {message}", schedule_id),
    )


def _record_run_result(schedule_id: int, status: str, message: str):
    """记录执行结果并更新下次运行时间。"""
    now = datetime.now(timezone.utc)
    task = fetch_one(
        sql.SQL("SELECT cron_expr, is_enabled, schedule_mode, random_start, random_end FROM public.scheduled_tasks WHERE schedule_id = %s"),
        (schedule_id,),
    )
    next_run = None
    if task and task["is_enabled"]:
        try:
            # 本次执行完毕后：cron 从 now 起算下一次；daily_random 按 now + 24h ± 随机错峰（约 24 小时一次）
            next_run = _compute_next_run_after_execution(task, now)
        except Exception:
            next_run = None

    execute(
        sql.SQL("""
            UPDATE public.scheduled_tasks
            SET last_run_at = %s,
                last_run_status = %s,
                last_run_message = %s,
                next_run_at = %s,
                claimed_at = NULL,
                updated_at = now()
            WHERE schedule_id = %s
        """),
        (now, status, message, next_run, schedule_id),
    )


# ═══════════════════════════════════════════════════════════
# 后台调度线程
# ═══════════════════════════════════════════════════════════

def _scheduler_loop():
    """后台调度循环 — 每 30 秒扫描到期任务。"""
    global _last_hf_cleanup_at
    logger.info("定时任务调度器启动（扫描间隔 %ds）", _CHECK_INTERVAL)
    while not _stop_event.is_set():
        try:
            # 后台定期清理超时的 stopping 任务（从读请求路径移出）
            from .task_service import _auto_cancel_stale_stopping
            _auto_cancel_stale_stopping()
        except Exception as e:
            logger.error("清理超时 stopping 任务异常: %s", e)
        # 每小时清理一次超过 7 天的 HF 外包任务记录
        now_ts = time.time()
        if now_ts - _last_hf_cleanup_at >= _HF_CLEANUP_INTERVAL:
            _last_hf_cleanup_at = now_ts
            try:
                from .task_service import cleanup_old_hf_jobs
                cleanup_old_hf_jobs()
            except Exception as e:
                logger.error("定时清理过期 HF 外包任务异常: %s", e)
        try:
            _check_and_run_due_tasks()
        except Exception as e:
            logger.error("调度器扫描异常: %s", e)

        _stop_event.wait(_CHECK_INTERVAL)
    logger.info("定时任务调度器已停止")


def _check_and_run_due_tasks():
    """查询到期任务并并发执行。

    使用原子 UPDATE 抢占式认领：将到期任务的 next_run_at 清空（防止重复拾取），
    然后提交到线程池执行。执行完成后由 _record_run_result 计算下次运行时间。
    """
    now = datetime.now(timezone.utc)

    # 原子认领：将到期任务的 next_run_at 置 NULL 并记录 claimed_at（用于崩溃后补跑）
    claimed = fetch_all(
        sql.SQL("""
            UPDATE public.scheduled_tasks
            SET next_run_at = NULL, claimed_at = now(), updated_at = now()
            WHERE is_enabled = true AND next_run_at IS NOT NULL AND next_run_at <= %s
            RETURNING *
        """),
        (now,),
    )

    if not claimed:
        return

    logger.info("发现 %d 个到期定时任务，并发执行（最大 %d）", len(claimed), _MAX_CONCURRENT)

    with ThreadPoolExecutor(max_workers=_MAX_CONCURRENT, thread_name_prefix="sched-exec") as executor:
        futures = {executor.submit(_execute_scheduled_task, task): task for task in claimed}
        for future in as_completed(futures):
            task = futures[future]
            try:
                future.result()
            except Exception as e:
                logger.error("定时任务 %s 执行异常: %s", task.get("schedule_id"), e)


def start_scheduler():
    """启动后台调度线程。"""
    global _scheduler_thread
    if _scheduler_thread is not None and _scheduler_thread.is_alive():
        logger.warning("定时任务调度器已在运行")
        return

    _stop_event.clear()
    _scheduler_thread = threading.Thread(
        target=_scheduler_loop,
        daemon=True,
        name="scheduled-tasks-scheduler",
    )
    _scheduler_thread.start()
    logger.info("定时任务调度线程已启动")


def stop_scheduler():
    """停止后台调度线程。"""
    global _scheduler_thread
    _stop_event.set()
    if _scheduler_thread is not None:
        _scheduler_thread.join(timeout=10)
        _scheduler_thread = None
    logger.info("定时任务调度线程已停止")


# ═══════════════════════════════════════════════════════════
# 启动时修复 next_run_at
# ═══════════════════════════════════════════════════════════

def refresh_next_run_times():
    """启动时修复定时任务的 next_run_at。

    1. 上一次已认领（claimed_at 非空）但未完成记录（next_run_at 为 NULL）的任务：
       说明进程在执行过程中崩溃/重启，丢失了本次调度 → 立即补跑（next_run_at = now()）。
    2. 其余缺少 next_run_at 的启用任务按规则重新计算。
    """
    try:
        recovered = execute(
            sql.SQL("""
                UPDATE public.scheduled_tasks
                SET next_run_at = now(), updated_at = now()
                WHERE is_enabled = true AND next_run_at IS NULL AND claimed_at IS NOT NULL
            """)
        )
        if recovered:
            logger.warning("[启动修复] %d 个定时任务在上次执行中被中断，已安排立即补跑", recovered)
    except Exception as e:
        logger.warning("恢复被中断的定时任务失败: %s", e)

    tasks = fetch_all(
        sql.SQL("SELECT schedule_id, cron_expr, schedule_mode, random_start, random_end, last_run_at FROM public.scheduled_tasks WHERE is_enabled = true AND next_run_at IS NULL")
    )
    if not tasks:
        return

    now = datetime.now(timezone.utc)
    for task in tasks:
        try:
            next_run = _compute_next_run_on_enable(task, from_time=now)
            execute(
                sql.SQL("UPDATE public.scheduled_tasks SET next_run_at = %s WHERE schedule_id = %s"),
                (next_run, task["schedule_id"]),
            )
        except Exception as e:
            logger.warning("定时任务 %s 计算 next_run_at 失败: %s", task["schedule_id"], e)

    logger.info("已为 %d 个定时任务补充 next_run_at", len(tasks))
