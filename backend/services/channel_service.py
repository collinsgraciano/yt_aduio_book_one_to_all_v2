"""频道管理服务。"""

from __future__ import annotations

import io
import json
import logging
import re
import zipfile
from datetime import datetime, timezone
from typing import Optional
from psycopg.types.json import Jsonb
from psycopg import sql

from ..database import fetch_one, fetch_all, execute, table_identifier, transaction
from ..config_schema import DEFAULT_CONFIG, coerce_value, CONFIG_SCHEMA

logger = logging.getLogger(__name__)


# 新增频道时跳过用户自定义默认值的 Key（自动设置或另有管理入口）
_AUTO_SET_KEYS = frozenset({"YOUTUBE_CHANNEL_NAME", "PROJECT_FLAG", "YOUTUBE_UPLOAD_PROXIES"})


def get_new_channel_defaults() -> dict:
    """从 global_settings 读取新增频道默认配置。"""
    row = fetch_one(
        sql.SQL("SELECT setting_value FROM public.global_settings WHERE setting_key = 'NEW_CHANNEL_DEFAULTS'"),
    )
    if not row or not row.get("setting_value"):
        return {}
    try:
        val = row["setting_value"]
        if isinstance(val, str):
            val = json.loads(val)
        return val if isinstance(val, dict) else {}
    except (json.JSONDecodeError, TypeError):
        return {}


def save_new_channel_defaults(defaults: dict) -> dict:
    """保存新增频道默认配置到 global_settings。"""
    from ..config_schema import CHANNEL_SPECIFIC_KEYS
    # 只保留频道级 Key，排除自动设置的 Key
    filtered = {
        k: v for k, v in (defaults or {}).items()
        if k in CHANNEL_SPECIFIC_KEYS and k not in _AUTO_SET_KEYS
    }
    row = fetch_one(
        sql.SQL("""
            INSERT INTO public.global_settings (setting_key, setting_value, updated_at)
            VALUES ('NEW_CHANNEL_DEFAULTS', %s, now())
            ON CONFLICT (setting_key)
            DO UPDATE SET setting_value = EXCLUDED.setting_value, updated_at = now()
            RETURNING *
        """),
        (json.dumps(filtered, ensure_ascii=False),),
    )
    return {"saved": len(filtered), "defaults": filtered}


def list_channels(keyword: Optional[str] = None) -> list[dict]:
    """获取所有频道列表（含统计信息）。keyword 不为空时按频道名/显示名/分组/描述/代理地址模糊匹配。"""
    base_sql = """
            SELECT
                c.channel_id, c.channel_name, c.display_name, c.description,
                c.proxy, c.is_active, c.oauth_status, c.last_auth_at,
                c.created_at, c.updated_at, c.group_name,
                CASE WHEN c.oauth_client_secret IS NOT NULL THEN true ELSE false END AS has_client_secret,
                COALESCE(c.oauth_client_secret->'installed'->>'client_id',
                         c.oauth_client_secret->'web'->>'client_id') AS oauth_client_id,
                CASE WHEN yc.channel_name IS NOT NULL THEN true ELSE false END AS has_credentials,
                COALESCE(cc.config_version, 1) AS config_version,
                (SELECT COUNT(*) FROM public.run_tasks rt WHERE rt.channel_name = c.channel_name
                 AND rt.status = 'success') AS total_videos,
                (SELECT COUNT(*) FROM public.book_processing_states bps WHERE bps.project_flag = c.channel_name) AS total_books
            FROM public.channels c
            LEFT JOIN public.youtube_credentials yc ON yc.channel_name = c.channel_name
            LEFT JOIN public.channel_configs cc ON cc.channel_name = c.channel_name
    """
    params: tuple = ()
    kw = (keyword or "").strip()
    if kw:
        pattern = f"%{kw}%"
        base_sql += """
            WHERE (c.channel_name ILIKE %s
                OR COALESCE(c.display_name, '') ILIKE %s
                OR COALESCE(c.group_name, '') ILIKE %s
                OR COALESCE(c.description, '') ILIKE %s
                OR COALESCE(c.proxy, '') ILIKE %s)
        """
        params = (pattern,) * 5
    rows = fetch_all(sql.SQL(base_sql + " ORDER BY c.created_at"), params)
    return rows


def batch_set_channels_active(channel_names: list[str], is_active: bool) -> dict:
    """批量启用/停用频道。返回 updated / skipped。"""
    names = list(dict.fromkeys(n for n in (channel_names or []) if n))
    if not names:
        raise ValueError("请先选择至少一个频道")
    count = execute(
        sql.SQL("UPDATE public.channels SET is_active = %s, updated_at = now() "
                "WHERE channel_name = ANY(%s)"),
        (bool(is_active), names),
    )
    return {"updated": count, "skipped": len(names) - count}


def batch_set_channels_group(channel_names: list[str], group_name: str = "") -> dict:
    """批量修改频道分组（留空 = 清除分组）。返回 updated / skipped。"""
    names = list(dict.fromkeys(n for n in (channel_names or []) if n))
    if not names:
        raise ValueError("请先选择至少一个频道")
    count = execute(
        sql.SQL("UPDATE public.channels SET group_name = %s, updated_at = now() "
                "WHERE channel_name = ANY(%s)"),
        ((group_name or "").strip(), names),
    )
    return {"updated": count, "skipped": len(names) - count}


def batch_delete_channels(channel_names: list[str]) -> dict:
    """批量删除频道（逐个复用 delete_channel 的级联清理逻辑）。"""
    names = list(dict.fromkeys(n for n in (channel_names or []) if n))
    if not names:
        raise ValueError("请先选择至少一个频道")
    deleted = 0
    skipped_names: list[str] = []
    for name in names:
        try:
            if delete_channel(name):
                deleted += 1
            else:
                skipped_names.append(name)
        except Exception:
            skipped_names.append(name)
    return {"deleted": deleted, "skipped": len(skipped_names), "skipped_names": skipped_names}


def get_channel(channel_name: str) -> Optional[dict]:
    """获取单个频道详情。"""
    return fetch_one(
        sql.SQL("""
            SELECT c.*, CASE WHEN yc.channel_name IS NOT NULL THEN true ELSE false END AS has_credentials
            FROM public.channels c
            LEFT JOIN public.youtube_credentials yc ON yc.channel_name = c.channel_name
            WHERE c.channel_name = %s
        """),
        (channel_name,),
    )


def validate_channel_name(channel_name: str) -> str:
    """校验并规范化频道名：非空、不含空白字符或斜杠。返回去除首尾空格后的名称。"""
    name = (channel_name or "").strip()
    if not name:
        raise ValueError("频道名不能为空")
    if any(ch.isspace() for ch in name) or "/" in name:
        raise ValueError("频道名不能包含空格或斜杠")
    return name


def channel_name_taken_message(name: str) -> str:
    """频道名重复时的统一提示文案。"""
    return f"频道名「{name}」已存在，请换一个频道名"


def find_channel_name_conflict(channel_name: str, exclude_channel: str | None = None) -> Optional[str]:
    """查找同名频道（不区分大小写、忽略首尾空格），返回已存在的频道名；无冲突返回 None。"""
    name = (channel_name or "").strip()
    if not name:
        return None
    parts = ["SELECT channel_name FROM public.channels WHERE lower(btrim(channel_name)) = lower(%s)"]
    params: list = [name]
    if exclude_channel:
        parts.append("AND channel_name != %s")
        params.append(exclude_channel)
    parts.append("ORDER BY created_at LIMIT 1")
    row = fetch_one(sql.SQL(" ".join(parts)), tuple(params))
    return row["channel_name"] if row else None


def channel_name_exists(channel_name: str, exclude_channel: str | None = None) -> bool:
    """频道名是否已被占用（不区分大小写、忽略首尾空格）。"""
    return find_channel_name_conflict(channel_name, exclude_channel) is not None


def assert_channel_name_available(channel_name: str, exclude_channel: str | None = None) -> None:
    """频道名已被其他频道占用时抛出 ValueError（提示已存在、请换一个）。"""
    conflict = find_channel_name_conflict(channel_name, exclude_channel)
    if conflict:
        raise ValueError(channel_name_taken_message(conflict))


class DuplicateChannelError(ValueError):
    """显示名 / 描述 / 代理与其他频道重复；duplicates 携带重复频道明细供前端复用配置。"""

    def __init__(self, message: str, duplicates: dict):
        super().__init__(message)
        self.duplicates = duplicates


_DUP_CHANNEL_COLUMNS = (
    "channel_name, display_name, group_name, proxy, description, "
    "oauth_status, is_active, created_at, "
    "CASE WHEN oauth_client_secret IS NOT NULL THEN true ELSE false END AS has_client_secret, "
    "COALESCE(oauth_client_secret->'installed'->>'client_id', "
    "oauth_client_secret->'web'->>'client_id') AS oauth_client_id"
)


def _normalize_dup_rows(rows: list[dict]) -> list[dict]:
    """把 datetime 等字段转为可 JSON 序列化的形式（API 错误详情需直接 JSON 返回）。"""
    normalized: list[dict] = []
    for row in rows or []:
        item = dict(row)
        created = item.get("created_at")
        if hasattr(created, "isoformat"):
            item["created_at"] = created.isoformat()
        normalized.append(item)
    return normalized


# 重复检测字段：显示名 / 描述 / 代理（分组是共用归类，不视为重复）
_DUP_FIELDS = (
    ("display_name", "显示名"),
    ("description", "描述"),
    ("proxy", "代理"),
)


def _find_duplicate_channels(display_name: str = "", proxy: str = "", description: str = "",
                             exclude_channel: str | None = None) -> dict:
    """查找显示名 / 描述 / 代理重复的频道，返回各字段对应的重复频道列表。"""
    values = {
        "display_name": (display_name or "").strip(),
        "description": (description or "").strip(),
        "proxy": (proxy or "").strip(),
    }
    duplicates: dict[str, list[dict]] = {key: [] for key, _ in _DUP_FIELDS}

    for key, _label in _DUP_FIELDS:
        val = values[key]
        if not val:
            continue
        cond = f"btrim(COALESCE({key}, '')) = %s"
        params: tuple = (val,)
        if exclude_channel:
            cond += " AND channel_name != %s"
            params += (exclude_channel,)
        duplicates[key] = _normalize_dup_rows(fetch_all(
            sql.SQL(f"SELECT {_DUP_CHANNEL_COLUMNS} FROM public.channels "
                    f"WHERE {cond} ORDER BY created_at"),
            params,
        ))

    return duplicates


def format_duplicate_message(duplicates: dict) -> str:
    parts: list[str] = []
    proxy_names = [c["channel_name"] for c in duplicates.get("proxy") or []]
    desc_names = [c["channel_name"] for c in duplicates.get("description") or []]
    display_names = [c["channel_name"] for c in duplicates.get("display_name") or []]
    if proxy_names:
        parts.append(f"代理已被频道「{'、'.join(proxy_names)}」使用，不允许重复")
    if desc_names:
        parts.append(f"描述与频道「{'、'.join(desc_names)}」重复，不允许重复")
    if display_names:
        parts.append(f"显示名与频道「{'、'.join(display_names)}」重复，不允许重复")
    return "；".join(parts) or "存在重复频道"


# 兼容旧名称（旧测试 / 外部引用）
_format_duplicate_message = format_duplicate_message


def _filter_reuse_source_duplicates(duplicates: dict, reuse_source_name: str) -> dict:
    """复用来源频道时，忽略与该来源频道本身的描述 / 代理重复（显示名仍严格校验）。"""
    if not reuse_source_name:
        return duplicates
    filtered: dict[str, list[dict]] = {key: list(duplicates.get(key) or []) for key, _ in _DUP_FIELDS}
    for key, _label in _DUP_FIELDS:
        if key == "display_name":
            continue
        filtered[key] = [c for c in filtered[key] if c["channel_name"] != reuse_source_name]
    return filtered


def find_new_channel_duplicates(display_name: str = "", description: str = "", proxy: str = "",
                                exclude_channel: str | None = None,
                                reuse_from_channel: str = "") -> dict:
    """计算「按给定字段新建频道」会命中的重复配置（只读，不写库）。

    与 create_channel 的重复校验规则完全一致；create_channel 用它决定是否抛
    DuplicateChannelError（force=True 时跳过）。注意：预授权（频道名留空）流程
    不走重复校验，直接以 force=True 创建（只有频道名唯一）。
    """
    duplicates = _find_duplicate_channels(
        display_name=display_name, description=description, proxy=proxy,
        exclude_channel=exclude_channel,
    )
    return _filter_reuse_source_duplicates(duplicates, (reuse_from_channel or "").strip())


def has_duplicate_channels(duplicates: dict | None) -> bool:
    """duplicates 中是否存在任意重复字段。"""
    return any((duplicates or {}).get(key) for key, _ in _DUP_FIELDS)


def create_channel(channel_name: str, display_name: str = "", description: str = "",
                   oauth_client_secret: dict = None, proxy: str = "", group_name: str = "",
                   force: bool = False, reuse_from_channel: str = "") -> dict:
    """新增频道。
    force=True 表示用户已确认，允许显示名/描述/代理与其他频道重复使用。
    reuse_from_channel 指定复用来源频道：允许与该来源频道重复（描述 / 代理），并复制其
    OAuth client_secret 与频道运行配置（频道名相关配置自动绑定为新频道）；
    显示名不复用，仍按唯一性规则校验。
    """
    # 频道名必须唯一：无论是否 force / 复用配置，都不允许与已有频道同名（不区分大小写、忽略首尾空格）
    channel_name = validate_channel_name(channel_name)

    proxy = (proxy or "").strip()
    reuse_source_name = (reuse_from_channel or "").strip()
    reuse_source = None
    if reuse_source_name:
        if reuse_source_name == channel_name:
            raise ValueError("复用来源不能是新频道自身")
        reuse_source = fetch_one(
            sql.SQL("""
                SELECT channel_name, oauth_client_secret
                FROM public.channels WHERE channel_name = %s
            """),
            (reuse_source_name,),
        )
        if not reuse_source:
            raise ValueError(f"要复用的来源频道「{reuse_source_name}」不存在")

    assert_channel_name_available(channel_name)

    duplicates = find_new_channel_duplicates(
        display_name=display_name, description=description, proxy=proxy,
        exclude_channel=channel_name, reuse_from_channel=reuse_source_name,
    )
    if not force and has_duplicate_channels(duplicates):
        raise DuplicateChannelError(format_duplicate_message(duplicates), duplicates)

    # 复用来源频道时，若本次未上传新的 client_secret 则自动沿用来源频道的
    if oauth_client_secret is None and reuse_source:
        oauth_client_secret = reuse_source.get("oauth_client_secret")

    try:
        row = fetch_one(
            sql.SQL("""
                INSERT INTO public.channels (channel_name, display_name, description, oauth_client_secret, proxy, group_name)
                VALUES (%s, %s, %s, %s, %s, %s)
                RETURNING *
            """),
            (channel_name, display_name or channel_name, description,
             Jsonb(oauth_client_secret) if oauth_client_secret else None,
             proxy or None, group_name or ""),
        )
    except Exception as exc:
        # 并发创建同名频道时由唯一索引兜底（23505 unique_violation）
        if str(getattr(exc, "sqlstate", "")) == "23505" or exc.__class__.__name__ == "UniqueViolation":
            raise ValueError(channel_name_taken_message(channel_name)) from exc
        raise

    # 创建配置（只保留频道级 Key，剔除全局 Key 防止覆盖全局设置）
    from ..config_schema import GLOBAL_CONFIG_KEYS, CHANNEL_SPECIFIC_KEYS
    channel_config = None
    if reuse_source_name:
        src_cfg_row = fetch_one(
            sql.SQL("SELECT config_json FROM public.channel_configs WHERE channel_name = %s"),
            (reuse_source_name,),
        )
        if src_cfg_row and src_cfg_row.get("config_json"):
            channel_config = {
                k: v for k, v in dict(src_cfg_row["config_json"]).items()
                if k not in GLOBAL_CONFIG_KEYS
            }
    if not channel_config:
        channel_config = {
            k: v for k, v in DEFAULT_CONFIG.items()
            if k not in GLOBAL_CONFIG_KEYS
        }
        # 合并用户自定义的新增频道默认配置
        user_defaults = get_new_channel_defaults()
        for k, v in user_defaults.items():
            if k in CHANNEL_SPECIFIC_KEYS and k not in _AUTO_SET_KEYS:
                channel_config[k] = coerce_value(k, v)
    channel_config["YOUTUBE_CHANNEL_NAME"] = channel_name
    channel_config["PROJECT_FLAG"] = channel_name
    # 同步代理到频道配置中的 YOUTUBE_UPLOAD_PROXIES（pipeline 读取此 Key）
    channel_config["YOUTUBE_UPLOAD_PROXIES"] = proxy or ""
    execute(
        sql.SQL("""
            INSERT INTO public.channel_configs (channel_name, config_json)
            VALUES (%s, %s)
            ON CONFLICT (channel_name) DO NOTHING
        """),
        (channel_name, Jsonb(channel_config)),
    )

    return row


def _rename_channel(channel_name: str, new_name: str, updates: dict, proxy: str = None) -> int:
    """事务内重命名频道：更新 channels 并同步所有引用频道名的关联数据。

    - channel_configs.channel_name 通过外键 ON UPDATE CASCADE 自动跟随
    - 其余表（凭证/运行设置/任务/定时任务/外包任务/播放快照/断点状态）显式更新
    - config_json / config_snapshot / config_overrides 中内嵌的频道名与项目标记同步替换
    返回 1 表示成功，0 表示原频道不存在。
    """
    with transaction() as conn:
        with conn.cursor() as cur:
            # 目标频道名不存在对应频道，若残留孤立旧记录（如历史删除频道遗留的快照/凭证），
            # 先清理这些主键会冲突的记录，避免改名失败
            for table, col in (
                ("youtube_credentials", "channel_name"),
                ("channel_runtime_settings", "channel_name"),
                ("channel_view_snapshots", "channel_name"),
                ("book_processing_states", "project_flag"),
            ):
                cur.execute(
                    sql.SQL("DELETE FROM public.{} WHERE {} = %s").format(
                        sql.Identifier(table), sql.Identifier(col)
                    ),
                    (new_name,),
                )

            set_updates = dict(updates)
            set_updates["channel_name"] = new_name
            set_parts = sql.SQL(", ").join(
                sql.SQL("{} = {}").format(sql.Identifier(k), sql.Placeholder())
                for k in set_updates
            )
            cur.execute(
                sql.SQL("UPDATE public.channels SET {}, updated_at = now() WHERE channel_name = {}").format(
                    set_parts, sql.Placeholder()
                ),
                tuple(set_updates.values()) + (channel_name,),
            )
            if cur.rowcount == 0:
                return 0

            # channel_configs.channel_name 已由外键级联更新为新频道名
            for table in (
                "youtube_credentials",
                "channel_runtime_settings",
                "run_tasks",
                "oauth_states",
                "hf_jobs",
                "channel_view_snapshots",
            ):
                cur.execute(
                    sql.SQL("UPDATE public.{} SET channel_name = %s WHERE channel_name = %s").format(
                        sql.Identifier(table)
                    ),
                    (new_name, channel_name),
                )

            # 定时任务：同步频道名，以及 config_overrides 中的 PROJECT_FLAG
            cur.execute(
                sql.SQL("""
                    UPDATE public.scheduled_tasks
                    SET channel_name = %s,
                        config_overrides = CASE
                            WHEN config_overrides IS NOT NULL
                                 AND config_overrides->>'PROJECT_FLAG' = %s
                            THEN jsonb_set(config_overrides, '{PROJECT_FLAG}', to_jsonb(%s::text), true)
                            ELSE config_overrides
                        END,
                        updated_at = now()
                    WHERE channel_name = %s
                """),
                (new_name, channel_name, new_name, channel_name),
            )

            # 断点续跑状态：project_flag 即频道名
            cur.execute(
                sql.SQL("""
                    UPDATE public.book_processing_states
                    SET project_flag = %s, updated_at = now()
                    WHERE project_flag = %s
                """),
                (new_name, channel_name),
            )

            # 频道配置内嵌的频道名 / 项目标记 / 代理（如本次同时修改了代理）
            if proxy is not None:
                config_sql = sql.SQL("""
                    UPDATE public.channel_configs
                    SET config_json = jsonb_set(
                            jsonb_set(
                                jsonb_set(config_json, '{YOUTUBE_CHANNEL_NAME}', to_jsonb(%s::text), true),
                                '{PROJECT_FLAG}',
                                CASE WHEN COALESCE(config_json->>'PROJECT_FLAG', '') IN ('', %s)
                                     THEN to_jsonb(%s::text)
                                     ELSE config_json->'PROJECT_FLAG' END,
                                true),
                            '{YOUTUBE_UPLOAD_PROXIES}', to_jsonb(%s::text), true),
                        updated_at = now()
                    WHERE channel_name = %s
                """)
                config_params = (new_name, channel_name, new_name, proxy or "", new_name)
            else:
                config_sql = sql.SQL("""
                    UPDATE public.channel_configs
                    SET config_json = jsonb_set(
                            jsonb_set(config_json, '{YOUTUBE_CHANNEL_NAME}', to_jsonb(%s::text), true),
                            '{PROJECT_FLAG}',
                            CASE WHEN COALESCE(config_json->>'PROJECT_FLAG', '') IN ('', %s)
                                 THEN to_jsonb(%s::text)
                                 ELSE config_json->'PROJECT_FLAG' END,
                            true),
                        updated_at = now()
                    WHERE channel_name = %s
                """)
                config_params = (new_name, channel_name, new_name, new_name)
            cur.execute(config_sql, config_params)

            # 运行任务配置快照内嵌的频道名 / 项目标记
            cur.execute(
                sql.SQL("""
                    UPDATE public.run_tasks
                    SET config_snapshot = jsonb_set(
                            jsonb_set(config_snapshot, '{YOUTUBE_CHANNEL_NAME}', to_jsonb(%s::text), true),
                            '{PROJECT_FLAG}',
                            CASE WHEN COALESCE(config_snapshot->>'PROJECT_FLAG', '') IN ('', %s)
                                 THEN to_jsonb(%s::text)
                                 ELSE config_snapshot->'PROJECT_FLAG' END,
                            true)
                    WHERE channel_name = %s
                      AND config_snapshot IS NOT NULL
                      AND config_snapshot <> '{}'::jsonb
                """),
                (new_name, channel_name, new_name, new_name),
            )
    return 1


def update_channel(channel_name: str, display_name: str = None, description: str = None,
                   is_active: bool = None, proxy: str = None, group_name: str = None,
                   force: bool = False, new_channel_name: str = None) -> int:
    """更新频道信息。proxy 传 None 表示不更新，传 "" 表示清除代理。
    new_channel_name 传入且与当前频道名不同时，在同一事务内重命名频道并同步所有关联数据。
    force=True 表示用户已确认，允许代理与其他频道重复使用。"""
    updates = {}
    if display_name is not None:
        updates["display_name"] = display_name
    if description is not None:
        updates["description"] = description
    if is_active is not None:
        updates["is_active"] = is_active
    if proxy is not None:
        proxy_val = (proxy or "").strip()
        if proxy_val:
            proxy_dups = _find_duplicate_channels(
                proxy=proxy_val, exclude_channel=channel_name,
            )["proxy"]
            if proxy_dups and not force:
                duplicates = {"proxy": proxy_dups, "description": [], "display_name": []}
                raise DuplicateChannelError(format_duplicate_message(duplicates), duplicates)
        updates["proxy"] = proxy_val or None
    if group_name is not None:
        updates["group_name"] = group_name

    target_name = None
    if new_channel_name is not None:
        target_name = validate_channel_name(new_channel_name)
        if target_name == channel_name:
            target_name = None
        else:
            assert_channel_name_available(target_name, exclude_channel=channel_name)

    if not updates and target_name is None:
        return 0

    if target_name is not None:
        return _rename_channel(channel_name, target_name, updates, proxy=proxy)

    set_parts = sql.SQL(", ").join(
        sql.SQL("{} = {}").format(sql.Identifier(k), sql.Placeholder())
        for k in updates.keys()
    )
    stmt = sql.SQL("UPDATE public.channels SET {}, updated_at = now() WHERE channel_name = {}").format(
        set_parts, sql.Placeholder()
    )
    count = execute(stmt, tuple(updates.values()) + (channel_name,))

    # 如果代理有变更，同步到频道配置中的 YOUTUBE_UPLOAD_PROXIES
    if proxy is not None:
        row = fetch_one(
            sql.SQL("SELECT config_json FROM public.channel_configs WHERE channel_name = %s"),
            (channel_name,),
        )
        if row and row.get("config_json"):
            config = dict(row["config_json"])
            config["YOUTUBE_UPLOAD_PROXIES"] = proxy or ""
            execute(
                sql.SQL("""
                    UPDATE public.channel_configs
                    SET config_json = %s, config_version = config_version + 1, updated_at = now()
                    WHERE channel_name = %s
                """),
                (Jsonb(config), channel_name),
            )

    return count


def delete_channel(channel_name: str) -> bool:
    """删除频道（级联清理凭证和配置）。"""
    # 先停止运行中的任务
    execute(
        sql.SQL("UPDATE public.run_tasks SET status = 'cancelled', stop_reason = 'Channel deleted' "
                "WHERE channel_name = %s AND status IN ('queued', 'running')"),
        (channel_name,),
    )
    # 清理凭证
    execute(
        sql.SQL("DELETE FROM public.youtube_credentials WHERE channel_name = %s"),
        (channel_name,),
    )
    # 清理运行时设置
    execute(
        sql.SQL("DELETE FROM public.channel_runtime_settings WHERE channel_name = %s"),
        (channel_name,),
    )
    # 清理断点状态
    execute(
        sql.SQL("DELETE FROM public.book_processing_states WHERE project_flag = %s"),
        (channel_name,),
    )
    # 删除频道（channel_configs 会级联删除）
    count = execute(
        sql.SQL("DELETE FROM public.channels WHERE channel_name = %s"),
        (channel_name,),
    )
    return count > 0


def get_channel_config(channel_name: str, merge_global: bool = True) -> Optional[dict]:
    """获取频道运行配置。

    merge_global=True 时会将全局设置合并到返回结果中（频道值优先），
    使频道详情页展示的是实际生效的配置而非仅数据库原始值。
    """
    row = fetch_one(
        sql.SQL("SELECT config_json, config_version FROM public.channel_configs WHERE channel_name = %s"),
        (channel_name,),
    )
    if not row:
        return None

    config = dict(row["config_json"]) if row["config_json"] else {}

    if merge_global:
        # 合并全局设置：对于缺失的全局 Key，从 global_settings 一次性批量补全（避免 N+1）
        from ..config_schema import GLOBAL_CONFIG_KEYS, CHANNEL_SPECIFIC_KEYS, DEFAULT_CONFIG
        missing_global = [key for key in GLOBAL_CONFIG_KEYS if key not in config]
        if missing_global:
            from .config_service import get_global_settings_map
            global_map = get_global_settings_map(missing_global)
            for key in missing_global:
                global_value = global_map.get(key, "")
                if global_value:
                    config[key] = global_value
                elif key in DEFAULT_CONFIG:
                    config[key] = DEFAULT_CONFIG[key]
        # 频道专属 Key 的默认值补全
        for key in CHANNEL_SPECIFIC_KEYS:
            if key not in config and key in DEFAULT_CONFIG:
                config[key] = DEFAULT_CONFIG[key]

    return {"channel_name": channel_name, "config": config,
            "config_version": row.get("config_version", 1)}


def save_channel_config(channel_name: str, config: dict) -> dict:
    """保存频道运行配置。全局 Key 会被自动剔除，只保留频道级配置。"""
    from ..config_schema import GLOBAL_CONFIG_KEYS, CONFIG_SCHEMA
    
    # 类型转换 + 剔除全局 Key（全局 Key 应通过 global_settings 表管理）
    coerced = {}
    for key, value in config.items():
        if key in GLOBAL_CONFIG_KEYS:
            continue  # 全局 Key 不存入频道配置
        coerced[key] = coerce_value(key, value)
    # 确保频道名正确
    coerced["YOUTUBE_CHANNEL_NAME"] = channel_name
    if not str(coerced.get("PROJECT_FLAG", "")).strip():
        coerced["PROJECT_FLAG"] = channel_name

    # 代理通过频道信息卡片管理，配置编辑器不显示此字段；
    # 保存配置时从 channels.proxy 同步，避免被覆盖丢失
    proxy_row = fetch_one(
        sql.SQL("SELECT proxy FROM public.channels WHERE channel_name = %s"),
        (channel_name,),
    )
    if proxy_row:
        coerced["YOUTUBE_UPLOAD_PROXIES"] = str(proxy_row.get("proxy") or "").strip()

    row = fetch_one(
        sql.SQL("""
            INSERT INTO public.channel_configs (channel_name, config_json, config_version, updated_at)
            VALUES (%s, %s, 1, now())
            ON CONFLICT (channel_name)
            DO UPDATE SET config_json = EXCLUDED.config_json,
                          config_version = public.channel_configs.config_version + 1,
                          updated_at = now()
            RETURNING config_json, config_version
        """),
        (channel_name, Jsonb(coerced)),
    )
    return {"channel_name": channel_name, "config": row["config_json"],
            "config_version": row["config_version"]}


def get_channel_oauth_status(channel_name: str) -> dict:
    """查询频道 OAuth 授权状态。"""
    row = fetch_one(
        sql.SQL("""
            SELECT c.oauth_status, c.last_auth_at,
                   CASE WHEN yc.channel_name IS NOT NULL THEN true ELSE false END AS has_credentials,
                   yc.updated_at AS credential_updated_at
            FROM public.channels c
            LEFT JOIN public.youtube_credentials yc ON yc.channel_name = c.channel_name
            WHERE c.channel_name = %s
        """),
        (channel_name,),
    )
    if not row:
        return {"oauth_status": "not_found", "has_credentials": False}
    return row


def update_oauth_status(channel_name: str, status: str):
    """更新频道 OAuth 状态。"""
    execute(
        sql.SQL("UPDATE public.channels SET oauth_status = %s, last_auth_at = now(), updated_at = now() "
                "WHERE channel_name = %s"),
        (status, channel_name),
    )


def get_oauth_client_secret(channel_name: str) -> Optional[dict]:
    """获取频道的 OAuth client_secret（明文存储）。"""
    row = fetch_one(
        sql.SQL("SELECT oauth_client_secret FROM public.channels WHERE channel_name = %s"),
        (channel_name,),
    )
    if not row or not row.get("oauth_client_secret"):
        return None
    return row["oauth_client_secret"]


def get_channel_proxy(channel_name: str) -> str:
    """获取频道的代理地址，未配置则返回空字符串。"""
    row = fetch_one(
        sql.SQL("SELECT proxy FROM public.channels WHERE channel_name = %s"),
        (channel_name,),
    )
    if not row:
        return ""
    return str(row.get("proxy") or "").strip()


# ═══════════════════════════════════════════════════════════
# 一键导出 / 导入恢复（全部频道）
# ═══════════════════════════════════════════════════════════

CHANNELS_BACKUP_FORMAT = "audiobook-channels-backup"
CHANNELS_BACKUP_VERSION = 1


def _iso_dt(value):
    """datetime → ISO 字符串；None 原样返回。"""
    if value is None:
        return None
    if hasattr(value, "isoformat"):
        return value.isoformat()
    return str(value)


def _parse_dt(value):
    """把 ISO 时间字符串解析为 datetime（无法解析返回 None）。"""
    if not value:
        return None
    if hasattr(value, "isoformat"):
        return value
    try:
        text = str(value).strip()
        if text.endswith("Z"):
            text = text[:-1] + "+00:00"
        return datetime.fromisoformat(text)
    except (ValueError, TypeError):
        return None


def export_all_channels() -> dict:
    """导出全部频道（含运行配置、OAuth client_secret、OAuth 凭证、运行时设置），用于备份/恢复。"""
    channels = fetch_all(sql.SQL("""
        SELECT channel_name, display_name, description, group_name, proxy,
               is_active, oauth_status, last_auth_at, youtube_channel_id, oauth_client_secret
        FROM public.channels
        ORDER BY created_at, channel_name
    """))
    configs = {
        r["channel_name"]: r.get("config_json")
        for r in fetch_all(sql.SQL("SELECT channel_name, config_json FROM public.channel_configs"))
    }
    credentials = {
        r["channel_name"]: r.get("token_json")
        for r in fetch_all(sql.SQL("SELECT channel_name, token_json FROM public.youtube_credentials"))
    }
    runtime: dict[str, dict] = {}
    for r in fetch_all(sql.SQL(
        "SELECT channel_name, setting_key, setting_value FROM public.channel_runtime_settings"
    )):
        runtime.setdefault(r["channel_name"], {})[r["setting_key"]] = r.get("setting_value") or ""

    items: list[dict] = []
    for ch in channels:
        name = ch["channel_name"]
        items.append({
            "channel_name": name,
            "display_name": ch.get("display_name") or "",
            "description": ch.get("description") or "",
            "group_name": ch.get("group_name") or "",
            "proxy": ch.get("proxy") or "",
            "is_active": bool(ch.get("is_active", True)),
            "oauth_status": ch.get("oauth_status") or "pending",
            "last_auth_at": _iso_dt(ch.get("last_auth_at")),
            "youtube_channel_id": ch.get("youtube_channel_id") or "",
            "oauth_client_secret": ch.get("oauth_client_secret"),
            "config": dict(configs.get(name) or {}),
            "credentials": credentials.get(name),
            "runtime_settings": runtime.get(name, {}),
        })
    return {
        "format": CHANNELS_BACKUP_FORMAT,
        "version": CHANNELS_BACKUP_VERSION,
        "exported_at": datetime.now(timezone.utc).isoformat(),
        "count": len(items),
        "channels": items,
    }


CHANNELS_BACKUP_README = """频道备份包说明（audiobook channels backup）
================================================

1. channels.json
   完整频道清单（频道信息 + 运行配置 + OAuth client_secret + OAuth 凭证 + 运行时设置），
   与本 ZIP 均可直接在「频道管理 → 导入恢复」中导入。

2. channels/<频道名>/client_secret.json
   该频道的 Google OAuth 客户端密钥文件（即 Google Cloud 下载的 client_secret.json 原始内容）。

3. channels/<频道名>/token.json
   该频道的 OAuth 授权令牌文件（含 refresh_token，可直接作为 token.json 使用）。

4. channels/<频道名>/config.json
   该频道的运行配置（频道级配置项）。

5. channels/<频道名>/runtime_settings.json
   该频道的运行时设置（频道级）。

6. channels/<频道名>/channel.json
   频道元数据（显示名、描述/邮箱、分组、代理、授权状态、YouTube 频道 ID 等）。

导入恢复时会按频道名去重：已存在或包内重复的频道自动跳过，不覆盖现有频道。
"""

_SAFE_DIR_RE = re.compile(r'[<>:"|?*\\/\x00-\x1f]')


def _safe_channel_dir(channel_name: str, used: set) -> str:
    """把频道名转换为 ZIP 内安全的目录名（保留中文/字母数字，替换文件系统非法字符并避免重名）。"""
    base = _SAFE_DIR_RE.sub("_", str(channel_name or "").strip()).strip(". ")
    if not base:
        base = "channel"
    name = base
    idx = 2
    while name.lower() in used:
        name = f"{base}_{idx}"
        idx += 1
    used.add(name.lower())
    return name


def _json_bytes(data) -> bytes:
    return json.dumps(data, ensure_ascii=False, indent=2).encode("utf-8")


def build_channels_backup_zip(payload: dict | None = None) -> bytes:
    """生成频道完整备份 ZIP（channels.json + 每个频道独立授权/配置文件）。

    供「频道管理 → 导出全部」下载，便于线下直接取用 client_secret.json / token.json，
    同时整个 ZIP 可直接导回系统恢复。
    """
    if payload is None:
        payload = export_all_channels()

    buf = io.BytesIO()
    used_dirs: set[str] = set()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("README.txt", CHANNELS_BACKUP_README)
        zf.writestr("channels.json", _json_bytes(payload))
        for item in payload.get("channels") or []:
            if not isinstance(item, dict):
                continue
            ch_name = str(item.get("channel_name") or "").strip()
            if not ch_name:
                continue
            folder = f"channels/{_safe_channel_dir(ch_name, used_dirs)}"
            meta = {
                k: item.get(k)
                for k in (
                    "channel_name", "display_name", "description", "group_name", "proxy",
                    "is_active", "oauth_status", "last_auth_at", "youtube_channel_id",
                )
            }
            zf.writestr(f"{folder}/channel.json", _json_bytes(meta))
            secret = item.get("oauth_client_secret")
            if isinstance(secret, dict) and secret:
                zf.writestr(f"{folder}/client_secret.json", _json_bytes(secret))
            creds = item.get("credentials")
            if isinstance(creds, dict) and creds:
                zf.writestr(f"{folder}/token.json", _json_bytes(creds))
            config = item.get("config")
            zf.writestr(f"{folder}/config.json", _json_bytes(config if isinstance(config, dict) else {}))
            runtime = item.get("runtime_settings")
            if isinstance(runtime, dict) and runtime:
                zf.writestr(f"{folder}/runtime_settings.json", _json_bytes(runtime))
    return buf.getvalue()


def _read_zip_json(zf: zipfile.ZipFile, member: str):
    """读取 ZIP 内 JSON 成员（不存在或非法返回 None，不抛异常）。"""
    try:
        raw = zf.read(member)
    except KeyError:
        return None
    try:
        return json.loads(raw.decode("utf-8-sig"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        return None


def import_channels_zip(data: bytes) -> dict:
    """从频道备份 ZIP 导入恢复。

    以 channels.json 为主数据源；若频道文件夹中存在独立的 client_secret.json / token.json /
    config.json / runtime_settings.json 且主数据缺失对应字段，则从这些文件补全。
    也兼容没有 channels.json、只有 channels/<频道名>/... 文件的备份包。
    """
    if not data:
        raise ValueError("导入文件为空")
    try:
        zf = zipfile.ZipFile(io.BytesIO(data))
    except zipfile.BadZipFile:
        raise ValueError("ZIP 文件损坏或不是合法的 ZIP 备份包")

    with zf:
        names = zf.namelist()

        base_payload = None
        for candidate in names:
            norm = candidate.replace("\\", "/")
            if norm == "channels.json" or norm.endswith("/channels.json"):
                loaded = _read_zip_json(zf, candidate)
                if isinstance(loaded, list):
                    base_payload = {"channels": loaded}
                elif isinstance(loaded, dict) and isinstance(loaded.get("channels"), list):
                    base_payload = loaded
                if base_payload is not None:
                    break

        items: list = list(base_payload.get("channels")) if base_payload else []
        payload: dict = dict(base_payload) if base_payload else {
            "format": CHANNELS_BACKUP_FORMAT,
            "version": CHANNELS_BACKUP_VERSION,
            "channels": items,
        }

        # 收集 channels/<频道文件夹>/<文件> 成员
        folders: dict[str, dict[str, str]] = {}
        for candidate in names:
            norm = candidate.replace("\\", "/")
            m = re.search(r"(?:^|/)channels/([^/]+)/([^/]+)$", norm)
            if not m:
                continue
            folder, fname = m.group(1), m.group(2)
            folders.setdefault(folder, {})[fname.lower()] = candidate

        by_name: dict[str, dict] = {}
        for item in items:
            if isinstance(item, dict):
                key = str(item.get("channel_name") or "").strip().lower()
                if key and key not in by_name:
                    by_name[key] = item

        for folder, files in folders.items():
            meta = _read_zip_json(zf, files["channel.json"]) if "channel.json" in files else None
            folder_name = meta.get("channel_name") if isinstance(meta, dict) else None
            folder_name = str(folder_name or folder).strip()
            key = folder_name.lower()
            item = by_name.get(key)
            if item is None:
                item = {"channel_name": folder_name}
                if isinstance(meta, dict):
                    item.update({k: v for k, v in meta.items() if k != "channel_name"})
                items.append(item)
                by_name[key] = item
            elif isinstance(meta, dict):
                # 以 channels.json 为主，仅补全其中缺失/为空的元数据字段
                for mk, mv in meta.items():
                    if mk == "channel_name":
                        continue
                    if mk not in item or item.get(mk) in (None, ""):
                        item[mk] = mv

            if not item.get("oauth_client_secret") and "client_secret.json" in files:
                sec = _read_zip_json(zf, files["client_secret.json"])
                if isinstance(sec, dict) and sec:
                    item["oauth_client_secret"] = sec
            if not item.get("credentials") and "token.json" in files:
                tok = _read_zip_json(zf, files["token.json"])
                if isinstance(tok, dict) and tok:
                    item["credentials"] = tok
            if not item.get("config") and "config.json" in files:
                cfg = _read_zip_json(zf, files["config.json"])
                if isinstance(cfg, dict):
                    item["config"] = cfg
            if not item.get("runtime_settings") and "runtime_settings.json" in files:
                rt = _read_zip_json(zf, files["runtime_settings.json"])
                if isinstance(rt, dict):
                    item["runtime_settings"] = rt

        if not items:
            raise ValueError("ZIP 备份包中未找到频道数据（缺少 channels.json 与 channels/ 目录）")

        payload["channels"] = items
        result = import_channels(payload)
        result["source"] = "zip"
        return result


def _restore_channel(channel_name: str, item: dict) -> None:
    """把备份中的单个频道写回数据库（频道 + 配置 + OAuth 密钥 + 凭证 + 运行时设置，单事务）。"""
    from ..config_schema import GLOBAL_CONFIG_KEYS, CHANNEL_SPECIFIC_KEYS

    proxy = str(item.get("proxy") or "").strip()
    display_name = str(item.get("display_name") or "").strip() or channel_name
    description = str(item.get("description") or "")
    group_name = str(item.get("group_name") or "").strip()
    youtube_channel_id = str(item.get("youtube_channel_id") or "").strip() or None

    is_active = item.get("is_active", True)
    if isinstance(is_active, str):
        is_active = is_active.strip().lower() not in ("false", "0", "no", "off", "")
    is_active = bool(is_active)

    oauth_secret = item.get("oauth_client_secret") or None
    if not isinstance(oauth_secret, dict):
        oauth_secret = None
    credentials = item.get("credentials") or None
    if not isinstance(credentials, dict) or not credentials:
        credentials = None

    # 没有凭证不能标记为已授权
    oauth_status = str(item.get("oauth_status") or "").strip()
    if not credentials:
        if oauth_status in ("", "authorized"):
            oauth_status = "pending"
    elif not oauth_status:
        oauth_status = "authorized"

    config = item.get("config") or {}
    if not isinstance(config, dict):
        config = {}
    channel_config = {k: v for k, v in config.items() if k not in GLOBAL_CONFIG_KEYS}
    if not channel_config:
        channel_config = {k: v for k, v in DEFAULT_CONFIG.items() if k not in GLOBAL_CONFIG_KEYS}
        for k, v in get_new_channel_defaults().items():
            if k in CHANNEL_SPECIFIC_KEYS and k not in _AUTO_SET_KEYS:
                channel_config[k] = coerce_value(k, v)
    if not str(channel_config.get("YOUTUBE_CHANNEL_NAME") or "").strip():
        channel_config["YOUTUBE_CHANNEL_NAME"] = channel_name
    if not str(channel_config.get("PROJECT_FLAG") or "").strip():
        channel_config["PROJECT_FLAG"] = channel_name
    # 代理以 channels.proxy 为准，同步到频道配置（pipeline 读取此 Key）
    channel_config["YOUTUBE_UPLOAD_PROXIES"] = proxy

    runtime_settings = item.get("runtime_settings") or {}
    if not isinstance(runtime_settings, dict):
        runtime_settings = {}

    with transaction() as conn:
        with conn.cursor() as cur:
            cur.execute(sql.SQL("""
                INSERT INTO public.channels
                    (channel_name, display_name, description, is_active, oauth_status,
                     oauth_client_secret, last_auth_at, proxy, group_name, youtube_channel_id)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """), (
                channel_name, display_name, description, is_active, oauth_status,
                Jsonb(oauth_secret) if oauth_secret else None,
                _parse_dt(item.get("last_auth_at")),
                proxy or None, group_name, youtube_channel_id,
            ))
            cur.execute(sql.SQL("""
                INSERT INTO public.channel_configs (channel_name, config_json, config_version)
                VALUES (%s, %s, 1)
                ON CONFLICT (channel_name) DO NOTHING
            """), (channel_name, Jsonb(channel_config)))
            if credentials:
                cur.execute(sql.SQL("""
                    INSERT INTO public.youtube_credentials (channel_name, token_json)
                    VALUES (%s, %s)
                    ON CONFLICT (channel_name) DO NOTHING
                """), (channel_name, Jsonb(credentials)))
            for setting_key, setting_value in runtime_settings.items():
                key = str(setting_key or "").strip()
                if not key:
                    continue
                cur.execute(sql.SQL("""
                    INSERT INTO public.channel_runtime_settings (channel_name, setting_key, setting_value)
                    VALUES (%s, %s, %s)
                    ON CONFLICT (channel_name, setting_key) DO NOTHING
                """), (channel_name, key, "" if setting_value is None else str(setting_value)))


def _extract_import_channel_items(payload) -> list:
    """兼容 {channels:[...]} 备份格式与裸数组格式。"""
    if isinstance(payload, list):
        items = payload
    elif isinstance(payload, dict):
        items = payload.get("channels")
    else:
        items = None
    if not isinstance(items, list):
        raise ValueError("导入文件格式不正确：缺少 channels 列表")
    return items


def import_channels(payload) -> dict:
    """导入恢复频道备份（去重：已存在同名频道或文件内重复的频道一律跳过，不覆盖现有频道）。

    跳过显示名/描述/代理的重复校验（恢复备份时这些字段天然可能与现有频道相同），
    只按频道名（不区分大小写、忽略首尾空格）去重。
    """
    items = _extract_import_channel_items(payload)

    imported_names: list[str] = []
    skipped_existing: list[str] = []
    skipped_duplicate: list[str] = []
    failed_items: list[dict] = []
    seen: set[str] = set()

    for idx, item in enumerate(items):
        if not isinstance(item, dict):
            failed_items.append({"channel_name": f"#{idx + 1}", "error": "数据项不是对象"})
            continue
        raw_name = str(item.get("channel_name") or "")
        try:
            name = validate_channel_name(raw_name)
        except ValueError as e:
            failed_items.append({"channel_name": raw_name.strip() or f"#{idx + 1}", "error": str(e)})
            continue
        key = name.lower()
        if key in seen:
            skipped_duplicate.append(name)
            continue
        seen.add(key)
        if find_channel_name_conflict(name):
            skipped_existing.append(name)
            continue
        try:
            _restore_channel(name, item)
            imported_names.append(name)
        except Exception as e:
            logger.warning("导入频道 %s 失败: %s", name, e)
            failed_items.append({"channel_name": name, "error": str(e)})

    return {
        "total": len(items),
        "imported": len(imported_names),
        "skipped": len(skipped_existing) + len(skipped_duplicate),
        "skipped_existing": len(skipped_existing),
        "skipped_duplicate": len(skipped_duplicate),
        "failed": len(failed_items),
        "imported_names": imported_names,
        "skipped_existing_names": skipped_existing,
        "skipped_duplicate_names": skipped_duplicate,
        "failed_items": failed_items,
    }
