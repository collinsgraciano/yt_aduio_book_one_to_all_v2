"""频道管理服务。"""

from __future__ import annotations

import json
from datetime import datetime, timezone
from typing import Optional
from psycopg.types.json import Jsonb
from psycopg import sql

from ..database import fetch_one, fetch_all, execute, table_identifier
from ..config_schema import DEFAULT_CONFIG, coerce_value, CONFIG_SCHEMA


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


class DuplicateChannelError(ValueError):
    """代理或描述与其他频道重复；duplicates 携带重复频道明细供前端展示。"""

    def __init__(self, message: str, duplicates: dict):
        super().__init__(message)
        self.duplicates = duplicates


_DUP_CHANNEL_COLUMNS = (
    "channel_name, display_name, group_name, proxy, description, "
    "oauth_status, is_active, created_at"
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


def _find_duplicate_channels(proxy: str = "", description: str = "",
                             exclude_channel: str | None = None) -> dict:
    """查找代理 / 描述重复的频道，返回 {'proxy': [...], 'description': [...]}。"""
    proxy_val = (proxy or "").strip()
    desc_val = (description or "").strip()
    duplicates: dict[str, list[dict]] = {"proxy": [], "description": []}

    if proxy_val:
        cond = "btrim(COALESCE(proxy, '')) = %s"
        params: tuple = (proxy_val,)
        if exclude_channel:
            cond += " AND channel_name != %s"
            params += (exclude_channel,)
        duplicates["proxy"] = _normalize_dup_rows(fetch_all(
            sql.SQL(f"SELECT {_DUP_CHANNEL_COLUMNS} FROM public.channels "
                    f"WHERE {cond} ORDER BY created_at"),
            params,
        ))

    if desc_val:
        cond = "btrim(COALESCE(description, '')) = %s"
        params = (desc_val,)
        if exclude_channel:
            cond += " AND channel_name != %s"
            params += (exclude_channel,)
        duplicates["description"] = _normalize_dup_rows(fetch_all(
            sql.SQL(f"SELECT {_DUP_CHANNEL_COLUMNS} FROM public.channels "
                    f"WHERE {cond} ORDER BY created_at"),
            params,
        ))

    return duplicates


def _format_duplicate_message(duplicates: dict) -> str:
    parts: list[str] = []
    proxy_names = [c["channel_name"] for c in duplicates.get("proxy") or []]
    desc_names = [c["channel_name"] for c in duplicates.get("description") or []]
    if proxy_names:
        parts.append(f"代理已被频道「{'、'.join(proxy_names)}」使用，不允许重复")
    if desc_names:
        parts.append(f"描述与频道「{'、'.join(desc_names)}」重复，不允许重复")
    return "；".join(parts) or "存在重复频道"


def create_channel(channel_name: str, display_name: str = "", description: str = "",
                   oauth_client_secret: dict = None, proxy: str = "", group_name: str = "",
                   force: bool = False) -> dict:
    """新增频道。force=True 表示用户已确认，允许代理/描述与其他频道重复使用。"""
    proxy = (proxy or "").strip()
    duplicates = _find_duplicate_channels(
        proxy=proxy, description=description, exclude_channel=channel_name,
    )
    if not force and (duplicates["proxy"] or duplicates["description"]):
        raise DuplicateChannelError(_format_duplicate_message(duplicates), duplicates)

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

    # 创建默认配置（只保留频道级 Key，剔除全局 Key 防止覆盖全局设置）
    from ..config_schema import GLOBAL_CONFIG_KEYS, CHANNEL_SPECIFIC_KEYS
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
    if proxy:
        channel_config["YOUTUBE_UPLOAD_PROXIES"] = proxy
    execute(
        sql.SQL("""
            INSERT INTO public.channel_configs (channel_name, config_json)
            VALUES (%s, %s)
            ON CONFLICT (channel_name) DO NOTHING
        """),
        (channel_name, Jsonb(channel_config)),
    )

    return row


def update_channel(channel_name: str, display_name: str = None, description: str = None,
                   is_active: bool = None, proxy: str = None, group_name: str = None,
                   force: bool = False) -> int:
    """更新频道信息。proxy 传 None 表示不更新，传 "" 表示清除代理。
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
                duplicates = {"proxy": proxy_dups, "description": []}
                raise DuplicateChannelError(_format_duplicate_message(duplicates), duplicates)
        updates["proxy"] = proxy_val or None
    if group_name is not None:
        updates["group_name"] = group_name

    if not updates:
        return 0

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
