"""YouTube OAuth 服务 — 使用数据库表替代 Redis 存储 state。

支持两种授权模式：
- channel 模式（原有）：频道已存在，授权后写回该频道凭证，并校验所填频道名与
  YouTube 账号真实频道标题是否一致（不一致时返回提示与建议改名）。
- pending 模式（新增）：新建频道时可不填频道名，先授权；授权成功后调用 YouTube Data API
  （channels.list mine=true）获取真实频道标题，自动规范化频道名并创建频道；
  若该 YouTube 频道（按 YouTube 频道 ID / 频道名）已存在，则不重复创建，
  直接更新已有频道的授权凭证。
"""

from __future__ import annotations

import json
import logging
import re
import secrets
from typing import Optional
from urllib.parse import urlparse, parse_qs

import requests
from psycopg import sql
from psycopg.types.json import Jsonb

from ..settings import settings as app_settings
from ..database import fetch_one, execute
from .channel_service import (
    DuplicateChannelError,
    create_channel,
    find_channel_name_conflict,
    find_new_channel_duplicates,
    format_duplicate_message,
    get_channel,
    get_channel_proxy,
    get_oauth_client_secret,
    has_duplicate_channels,
    update_oauth_status,
    validate_channel_name,
)

logger = logging.getLogger(__name__)

# 查询授权账号自身频道信息时使用的 YouTube Data API 端点
YOUTUBE_CHANNELS_API = "https://www.googleapis.com/youtube/v3/channels"


def _get_proxy_dict(channel_name: str) -> dict:
    """获取频道的代理配置，返回 requests 格式的 proxies dict。无代理时返回空 dict。"""
    proxy = get_channel_proxy(channel_name)
    if not proxy:
        return {}
    return {"http": proxy, "https": proxy}


def _proxy_dict_from_url(proxy: str) -> dict:
    proxy = (proxy or "").strip()
    if not proxy:
        return {}
    return {"http": proxy, "https": proxy}


_PROXY_URL_SCHEMES = {"http", "https", "socks4", "socks4a", "socks5", "socks5h"}


def validate_proxy_url(proxy: str) -> str:
    """校验并规范化代理地址；留空表示直连。

    提前校验可避免把格式错误的代理带到 OAuth token 交换阶段，导致授权码被消费后才报
    InvalidURL / InvalidSchema 之类的底层错误。
    """
    value = (proxy or "").strip()
    if not value:
        return ""
    parsed = urlparse(value)
    try:
        port = parsed.port
    except ValueError:
        port = None
    if (
        parsed.scheme.lower() not in _PROXY_URL_SCHEMES
        or not parsed.hostname
        or not port
    ):
        raise ValueError(
            "代理地址格式不正确：应为 socks5h://用户名:密码@主机:端口 或 http://主机:端口 形式（可直连则留空）"
        )
    return value


def _save_pending_state_payload(state: str, payload: dict):
    """把最新 payload（例如已换取到的 token）写回预授权会话，便于失败后重试。"""
    execute(
        sql.SQL("UPDATE public.oauth_states SET payload = %s WHERE state = %s"),
        (Jsonb(payload), state),
    )


def _delete_oauth_state(state: str):
    if state:
        execute(
            sql.SQL("DELETE FROM public.oauth_states WHERE state = %s"),
            (state,),
        )


def _exchange_code_for_token(flow, code: str):
    """用授权码换取 token；失败时转成可读的 ValueError（授权码一次性，失败后需重新授权）。"""
    try:
        flow.fetch_token(code=code)
    except Exception as exc:  # noqa: BLE001 - oauthlib / requests 异常统一转为业务错误
        raise ValueError(
            "换取访问令牌失败：授权码可能已被使用、已过期或回调 URL 不完整，请重新发起授权"
            f"（{type(exc).__name__}: {exc}）"
        ) from exc


def _upsert_youtube_credentials(channel_name: str, token_dict: dict):
    """写入或更新 YouTube OAuth 凭证（多处调用共用）。"""
    execute(
        sql.SQL("""
            INSERT INTO public.youtube_credentials (channel_name, token_json, updated_at)
            VALUES (%s, %s, now())
            ON CONFLICT (channel_name)
            DO UPDATE SET token_json = EXCLUDED.token_json, updated_at = EXCLUDED.updated_at
        """),
        (channel_name, Jsonb(token_dict)),
    )


def _save_youtube_channel_id(channel_name: str, youtube_channel_id: str):
    """记录频道绑定的 YouTube 频道 ID（用于重复添加检测）。"""
    if not youtube_channel_id:
        return
    execute(
        sql.SQL("UPDATE public.channels SET youtube_channel_id = %s WHERE channel_name = %s"),
        (youtube_channel_id, channel_name),
    )


def _cleanup_expired_states():
    """清理过期的 OAuth state（超过 TTL 的记录）。"""
    execute(
        sql.SQL("DELETE FROM public.oauth_states WHERE created_at < now() - make_interval(secs => %s)"),
        (app_settings.oauth_state_ttl_seconds,),
    )


def _build_authorization_url(client_secret: dict, state: str) -> tuple[str, str]:
    """构造 Google OAuth 授权 URL，返回 (auth_url, redirect_uri)。"""
    from google_auth_oauthlib.flow import Flow

    redirect_uri = f"{app_settings.base_url}/api/oauth/callback"
    try:
        flow = Flow.from_client_config(
            client_secret,
            scopes=[app_settings.youtube_scopes],
            state=state,
            redirect_uri=redirect_uri,
        )
        auth_url, _ = flow.authorization_url(prompt="consent", access_type="offline")
    except Exception as exc:  # noqa: BLE001 - client_secret 格式错误给出可读提示
        raise ValueError(f"OAuth client_secret.json 格式不正确，无法生成授权链接：{exc}") from exc
    return auth_url, redirect_uri


def _fetch_youtube_channel_identity(token_dict: dict, proxy_dict: Optional[dict] = None) -> dict:
    """调用 YouTube Data API 获取当前授权账号的频道 ID 与标题。

    使用 channels.list(part=snippet, mine=true)：返回当前 OAuth 凭证对应的频道。
    失败时抛出 RuntimeError（由调用方决定是否降级处理）。
    """
    access_token = str((token_dict or {}).get("token") or "").strip()
    if not access_token:
        raise RuntimeError("OAuth 凭证缺少 access_token，无法获取频道信息")
    resp = requests.get(
        YOUTUBE_CHANNELS_API,
        params={"part": "snippet", "mine": "true", "maxResults": 1},
        headers={
            "Authorization": f"Bearer {access_token}",
            "Accept": "application/json",
            "Accept-Encoding": "identity",
        },
        proxies=proxy_dict or None,
        timeout=20,
    )
    if resp.status_code != 200:
        try:
            err_msg = ((resp.json() or {}).get("error") or {}).get("message") or ""
        except Exception:
            err_msg = ""
        raise RuntimeError(
            f"YouTube API 返回 HTTP {resp.status_code}: {err_msg or resp.text[:200]}"
        )
    items = (resp.json() or {}).get("items") or []
    if not items:
        raise RuntimeError("授权账号下未找到 YouTube 频道")
    item = items[0]
    snippet = item.get("snippet") or {}
    return {
        "channel_id": str(item.get("id") or "").strip(),
        "title": str(snippet.get("title") or "").strip(),
    }


def _normalize_name_for_compare(name: str) -> str:
    """频道名比对：忽略首尾空格与大小写。"""
    return str(name or "").strip().lower()


def channel_titles_match(channel_name: str, actual_title: str) -> bool:
    """所填频道名与 YouTube 真实频道标题是否一致。"""
    return _normalize_name_for_compare(channel_name) == _normalize_name_for_compare(actual_title)


def derive_channel_name_from_youtube_title(title: str) -> str:
    """把 YouTube 频道标题转换为合法的系统频道名。

    系统频道名不允许包含空白字符或斜杠；仅在标题不合法时才做规范化：
    连续空白替换为下划线、斜杠替换为连字符，并去掉首尾下划线。
    合法标题原样返回（去除首尾空格）。
    """
    raw = str(title or "").strip()
    if not raw:
        return ""
    if not any(ch.isspace() for ch in raw) and "/" not in raw:
        return raw
    sanitized = re.sub(r"\s+", "_", raw).replace("/", "-").strip("_")
    return sanitized


def _resolve_existing_channel_identity(channel_name: str) -> Optional[str]:
    """返回已有频道绑定的 YouTube 频道 ID。

    返回值含义：
      - 非空字符串：已确认的 YouTube 频道 ID（已缓存，或读取其凭证后查询并回填）
      - ""：该频道尚未授权（没有凭证），无法确认
      - None：有凭证但查询失败（网络/刷新失败等），无法确认
    """
    row = fetch_one(
        sql.SQL("SELECT youtube_channel_id FROM public.channels WHERE channel_name = %s"),
        (channel_name,),
    )
    if not row:
        return ""
    cached = str(row.get("youtube_channel_id") or "").strip()
    if cached:
        return cached
    cred_row = fetch_one(
        sql.SQL("SELECT token_json FROM public.youtube_credentials WHERE channel_name = %s"),
        (channel_name,),
    )
    if not cred_row or not cred_row.get("token_json"):
        return ""
    token_info = cred_row["token_json"]
    if isinstance(token_info, str):
        token_info = json.loads(token_info)
    proxy_dict = _get_proxy_dict(channel_name)
    try:
        from google.oauth2.credentials import Credentials
        from google.auth.transport.requests import Request as GoogleAuthRequest

        credentials = Credentials.from_authorized_user_info(
            token_info, scopes=[app_settings.youtube_scopes],
        )
        if credentials.expired and credentials.refresh_token:
            session = requests.Session()
            if proxy_dict:
                session.proxies = proxy_dict
            credentials.refresh(GoogleAuthRequest(session=session))
            _upsert_youtube_credentials(channel_name, json.loads(credentials.to_json()))
        identity = _fetch_youtube_channel_identity(
            {"token": credentials.token}, proxy_dict,
        )
    except Exception as exc:  # noqa: BLE001 - 查询失败需与「未授权」区分
        logger.warning("读取已有频道 %s 的 YouTube 频道信息失败: %s", channel_name, exc)
        return None
    yt_id = identity.get("channel_id") or ""
    if yt_id:
        _save_youtube_channel_id(channel_name, yt_id)
    return yt_id


def _verify_channel_name_against_youtube(
    channel_name: str, token_dict: dict, proxy_dict: Optional[dict],
) -> dict:
    """频道模式授权完成后的频道名校验。

    返回可直接合并进授权结果的字典；获取 YouTube 信息失败时返回空字典（不阻塞授权）。
    - verified=True：所填频道名与真实频道标题一致
    - name_mismatch=True：不一致，附 actual_title / suggested_name / conflict_channel
    """
    try:
        identity = _fetch_youtube_channel_identity(token_dict, proxy_dict)
    except Exception as exc:  # noqa: BLE001 - 校验失败不影响授权成功
        logger.warning("授权后获取 YouTube 频道名失败（channel=%s）: %s", channel_name, exc)
        return {}

    yt_id = identity.get("channel_id") or ""
    actual_title = identity.get("title") or ""
    if yt_id:
        _save_youtube_channel_id(channel_name, yt_id)
    if not actual_title:
        return {}
    if channel_titles_match(channel_name, actual_title):
        return {"verified": True, "actual_title": actual_title}

    result: dict = {
        "verified": False,
        "name_mismatch": True,
        "actual_title": actual_title,
        "suggested_name": "",
        "conflict_channel": "",
    }
    derived = derive_channel_name_from_youtube_title(actual_title)
    try:
        derived = validate_channel_name(derived)
    except ValueError:
        derived = ""
    conflict = ""
    if derived and _normalize_name_for_compare(derived) != _normalize_name_for_compare(channel_name):
        conflict = find_channel_name_conflict(derived, exclude_channel=channel_name) or ""
    if yt_id:
        # 同一 YouTube 账号已作为其他频道存在（重复添加）优先提示
        row = fetch_one(
            sql.SQL("""
                SELECT channel_name FROM public.channels
                WHERE youtube_channel_id = %s AND channel_name <> %s
                ORDER BY created_at LIMIT 1
            """),
            (yt_id, channel_name),
        )
        if row:
            conflict = row["channel_name"]
    if derived and not conflict:
        result["suggested_name"] = derived
    result["conflict_channel"] = conflict
    return result


def start_oauth(channel_name: str) -> dict:
    """发起 OAuth 授权（频道已存在的 channel 模式），返回授权 URL。"""
    client_secret = get_oauth_client_secret(channel_name)
    if not client_secret:
        raise ValueError(f"频道 {channel_name} 未上传 OAuth client_secret.json")

    state = secrets.token_urlsafe(32)
    # 先生成授权 URL（校验 client_secret 格式），成功后再写入 state，避免留下无效会话
    auth_url, redirect_uri = _build_authorization_url(client_secret, state)

    # 存入数据库 oauth_states 表
    execute(
        sql.SQL("INSERT INTO public.oauth_states (state, channel_name) VALUES (%s, %s)"),
        (state, channel_name),
    )

    # 顺手清理过期 state
    _cleanup_expired_states()

    return {"auth_url": auth_url, "state": state, "redirect_uri": redirect_uri}


def start_pending_oauth(payload: dict) -> dict:
    """发起「不填频道名、授权后自动获取频道名创建」的预授权流程。

    payload 字段：oauth_client_secret（可选，若复用来源频道可留空）、
    reuse_from_channel、proxy、display_name、description、group_name、force。

    发起前就按新建频道的规则检查显示名 / 描述 / 代理是否重复（与 create_channel 一致），
    重复时抛出 DuplicateChannelError（携带 duplicates 明细），由前端走「复用配置 / 仍然创建」；
    force=True 表示用户已确认仍然创建。
    """
    data = dict(payload or {})
    secret = data.get("oauth_client_secret")
    reuse_from = str(data.get("reuse_from_channel") or "").strip()
    if not secret and reuse_from:
        src = get_channel(reuse_from)
        if not src:
            raise ValueError(f"要复用的来源频道「{reuse_from}」不存在")
        secret = src.get("oauth_client_secret") or get_oauth_client_secret(reuse_from)
    if not secret or not isinstance(secret, dict):
        raise ValueError(
            "未填写频道名时需要提供 OAuth client_secret.json："
            "请上传 client_secret 文件，或选择复用已有频道配置以沿用其 client_secret"
        )

    data["oauth_client_secret"] = secret
    data["reuse_from_channel"] = reuse_from
    data["proxy"] = validate_proxy_url(str(data.get("proxy") or ""))
    data["display_name"] = str(data.get("display_name") or "").strip()
    data["description"] = str(data.get("description") or "").strip()
    data["group_name"] = str(data.get("group_name") or "").strip()
    force = bool(data.get("force"))
    data["force"] = force

    # 授权码只能使用一次：在发起授权前先做重复配置校验，重复时让用户先选择复用配置或确认仍然创建
    duplicates = find_new_channel_duplicates(
        display_name=data["display_name"],
        description=data["description"],
        proxy=data["proxy"],
        reuse_from_channel=reuse_from,
    )
    if not force and has_duplicate_channels(duplicates):
        raise DuplicateChannelError(format_duplicate_message(duplicates), duplicates)

    state = secrets.token_urlsafe(32)
    # 先生成授权 URL（校验 client_secret 格式），成功后再写入 state，避免留下无效会话
    auth_url, redirect_uri = _build_authorization_url(secret, state)
    execute(
        sql.SQL(
            "INSERT INTO public.oauth_states (state, channel_name, mode, payload) "
            "VALUES (%s, %s, 'pending', %s)"
        ),
        (state, "", Jsonb(data)),
    )
    _cleanup_expired_states()
    return {"auth_url": auth_url, "state": state, "redirect_uri": redirect_uri}


def _complete_pending_oauth(code: str, payload: dict, state: str = "") -> dict:
    """完成 pending 模式的授权：换取 token → 获取真实频道名 → 去重 → 创建频道/更新已有频道。

    state 非空时：换取 token 后先把 token 写回 oauth_states.payload，成功后删除该 state；
    若后续步骤（如创建频道）失败，state 仍保留，用户可用同一回调 URL 重试而无需重新授权。
    """
    payload = payload or {}
    client_secret = payload.get("oauth_client_secret")
    if not client_secret or not isinstance(client_secret, dict):
        raise ValueError("预授权数据缺少 OAuth client_secret.json，请重新发起授权")

    proxy = str(payload.get("proxy") or "").strip()
    proxy_dict = _proxy_dict_from_url(proxy)

    token_dict = payload.get("token") if isinstance(payload.get("token"), dict) else None
    if not token_dict:
        from google_auth_oauthlib.flow import Flow

        redirect_uri = f"{app_settings.base_url}/api/oauth/callback"
        flow = Flow.from_client_config(
            client_secret,
            scopes=[app_settings.youtube_scopes],
            redirect_uri=redirect_uri,
        )
        if proxy_dict:
            flow.oauth2session.proxies = proxy_dict
        _exchange_code_for_token(flow, code)
        token_dict = json.loads(flow.credentials.to_json())
        if state:
            # 授权码是一次性的：先把 token 存回预授权会话，后续步骤失败时重试无需再次换取
            payload["token"] = token_dict
            try:
                _save_pending_state_payload(state, payload)
            except Exception as exc:  # noqa: BLE001 - 缓存失败不影响本次授权
                logger.warning("保存预授权 token 失败（state=%s）: %s", state[:8], exc)

    def _done(result: dict) -> dict:
        _delete_oauth_state(state)
        return result

    identity = _fetch_youtube_channel_identity(token_dict, proxy_dict)
    actual_title = identity.get("title") or ""
    yt_channel_id = identity.get("channel_id") or ""
    if not actual_title:
        raise ValueError("授权成功，但未能从 YouTube 获取到频道名称，请重试授权")

    channel_name = validate_channel_name(derive_channel_name_from_youtube_title(actual_title))
    title_was_normalized = channel_name != actual_title.strip()

    # 1) 按 YouTube 频道 ID 查重：同一个 YouTube 账号已存在某个频道（频道名可能不同）
    existing_name = ""
    if yt_channel_id:
        row = fetch_one(
            sql.SQL("""
                SELECT channel_name FROM public.channels
                WHERE youtube_channel_id = %s ORDER BY created_at LIMIT 1
            """),
            (yt_channel_id,),
        )
        if row:
            existing_name = row["channel_name"]

    # 2) 按频道名查重：同名频道是否就是同一个 YouTube 频道
    same_name = find_channel_name_conflict(channel_name)
    if not existing_name and same_name:
        existing_yt_id = _resolve_existing_channel_identity(same_name)
        if existing_yt_id is None:
            raise ValueError(
                f"授权账号的 YouTube 频道「{actual_title}」与已有频道「{same_name}」同名，"
                "但无法确认该已有频道绑定的 YouTube 账号（读取其频道信息失败），"
                "为避免重复添加已中止；请稍后重试，或前往该频道详情页手动发起授权"
            )
        if not existing_yt_id or not yt_channel_id or existing_yt_id == yt_channel_id:
            # 已有频道未授权，或确认是同一个 YouTube 频道 → 视为重复添加，不新建
            existing_name = same_name
        else:
            raise ValueError(
                f"授权账号的 YouTube 频道「{actual_title}」与已有频道「{same_name}」重名，"
                "但该已有频道绑定的是另一个 YouTube 频道，无法重复创建；"
                "请到已有频道详情页查看，或换一个频道名手动创建"
            )

    # 3) 已存在同一个 YouTube 频道：不重复创建，直接更新其授权凭证
    if existing_name:
        _upsert_youtube_credentials(existing_name, token_dict)
        if yt_channel_id:
            _save_youtube_channel_id(existing_name, yt_channel_id)
        update_oauth_status(existing_name, "authorized")
        return _done({
            "channel_name": existing_name,
            "created": False,
            "verified": True,
            "actual_title": actual_title,
            "note": (
                f"YouTube 账号对应的频道已存在（系统频道名「{existing_name}」），"
                "本次未重复创建，已直接更新该频道的授权凭证。"
            ),
        })

    # 4) 新建频道（force 已在发起预授权时由重复配置弹窗确认）
    display_name = str(payload.get("display_name") or "").strip()
    if not display_name and title_was_normalized:
        # 标题含空格/斜杠被规范化时，显示名保留 YouTube 原始标题
        display_name = actual_title
    try:
        create_channel(
            channel_name,
            display_name=display_name,
            description=str(payload.get("description") or "").strip(),
            oauth_client_secret=client_secret,
            proxy=proxy,
            group_name=str(payload.get("group_name") or "").strip(),
            reuse_from_channel=str(payload.get("reuse_from_channel") or "").strip(),
            force=bool(payload.get("force")),
        )
    except DuplicateChannelError as exc:
        raise ValueError(
            f"已从 YouTube 获取频道名「{channel_name}」，但创建频道时检测到配置重复：{exc}"
        ) from exc

    _upsert_youtube_credentials(channel_name, token_dict)
    if yt_channel_id:
        _save_youtube_channel_id(channel_name, yt_channel_id)
    update_oauth_status(channel_name, "authorized")

    # 与 POST /api/channels 一致：新增频道后自动创建定时任务（失败不影响创建）
    try:
        from . import scheduler_service

        scheduler_service.create_auto_task_for_channel(channel_name)
    except Exception as exc:  # noqa: BLE001
        logger.warning("频道 %s 自动创建定时任务失败: %s", channel_name, exc)

    note = f"已通过 YouTube 授权获取真实频道名「{actual_title}」并自动创建频道。"
    if title_was_normalized:
        note += f"（原标题含空格或斜杠，系统频道名规范化为「{channel_name}」，显示名保留原始标题）"
    return _done({
        "channel_name": channel_name,
        "created": True,
        "verified": True,
        "actual_title": actual_title,
        "note": note,
    })


def handle_oauth_callback(code: str, state: str) -> dict:
    """处理 OAuth 回调，返回授权结果字典（channel_name / created / verified / name_mismatch 等）。"""
    # 从数据库查找 state（兼容 mode/payload 列）
    row = fetch_one(
        sql.SQL(
            "SELECT channel_name, mode, payload FROM public.oauth_states WHERE state = %s"
        ),
        (state,),
    )
    if not row:
        raise ValueError("无效或过期的 state，请重新发起授权")

    mode = row.get("mode") or "channel"
    if mode == "pending":
        payload = row.get("payload")
        if isinstance(payload, str):
            payload = json.loads(payload)
        # state 由 _complete_pending_oauth 在成功后删除（失败时保留以便重试）
        return _complete_pending_oauth(code, payload or {}, state=state)

    # 删除已使用的 state（channel 模式）
    execute(
        sql.SQL("DELETE FROM public.oauth_states WHERE state = %s"),
        (state,),
    )

    channel_name = row["channel_name"]
    client_secret = get_oauth_client_secret(channel_name)
    if not client_secret:
        raise ValueError(f"频道 {channel_name} 的 client_secret 已丢失")

    from google_auth_oauthlib.flow import Flow

    redirect_uri = f"{app_settings.base_url}/api/oauth/callback"
    flow = Flow.from_client_config(
        client_secret,
        scopes=[app_settings.youtube_scopes],
        state=state,
        redirect_uri=redirect_uri,
    )
    proxy_dict = _get_proxy_dict(channel_name)
    if proxy_dict:
        flow.oauth2session.proxies = proxy_dict
    _exchange_code_for_token(flow, code)
    creds = flow.credentials
    token_dict = json.loads(creds.to_json())

    # 写入 youtube_credentials
    _upsert_youtube_credentials(channel_name, token_dict)

    # 更新频道状态
    update_oauth_status(channel_name, "authorized")

    # 授权后校验频道名：获取 YouTube 真实频道标题，与所填频道名比对
    verification = _verify_channel_name_against_youtube(channel_name, token_dict, proxy_dict)
    return {"channel_name": channel_name, "created": False, **verification}


def _parse_code_from_callback_url(callback_url: str) -> str:
    parsed = urlparse(callback_url or "")
    code = parse_qs(parsed.query).get("code", [None])
    code = code[0] if code else None
    if not code:
        raise ValueError("回调 URL 中未解析到 code 参数")
    return code


def handle_manual_oauth(channel_name: str, callback_url: str) -> dict:
    """手动粘贴回调 URL 模式（channel 模式）。"""
    code = _parse_code_from_callback_url(callback_url)

    # 手动模式下不验证 state，直接用频道名
    client_secret = get_oauth_client_secret(channel_name)
    if not client_secret:
        raise ValueError(f"频道 {channel_name} 未上传 OAuth client_secret.json")

    from google_auth_oauthlib.flow import Flow

    # 手动模式下使用与自动回调相同的 redirect_uri
    redirect_uri = f"{app_settings.base_url}/api/oauth/callback"
    flow = Flow.from_client_config(
        client_secret,
        scopes=[app_settings.youtube_scopes],
        redirect_uri=redirect_uri,
    )
    proxy_dict = _get_proxy_dict(channel_name)
    if proxy_dict:
        flow.oauth2session.proxies = proxy_dict
    _exchange_code_for_token(flow, code)
    creds = flow.credentials
    token_dict = json.loads(creds.to_json())

    _upsert_youtube_credentials(channel_name, token_dict)
    update_oauth_status(channel_name, "authorized")

    verification = _verify_channel_name_against_youtube(channel_name, token_dict, proxy_dict)
    return {
        "channel_name": channel_name,
        "created": False,
        "status": "authorized",
        "message": "授权成功",
        **verification,
    }


def handle_pending_manual_oauth(state: str, callback_url: str) -> dict:
    """手动粘贴回调 URL 模式（pending 模式：不填频道名，授权后自动获取频道名创建）。"""
    code = _parse_code_from_callback_url(callback_url)
    row = fetch_one(
        sql.SQL("SELECT mode, payload FROM public.oauth_states WHERE state = %s"),
        (state,),
    )
    if not row:
        raise ValueError("无效或已过期的授权会话，请重新发起授权")
    if (row.get("mode") or "channel") != "pending":
        raise ValueError("该授权会话不是「自动获取频道名」模式，请在频道详情页提交回调 URL")
    payload = row.get("payload")
    if isinstance(payload, str):
        payload = json.loads(payload)
    # state 由 _complete_pending_oauth 在成功后删除（失败时保留以便重试）
    return _complete_pending_oauth(code, payload or {}, state=state)


def revoke_oauth(channel_name: str) -> bool:
    """撤销频道 OAuth 授权（删除凭证）。"""
    execute(
        sql.SQL("DELETE FROM public.youtube_credentials WHERE channel_name = %s"),
        (channel_name,),
    )
    update_oauth_status(channel_name, "revoked")
    return True


def refresh_oauth_token(channel_name: str) -> dict:
    """手动刷新 YouTube Token。"""
    from google.oauth2.credentials import Credentials
    from google.auth.transport.requests import Request as GoogleAuthRequest

    row = fetch_one(
        sql.SQL("SELECT token_json FROM public.youtube_credentials WHERE channel_name = %s"),
        (channel_name,),
    )
    if not row:
        raise ValueError(f"频道 {channel_name} 没有存储的授权凭证")

    token_info = row["token_json"]
    if isinstance(token_info, str):
        token_info = json.loads(token_info)

    credentials = Credentials.from_authorized_user_info(
        token_info,
        scopes=[app_settings.youtube_scopes],
    )

    if not credentials.expired and credentials.refresh_token:
        return {"channel_name": channel_name, "status": "valid", "message": "Token 未过期，无需刷新"}

    if not credentials.refresh_token:
        raise ValueError("缺少 refresh_token，无法自动刷新，请重新授权")

    proxy_dict = _get_proxy_dict(channel_name)
    session = requests.Session()
    if proxy_dict:
        session.proxies = proxy_dict
    credentials.refresh(GoogleAuthRequest(session=session))
    refreshed_token = json.loads(credentials.to_json())

    _upsert_youtube_credentials(channel_name, refreshed_token)

    update_oauth_status(channel_name, "authorized")
    return {"channel_name": channel_name, "status": "refreshed", "message": "Token 已刷新并更新"}
