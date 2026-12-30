"""YouTube OAuth API。"""

from __future__ import annotations

import logging
from typing import Optional
from urllib.parse import quote, urlencode

from fastapi import APIRouter, HTTPException, Query
from fastapi.responses import RedirectResponse
from pydantic import BaseModel

from ..services import oauth_service
from ..services.channel_service import DuplicateChannelError

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/oauth", tags=["OAuth 认证"])


class StartOAuthBody(BaseModel):
    channel_name: str


class PendingOAuthBody(BaseModel):
    """不填频道名、授权后自动获取频道名创建频道的预授权参数。"""
    oauth_client_secret: Optional[dict] = None
    reuse_from_channel: Optional[str] = None
    proxy: Optional[str] = ""
    display_name: Optional[str] = ""
    description: Optional[str] = ""
    group_name: Optional[str] = ""
    force: bool = False


class ManualCallbackBody(BaseModel):
    channel_name: Optional[str] = None
    callback_url: str
    state: Optional[str] = None


def _result_redirect_url(result: dict) -> str:
    """把授权结果字典转为 /oauth/success 结果页 URL（携带校验/重复提示参数）。"""
    result = result or {}
    q: dict[str, str] = {"channel": str(result.get("channel_name") or "")}
    if result.get("created"):
        q["created"] = "1"
    if result.get("verified") is True:
        q["verified"] = "1"
    if result.get("name_mismatch"):
        q["name_mismatch"] = "1"
    for key in ("actual_title", "suggested_name", "conflict_channel", "note"):
        val = result.get(key)
        if val:
            q[key] = str(val)
    return "/oauth/success?" + urlencode(q)


@router.post("/start")
def start_oauth(body: StartOAuthBody):
    """发起 OAuth 授权（频道已存在），返回授权 URL。"""
    try:
        return oauth_service.start_oauth(body.channel_name)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    except Exception as e:
        logger.exception("发起 OAuth 授权失败（channel=%s）", body.channel_name)
        raise HTTPException(status_code=500, detail=f"OAuth 发起失败: {e}")


@router.post("/start-pending")
def start_pending_oauth(body: PendingOAuthBody):
    """发起预授权（不填频道名，授权成功后自动获取真实频道名并创建频道）。

    显示名 / 描述 / 代理与其他频道重复且未确认 force 时返回 409（detail 含 duplicates 明细），
    前端据此弹出「复用配置 / 仍然创建」窗口 —— 在发起授权前完成确认，避免授权码被消费后才报错。
    """
    try:
        return oauth_service.start_pending_oauth(body.model_dump())
    except DuplicateChannelError as e:
        raise HTTPException(status_code=409, detail={
            "message": str(e), "duplicates": e.duplicates,
        })
    except ValueError as e:
        logger.warning("发起预授权失败: %s", e)
        raise HTTPException(status_code=400, detail=str(e))
    except Exception as e:
        logger.exception("发起预授权失败")
        raise HTTPException(status_code=500, detail=f"OAuth 发起失败: {e}")


@router.get("/callback")
def oauth_callback(code: str = Query(...), state: str = Query(...)):
    """OAuth 回调端点：自动回调，处理后重定向到结果页。"""
    try:
        result = oauth_service.handle_oauth_callback(code, state)
        return RedirectResponse(url=_result_redirect_url(result), status_code=302)
    except ValueError as e:
        logger.warning("OAuth 自动回调失败（state=%s）: %s", (state or "")[:8], e)
        return RedirectResponse(
            url=f"/oauth/error?message={quote(str(e))}",
            status_code=302,
        )
    except Exception as e:
        logger.exception("OAuth 自动回调异常（state=%s）", (state or "")[:8])
        return RedirectResponse(
            url=f"/oauth/error?message={quote(str(e))}",
            status_code=302,
        )


@router.post("/manual-callback")
def manual_callback(body: ManualCallbackBody):
    """手动粘贴回调 URL。

    - 传 state：自动获取频道名模式（pending）的授权会话
    - 传 channel_name：频道已存在的普通模式
    """
    try:
        if body.state:
            logger.info("OAuth 手动回调（pending 模式，state=%s）", body.state[:8])
            result = oauth_service.handle_pending_manual_oauth(body.state, body.callback_url)
        elif body.channel_name:
            logger.info("OAuth 手动回调（频道 %s）", body.channel_name)
            result = oauth_service.handle_manual_oauth(body.channel_name, body.callback_url)
        else:
            raise ValueError("缺少 channel_name 或 state 参数")
        result = dict(result)
        result["redirect_url"] = _result_redirect_url(result)
        return result
    except ValueError as e:
        logger.warning(
            "OAuth 手动回调失败（state=%s channel=%s）: %s",
            (body.state or "")[:8], body.channel_name or "", e,
        )
        raise HTTPException(status_code=400, detail=str(e))
    except Exception as e:
        logger.exception(
            "OAuth 手动回调异常（state=%s channel=%s）",
            (body.state or "")[:8], body.channel_name or "",
        )
        raise HTTPException(status_code=500, detail=f"授权失败: {e}")


@router.post("/{channel_name}/revoke")
def revoke_oauth(channel_name: str):
    """撤销频道 OAuth 授权。"""
    try:
        oauth_service.revoke_oauth(channel_name)
        return {"message": "授权已撤销"}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@router.post("/{channel_name}/refresh")
def refresh_oauth(channel_name: str):
    """手动刷新 YouTube Token。"""
    try:
        return oauth_service.refresh_oauth_token(channel_name)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))
