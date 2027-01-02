"""频道管理 API。"""

from __future__ import annotations

import base64
import json
import logging
import time
from datetime import datetime
import requests as _requests
from fastapi import APIRouter, HTTPException, Query, Request
from fastapi.responses import JSONResponse, Response
from pydantic import BaseModel

from ..models.channel import ChannelCreate, ChannelUpdate
from ..services import channel_service, scheduler_service

router = APIRouter(prefix="/api/channels", tags=["频道管理"])
logger = logging.getLogger(__name__)


class ProxyTestBody(BaseModel):
    proxy: str


class BatchChannelNamesRequest(BaseModel):
    channel_names: list[str]


class BatchSetActiveRequest(BaseModel):
    channel_names: list[str]
    is_active: bool


class BatchSetGroupRequest(BaseModel):
    channel_names: list[str]
    group_name: str = ""


@router.get("")
def list_channels(q: str = Query(None, description="按频道名/显示名/分组/描述/代理地址模糊搜索")):
    """获取所有频道列表（可选关键词搜索）。"""
    channels = channel_service.list_channels(keyword=q)
    return {"channels": channels, "total": len(channels)}


@router.get("/defaults")
def get_new_channel_defaults():
    """获取新增频道默认配置。"""
    defaults = channel_service.get_new_channel_defaults()
    return {"defaults": defaults}


@router.put("/defaults")
def save_new_channel_defaults(body: dict):
    """保存新增频道默认配置。"""
    result = channel_service.save_new_channel_defaults(body)
    return {"message": "默认配置已保存", **result}


@router.get("/auto-task-config")
def get_auto_task_config():
    """获取「新增频道自动创建定时任务」配置。"""
    return {"config": scheduler_service.get_auto_task_config()}


@router.put("/auto-task-config")
def save_auto_task_config(body: dict):
    """保存「新增频道自动创建定时任务」配置（模板任务 ID / 随机时间窗口 / 开关）。"""
    try:
        saved = scheduler_service.save_auto_task_config(body)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    return {"message": "自动任务配置已保存", "config": saved}


@router.post("/batch-set-active")
def batch_set_channels_active(body: BatchSetActiveRequest):
    """批量启用/停用频道。"""
    if not body.channel_names:
        raise HTTPException(status_code=400, detail="请先选择至少一个频道")
    try:
        result = channel_service.batch_set_channels_active(body.channel_names, body.is_active)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    return {"ok": True, "message": f"已{'启用' if body.is_active else '停用'} {result['updated']} 个频道", **result}


@router.post("/batch-set-group")
def batch_set_channels_group(body: BatchSetGroupRequest):
    """批量修改频道分组（留空 = 清除分组）。"""
    if not body.channel_names:
        raise HTTPException(status_code=400, detail="请先选择至少一个频道")
    try:
        result = channel_service.batch_set_channels_group(body.channel_names, body.group_name)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    return {"ok": True, **result}


@router.post("/batch-delete")
def batch_delete_channels(body: BatchChannelNamesRequest):
    """批量删除频道（级联清理凭证、配置、断点状态并取消运行中任务）。"""
    if not body.channel_names:
        raise HTTPException(status_code=400, detail="请先选择至少一个频道")
    try:
        result = channel_service.batch_delete_channels(body.channel_names)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    return {"ok": True, **result}


@router.get("/export")
def export_channels(format: str = Query("zip", description="备份格式：zip（含每个频道独立授权文件）或 json")):
    """一键导出全部频道（含运行配置 / OAuth client_secret / 凭证 / 运行时设置）。

    默认返回 ZIP：channels.json + 每个频道独立的 client_secret.json / token.json / config.json 等文件；
    format=json 返回旧版单个 JSON 文件（内容与 channels.json 一致）。
    """
    payload = channel_service.export_all_channels()
    if str(format).lower() == "json":
        return JSONResponse(payload)
    data = channel_service.build_channels_backup_zip(payload)
    stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    return Response(
        content=data,
        media_type="application/zip",
        headers={
            "Content-Disposition": f'attachment; filename="channels_backup_{stamp}.zip"',
            "X-Channel-Count": str(payload.get("count", len(payload.get("channels") or []))),
        },
    )


@router.post("/import")
async def import_channels(request: Request):
    """一键导入恢复频道（支持 ZIP 备份包与 JSON 备份）。

    按频道名去重：已存在或文件内重复的频道自动跳过，不覆盖现有频道。
    请求体可为：ZIP 二进制（Content-Type: application/zip）、JSON 备份对象，
    或 {"zip_base64": "..."}（前端上传 ZIP 时使用）。
    """
    raw = await request.body()
    if not raw:
        raise HTTPException(status_code=400, detail="导入内容为空")
    try:
        if raw[:4] == b"PK\x03\x04":
            result = channel_service.import_channels_zip(raw)
        else:
            try:
                body = json.loads(raw.decode("utf-8-sig"))
            except (UnicodeDecodeError, json.JSONDecodeError):
                raise HTTPException(status_code=400, detail="文件不是合法的 JSON 或 ZIP 备份包")
            if isinstance(body, dict) and body.get("zip_base64"):
                try:
                    zip_bytes = base64.b64decode(str(body["zip_base64"]))
                except Exception:
                    raise HTTPException(status_code=400, detail="zip_base64 不是合法的 Base64 编码")
                result = channel_service.import_channels_zip(zip_bytes)
            else:
                result = channel_service.import_channels(body)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    return {"ok": True, **result}


@router.get("/{channel_name}")
def get_channel(channel_name: str):
    """获取单个频道详情。"""
    channel = channel_service.get_channel(channel_name)
    if not channel:
        raise HTTPException(status_code=404, detail="频道不存在")
    return channel


@router.post("")
def create_channel(body: ChannelCreate):
    """新增频道（频道名唯一：不区分大小写、忽略首尾空格；已存在时返回 409 提示换一个）。"""
    try:
        channel_name = channel_service.validate_channel_name(body.channel_name)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    conflict = channel_service.find_channel_name_conflict(channel_name)
    if conflict:
        raise HTTPException(status_code=409, detail=channel_service.channel_name_taken_message(conflict))
    try:
        channel = channel_service.create_channel(
            channel_name, body.display_name or "",
            body.description or "", body.oauth_client_secret, body.proxy or "",
            body.group_name or "", force=body.force,
            reuse_from_channel=body.reuse_from_channel or "",
        )
    except channel_service.DuplicateChannelError as e:
        raise HTTPException(status_code=409, detail={
            "message": str(e), "duplicates": e.duplicates,
        })
    except ValueError as e:
        # 含并发创建同名频道时服务层/数据库唯一索引兜底抛出的重复提示
        raise HTTPException(status_code=409, detail=str(e))
    # 新增频道后自动创建定时任务（模板 #18，每天 01:00–23:00 随机时间点）；失败不影响频道创建
    auto_task = None
    try:
        auto_task = scheduler_service.create_auto_task_for_channel(channel_name)
    except Exception as e:
        logger.warning("频道 %s 创建后自动创建定时任务失败: %s", channel_name, e)
    return {"message": "频道创建成功", "channel": channel, "auto_scheduled_task": auto_task}


@router.put("/{channel_name}")
def update_channel(channel_name: str, body: ChannelUpdate):
    """更新频道信息（支持修改频道名 / 显示名 / 描述 / 代理 / 分组 / 启停）。"""
    new_name = None
    if body.channel_name is not None:
        try:
            new_name = channel_service.validate_channel_name(body.channel_name)
        except ValueError as e:
            raise HTTPException(status_code=400, detail=str(e))
        if new_name != channel_name:
            conflict = channel_service.find_channel_name_conflict(new_name, exclude_channel=channel_name)
            if conflict:
                raise HTTPException(status_code=409, detail=channel_service.channel_name_taken_message(conflict))
    try:
        count = channel_service.update_channel(
            channel_name, body.display_name, body.description, body.is_active, body.proxy,
            body.group_name, force=body.force, new_channel_name=new_name,
        )
    except channel_service.DuplicateChannelError as e:
        raise HTTPException(status_code=409, detail={
            "message": str(e), "duplicates": e.duplicates,
        })
    except ValueError as e:
        raise HTTPException(status_code=409, detail=str(e))
    if count == 0:
        raise HTTPException(status_code=404, detail="频道不存在")
    renamed = bool(new_name and new_name != channel_name)
    return {
        "message": "更新成功",
        "channel_name": new_name or channel_name,
        "renamed": renamed,
    }


@router.delete("/{channel_name}")
def delete_channel(channel_name: str):
    """删除频道（级联清理）。"""
    success = channel_service.delete_channel(channel_name)
    if not success:
        raise HTTPException(status_code=404, detail="频道不存在")
    return {"message": "频道已删除"}


@router.get("/{channel_name}/config")
def get_channel_config(channel_name: str):
    """获取频道运行配置。"""
    config = channel_service.get_channel_config(channel_name)
    if not config:
        raise HTTPException(status_code=404, detail="频道配置不存在")
    return config


@router.put("/{channel_name}/config")
def save_channel_config(channel_name: str, body: dict):
    """保存频道运行配置。"""
    if not channel_service.get_channel(channel_name):
        raise HTTPException(status_code=404, detail="频道不存在")
    result = channel_service.save_channel_config(channel_name, body)
    return {"message": "配置已保存", **result}


@router.get("/{channel_name}/oauth-status")
def get_oauth_status(channel_name: str):
    """获取频道 OAuth 状态。"""
    return channel_service.get_channel_oauth_status(channel_name)


@router.post("/test-proxy")
def test_proxy(body: ProxyTestBody):
    """测试代理连通性：通过代理请求 YouTube，返回延迟和状态。"""
    proxy = (body.proxy or "").strip()
    if not proxy:
        raise HTTPException(status_code=400, detail="代理地址不能为空")

    proxies = {"http": proxy, "https": proxy}
    start = time.time()
    try:
        resp = _requests.get("https://www.youtube.com", proxies=proxies, timeout=15)
        latency_ms = int((time.time() - start) * 1000)
        if resp.status_code == 200:
            return {"ok": True, "latency_ms": latency_ms, "status_code": resp.status_code,
                    "message": f"代理连通成功，延迟 {latency_ms}ms"}
        return {"ok": False, "latency_ms": latency_ms, "status_code": resp.status_code,
                "message": f"YouTube 返回 HTTP {resp.status_code}"}
    except _requests.exceptions.ConnectTimeout:
        return {"ok": False, "message": "连接超时（15s），代理不可用或地址错误"}
    except _requests.exceptions.ProxyError as e:
        return {"ok": False, "message": f"代理连接失败: {e}"}
    except _requests.exceptions.ReadTimeout:
        return {"ok": False, "message": "代理已连接但读取超时，带宽可能过小"}
    except Exception as e:
        return {"ok": False, "message": f"测试失败: {e}"}
