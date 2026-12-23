"""频道相关 Pydantic 模型。"""

from __future__ import annotations

from datetime import datetime
from typing import Optional
from pydantic import BaseModel, Field, ConfigDict


class ChannelBase(BaseModel):
    channel_name: str = Field(..., description="频道名（唯一标识）")
    display_name: Optional[str] = None
    description: Optional[str] = None
    proxy: Optional[str] = Field(None, description="频道专用代理地址（如 socks5://127.0.0.1:1080），留空则直连")


class ChannelCreate(ChannelBase):
    oauth_client_secret: Optional[dict] = Field(None, description="Google Cloud OAuth client_secret.json 内容")
    group_name: Optional[str] = Field("", description="频道分组名称")
    force: bool = Field(False, description="用户已确认：允许显示名/描述/代理与其他频道重复使用")
    reuse_from_channel: Optional[str] = Field(None, description="复用该已有频道的配置（不含频道名：OAuth client_secret + 运行配置）")


class ChannelUpdate(BaseModel):
    channel_name: Optional[str] = Field(None, description="新的频道名（唯一标识）；与当前不同时执行频道重命名")
    display_name: Optional[str] = None
    description: Optional[str] = None
    proxy: Optional[str] = None
    is_active: Optional[bool] = None
    group_name: Optional[str] = None
    force: bool = Field(False, description="用户已确认：允许代理与其他频道重复使用")


class ChannelResponse(ChannelBase):
    model_config = ConfigDict(from_attributes=True)

    channel_id: str
    is_active: bool
    oauth_status: str
    last_auth_at: Optional[datetime] = None
    created_at: datetime
    updated_at: datetime
    has_credentials: bool = False
    config_version: int = 1


class ChannelConfigResponse(BaseModel):
    channel_name: str
    config: dict
    config_version: int


class ChannelWithStats(ChannelResponse):
    """频道信息 + 统计数据。"""
    total_videos: int = 0
    total_books: int = 0
    last_run_at: Optional[datetime] = None
    last_run_status: Optional[str] = None
