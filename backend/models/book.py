"""书籍相关 Pydantic 模型。"""

from __future__ import annotations

from datetime import datetime
from typing import Optional
from pydantic import BaseModel, Field, ConfigDict


class BookResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    book_id: str
    book_name: Optional[str] = None
    author: Optional[str] = None
    category: Optional[str] = None
    total_chapters: Optional[int] = None
    tags: list[str] = Field(default_factory=list)
    status: str = ""
    book_status: Optional[str] = "pending"
    note: Optional[str] = None
    created_at: Optional[datetime] = None
    updated_at: Optional[datetime] = None
    deleted_at: Optional[datetime] = None


class BookCreate(BaseModel):
    book_id: str
    book_name: str
    author: Optional[str] = None
    category: Optional[str] = None
    total_chapters: Optional[int] = None
    book_data: Optional[dict] = None
    tags: list[str] = Field(default_factory=list)
    note: Optional[str] = None


class BookUpdate(BaseModel):
    book_name: Optional[str] = None
    author: Optional[str] = None
    category: Optional[str] = None
    total_chapters: Optional[int] = Field(None, ge=0)
    book_data: Optional[dict] = None
    tags: Optional[list[str]] = None
    note: Optional[str] = None


class BookTagsUpdate(BaseModel):
    tags: list[str]


class BookBatchDelete(BaseModel):
    """批量删除书籍（移入回收站）。"""

    book_ids: list[str] = Field(default_factory=list)


class BookCategoryDelete(BaseModel):
    """一键删除某个分类下的全部书籍（移入回收站）。"""

    category: str = ""
