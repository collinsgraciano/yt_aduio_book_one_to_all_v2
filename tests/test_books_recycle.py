"""书籍管理：在线查看 / 编辑保存 / 软删除（回收站）/ 批量删除 / 还原 测试。"""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path

import pytest
from fastapi import HTTPException

from backend.api import books as books_api
from backend.models.book import BookBatchDelete, BookCategoryDelete, BookCreate, BookUpdate


def _sql_text(query) -> str:
    return str(query)


def _row(**kw):
    base = {
        "book_id": "b1",
        "book_name": "测试书籍",
        "author": "作者",
        "category": "分类A",
        "total_chapters": 10,
        "tags": ["t1"],
        "status": "",
        "book_status": "pending",
        "note": "备注",
        "created_at": datetime(2026, 1, 1, tzinfo=timezone.utc),
        "updated_at": datetime(2026, 1, 2, tzinfo=timezone.utc),
        "deleted_at": None,
        "ch_total": 10,
        "ch_uploaded": 5,
        "ch_failed": 0,
        "ch_has_bot_uid": 2,
    }
    base.update(kw)
    return base


# ---------------------------------------------------------------------------
# 列表查询（仅正常书籍，排除回收站）
# ---------------------------------------------------------------------------

def test_list_books_excludes_deleted_and_returns_recycle_total(monkeypatch):
    captured = {"all": [], "one": []}

    def fake_fetch_one(query, params=None):
        text = _sql_text(query)
        captured["one"].append((text, params))
        if "COUNT(*) AS cnt FROM public.books b" in text:
            return {"cnt": 3}
        if "deleted_at IS NOT NULL" in text:
            return {"cnt": 2}
        return {"cnt": 0}

    def fake_fetch_all(query, params=None):
        text = _sql_text(query)
        captured["all"].append((text, params))
        return [_row()]

    monkeypatch.setattr(books_api, "fetch_one", fake_fetch_one)
    monkeypatch.setattr(books_api, "fetch_all", fake_fetch_all)

    res = books_api.list_books(page=1, page_size=20, category=None, search=None, book_status=None)

    assert res["total"] == 3
    assert res["recycle_total"] == 2
    assert len(res["books"]) == 1
    count_sql = captured["one"][0][0]
    assert "b.deleted_at IS NULL" in count_sql
    page_sql = captured["all"][0][0]
    assert "b.deleted_at IS NULL" in page_sql
    assert "ORDER BY b.created_at DESC" in page_sql
    # 分页参数在最后
    assert captured["all"][0][1][-2:] == (20, 0)


def test_list_books_filters_params(monkeypatch):
    captured = []

    def fake_fetch_one(query, params=None):
        captured.append((_sql_text(query), params))
        return {"cnt": 0}

    monkeypatch.setattr(books_api, "fetch_one", fake_fetch_one)
    monkeypatch.setattr(books_api, "fetch_all", lambda *a, **k: [])

    books_api.list_books(page=2, page_size=10, category="分类A", search="关键词", book_status="success")
    count_sql, params = captured[0]
    assert "b.deleted_at IS NULL" in count_sql
    assert "b.category = %s" in count_sql
    assert "b.book_id ILIKE %s" in count_sql
    assert "b.book_status = %s" in count_sql
    assert params == ("分类A", "%关键词%", "%关键词%", "%关键词%", "success")


def test_categories_exclude_deleted(monkeypatch):
    captured = []

    def fake_fetch_all(query, params=None):
        captured.append(_sql_text(query))
        return [{"category": "分类A", "cnt": 4}]

    monkeypatch.setattr(books_api, "fetch_all", fake_fetch_all)
    res = books_api.list_categories()
    assert res["categories"] == [{"category": "分类A", "count": 4}]
    assert "deleted_at IS NULL" in captured[0]


def test_sync_book_status_excludes_deleted(monkeypatch):
    captured = []

    def fake_fetch_one(query, params=None):
        captured.append(_sql_text(query))
        if "updated_cnt" in _sql_text(query):
            return {"updated_cnt": 1}
        return {"total_books": 5, "success_books": 4, "pending_books": 1}

    monkeypatch.setattr(books_api, "fetch_one", fake_fetch_one)
    res = books_api.sync_book_status()
    assert res["updated"] == 1
    assert "deleted_at IS NULL" in captured[0]
    assert "deleted_at IS NULL" in captured[1]


# ---------------------------------------------------------------------------
# 回收站列表
# ---------------------------------------------------------------------------

def test_list_deleted_books_only_deleted_ordered_by_deleted_at(monkeypatch):
    captured = {"all": [], "one": []}

    def fake_fetch_one(query, params=None):
        text = _sql_text(query)
        captured["one"].append((text, params))
        return {"cnt": 1}

    def fake_fetch_all(query, params=None):
        text = _sql_text(query)
        captured["all"].append((text, params))
        return [_row(deleted_at=datetime(2026, 2, 1, tzinfo=timezone.utc))]

    monkeypatch.setattr(books_api, "fetch_one", fake_fetch_one)
    monkeypatch.setattr(books_api, "fetch_all", fake_fetch_all)

    res = books_api.list_deleted_books(page=1, page_size=20, search="测")
    assert res["total"] == 1
    assert res["recycle_total"] == 1
    assert res["books"][0]["deleted_at"] is not None
    assert "b.deleted_at IS NOT NULL" in captured["one"][0][0]
    page_sql = captured["all"][0][0]
    assert "b.deleted_at IS NOT NULL" in page_sql
    assert "deleted_at DESC NULLS LAST" in page_sql
    # 搜索条件与回收站过滤同时生效
    assert captured["one"][0][1] == ("%测%", "%测%", "%测%")


# ---------------------------------------------------------------------------
# 单本查看
# ---------------------------------------------------------------------------

def test_get_book_returns_detail_and_chapter_stats(monkeypatch):
    calls = []

    def fake_fetch_one(query, params=None):
        text = _sql_text(query)
        calls.append((text, params))
        if "audiobook_chapters" in text:
            return {"total": 8, "uploaded": 6, "failed": 1, "has_bot_uid": 4}
        return _row(book_data={"chapters": [1, 2, 3]})

    monkeypatch.setattr(books_api, "fetch_one", fake_fetch_one)
    res = books_api.get_book("b1")
    assert res["book_id"] == "b1"
    assert res["chapter_stats"] == {"total": 8, "uploaded": 6, "failed": 1, "has_bot_uid": 4}
    assert res["book_data"] == {"chapters": [1, 2, 3]}


def test_get_book_not_found(monkeypatch):
    monkeypatch.setattr(books_api, "fetch_one", lambda *a, **k: None)
    with pytest.raises(HTTPException) as exc:
        books_api.get_book("missing")
    assert exc.value.status_code == 404


# ---------------------------------------------------------------------------
# 在线编辑保存
# ---------------------------------------------------------------------------

def test_update_book_rejects_blank_name(monkeypatch):
    monkeypatch.setattr(books_api, "fetch_one", lambda *a, **k: pytest.fail("不应查询数据库"))
    with pytest.raises(HTTPException) as exc:
        books_api.update_book("b1", BookUpdate(book_name="   "))
    assert exc.value.status_code == 400
    assert "书名不能为空" in exc.value.detail


def test_update_book_clears_optional_fields_and_returns_book(monkeypatch):
    captured = []

    def fake_fetch_one(query, params=None):
        captured.append((_sql_text(query), params))
        return _row(book_name="新书名", author=None, category=None, total_chapters=None,
                    tags=[], note=None)

    monkeypatch.setattr(books_api, "fetch_one", fake_fetch_one)

    body = BookUpdate(
        book_name="  新书名  ",
        author=None,
        category=None,
        total_chapters=None,
        tags=[" 标签1 ", "标签1", "", "标签2"],
        note=None,
    )
    res = books_api.update_book("b1", body)
    assert res["message"] == "保存成功"
    assert res["book"]["book_name"] == "新书名"

    sql_text, params = captured[0]
    assert "UPDATE public.books SET" in sql_text
    assert "deleted_at IS NULL" in sql_text
    assert "RETURNING *" in sql_text
    assert "book_name" in sql_text
    # 书名字段已去除首尾空格；标签去空去重；未传字段不参与更新
    assert "新书名" in params
    assert ["标签1", "标签2"] in params
    assert None in params
    assert "status" not in sql_text
    assert params[-1] == "b1"


def test_update_book_partial_only_updates_sent_fields(monkeypatch):
    captured = []

    def fake_fetch_one(query, params=None):
        captured.append((_sql_text(query), params))
        return _row(note="仅改备注")

    monkeypatch.setattr(books_api, "fetch_one", fake_fetch_one)
    books_api.update_book("b1", BookUpdate(note="仅改备注"))
    sql_text, params = captured[0]
    assert "note" in sql_text
    assert "book_name" not in sql_text
    assert "author" not in sql_text
    assert params == ("仅改备注", "b1")


def test_update_book_deleted_or_missing(monkeypatch):
    def fake_fetch_one(query, params=None):
        text = _sql_text(query)
        if "RETURNING *" in text:
            return None
        return {"deleted_at": datetime(2026, 2, 1, tzinfo=timezone.utc)}

    monkeypatch.setattr(books_api, "fetch_one", fake_fetch_one)
    with pytest.raises(HTTPException) as exc:
        books_api.update_book("b1", BookUpdate(note="x"))
    assert exc.value.status_code == 409
    assert "回收站" in exc.value.detail

    monkeypatch.setattr(books_api, "fetch_one", lambda *a, **k: None)
    with pytest.raises(HTTPException) as exc:
        books_api.update_book("missing", BookUpdate(note="x"))
    assert exc.value.status_code == 404


def test_update_book_rejects_negative_chapters():
    with pytest.raises(Exception):
        BookUpdate(total_chapters=-1)


def test_create_book_rejects_deleted_duplicate(monkeypatch):
    monkeypatch.setattr(
        books_api, "fetch_one",
        lambda query, params=None: {"book_id": "b1", "deleted_at": datetime(2026, 2, 1, tzinfo=timezone.utc)},
    )
    with pytest.raises(HTTPException) as exc:
        books_api.create_book(BookCreate(book_id="b1", book_name="书"))
    assert exc.value.status_code == 409
    assert "回收站" in exc.value.detail


def test_create_book_rejects_blank_name(monkeypatch):
    monkeypatch.setattr(books_api, "fetch_one", lambda *a, **k: pytest.fail("不应查询数据库"))
    with pytest.raises(HTTPException) as exc:
        books_api.create_book(BookCreate(book_id="b1", book_name="  "))
    assert exc.value.status_code == 400


# ---------------------------------------------------------------------------
# 软删除（单本）
# ---------------------------------------------------------------------------

def test_delete_book_is_soft_delete(monkeypatch):
    captured = []

    def fake_fetch_one(query, params=None):
        captured.append((_sql_text(query), params))
        return {"book_id": "b1", "book_name": "测试书籍", "deleted_at": datetime(2026, 2, 1, tzinfo=timezone.utc)}

    monkeypatch.setattr(books_api, "fetch_one", fake_fetch_one)
    monkeypatch.setattr(books_api, "execute", lambda *a, **k: pytest.fail("不允许物理删除"))

    res = books_api.delete_book("b1")
    assert res["ok"] is True
    assert "回收站" in res["message"]
    sql_text, params = captured[0]
    assert "UPDATE public.books SET deleted_at = now()" in sql_text
    assert "deleted_at IS NULL" in sql_text
    assert "DELETE FROM" not in sql_text.upper()
    assert params == ("b1",)


def test_delete_book_already_deleted_or_missing(monkeypatch):
    seq = iter([
        None,
        {"deleted_at": datetime(2026, 2, 1, tzinfo=timezone.utc)},
        None,
        None,
    ])
    monkeypatch.setattr(books_api, "fetch_one", lambda *a, **k: next(seq))

    with pytest.raises(HTTPException) as exc:
        books_api.delete_book("b1")
    assert exc.value.status_code == 409

    with pytest.raises(HTTPException) as exc:
        books_api.delete_book("missing")
    assert exc.value.status_code == 404


# ---------------------------------------------------------------------------
# 批量删除
# ---------------------------------------------------------------------------

def test_batch_delete_requires_selection(monkeypatch):
    monkeypatch.setattr(books_api, "fetch_all", lambda *a, **k: pytest.fail("不应查询数据库"))
    with pytest.raises(HTTPException) as exc:
        books_api.batch_delete_books(BookBatchDelete(book_ids=[]))
    assert exc.value.status_code == 400
    assert "请先选择" in exc.value.detail

    with pytest.raises(HTTPException) as exc:
        books_api.batch_delete_books(BookBatchDelete(book_ids=["  ", ""]))
    assert exc.value.status_code == 400


def test_batch_delete_soft_deletes_and_reports_skipped(monkeypatch):
    captured = []

    def fake_fetch_all(query, params=None):
        captured.append((_sql_text(query), params))
        return [{"book_id": "b1", "book_name": "书1"}, {"book_id": "b2", "book_name": "书2"}]

    monkeypatch.setattr(books_api, "fetch_all", fake_fetch_all)
    monkeypatch.setattr(books_api, "execute", lambda *a, **k: pytest.fail("不允许物理删除"))

    res = books_api.batch_delete_books(
        BookBatchDelete(book_ids=["b1", "b2", "b1", " b3 ", "b4"])
    )
    assert res["ok"] is True
    assert res["deleted"] == 2
    assert res["deleted_ids"] == ["b1", "b2"]
    assert res["skipped"] == 2
    assert res["skipped_ids"] == ["b3", "b4"]
    assert "2 本" in res["message"] and "回收站" in res["message"]
    sql_text, params = captured[0]
    assert "UPDATE public.books SET deleted_at = now()" in sql_text
    assert "deleted_at IS NULL" in sql_text
    assert "DELETE FROM" not in sql_text.upper()
    assert params == (["b1", "b2", "b3", "b4"],)


def test_batch_delete_all_skipped(monkeypatch):
    monkeypatch.setattr(books_api, "fetch_all", lambda *a, **k: [])
    res = books_api.batch_delete_books(BookBatchDelete(book_ids=["gone"]))
    assert res["deleted"] == 0
    assert res["skipped"] == 1
    assert "跳过 1 本" in res["message"]


# ---------------------------------------------------------------------------
# 回收站还原
# ---------------------------------------------------------------------------

def test_restore_book_clears_deleted_at(monkeypatch):
    captured = []

    def fake_fetch_one(query, params=None):
        captured.append((_sql_text(query), params))
        return {"book_id": "b1", "book_name": "测试书籍"}

    monkeypatch.setattr(books_api, "fetch_one", fake_fetch_one)
    res = books_api.restore_book("b1")
    assert "已还原到书籍列表" in res["message"]
    assert "测试书籍" in res["message"]
    sql_text, params = captured[0]
    assert "SET deleted_at = NULL" in sql_text
    assert "deleted_at IS NOT NULL" in sql_text
    assert "RETURNING book_id, book_name" in sql_text
    assert params == ("b1",)


def test_restore_book_errors(monkeypatch):
    seq = iter([None, {"deleted_at": None}, None, None])
    monkeypatch.setattr(books_api, "fetch_one", lambda *a, **k: next(seq))

    with pytest.raises(HTTPException) as exc:
        books_api.restore_book("b1")
    assert exc.value.status_code == 409
    assert "无需还原" in exc.value.detail

    with pytest.raises(HTTPException) as exc:
        books_api.restore_book("missing")
    assert exc.value.status_code == 404


# ---------------------------------------------------------------------------
# 回收站彻底删除与一键清空
# ---------------------------------------------------------------------------

def test_permanent_delete_only_allows_recycled_book(monkeypatch):
    captured = []

    def fake_fetch_one(query, params=None):
        captured.append((_sql_text(query), params))
        return {"book_id": "b1", "book_name": "测试书籍"}

    monkeypatch.setattr(books_api, "fetch_one", fake_fetch_one)
    res = books_api.permanently_delete_book("b1")
    assert res["ok"] is True
    assert res["purged"] == 1
    assert "彻底删除" in res["message"] and "测试书籍" in res["message"]
    sql_text, params = captured[0]
    assert "DELETE FROM public.books" in sql_text
    assert "deleted_at IS NOT NULL" in sql_text
    assert params == ("b1",)


def test_permanent_delete_rejects_active_or_missing(monkeypatch):
    seq = iter([
        None, {"deleted_at": datetime(2026, 2, 1, tzinfo=timezone.utc)},
        None, None,
    ])
    monkeypatch.setattr(books_api, "fetch_one", lambda *a, **k: next(seq))

    with pytest.raises(HTTPException) as exc:
        books_api.permanently_delete_book("b1")
    assert exc.value.status_code == 409
    assert "回收站" in exc.value.detail

    with pytest.raises(HTTPException) as exc:
        books_api.permanently_delete_book("missing")
    assert exc.value.status_code == 404


def test_clear_recycle_bin(monkeypatch):
    captured = []

    def fake_execute(query, params=None):
        captured.append((_sql_text(query), params))
        return 4

    monkeypatch.setattr(books_api, "execute", fake_execute)
    res = books_api.clear_recycle_bin()
    assert res["ok"] is True
    assert res["purged"] == 4
    assert "清空" in res["message"] and "4" in res["message"]
    sql_text, params = captured[0]
    assert "DELETE FROM public.books" in sql_text
    assert "deleted_at IS NOT NULL" in sql_text
    assert params is None


def test_clear_recycle_bin_when_empty(monkeypatch):
    monkeypatch.setattr(books_api, "execute", lambda *a, **k: 0)
    res = books_api.clear_recycle_bin()
    assert res["ok"] is True
    assert res["purged"] == 0
    assert "已为空" in res["message"]


# ---------------------------------------------------------------------------
# 一键删除某个分类下的全部书籍（移入回收站）
# ---------------------------------------------------------------------------

def test_delete_category_books_soft_deletes_all(monkeypatch):
    captured = []

    def fake_execute(query, params=None):
        captured.append((_sql_text(query), params))
        return 7

    monkeypatch.setattr(books_api, "execute", fake_execute)
    monkeypatch.setattr(books_api, "fetch_one", lambda *a, **k: pytest.fail("不应查询数据库"))
    res = books_api.delete_books_by_category(BookCategoryDelete(category=" 悬疑 "))
    assert res["ok"] is True
    assert res["deleted"] == 7
    assert res["category"] == "悬疑"
    assert "已将分类「悬疑」下的 7 本书移入回收站" == res["message"]
    sql_text, params = captured[0]
    assert "UPDATE public.books SET deleted_at = now()" in sql_text
    assert "category = %s" in sql_text
    assert "deleted_at IS NULL" in sql_text
    assert "DELETE FROM" not in sql_text.upper()
    assert params == ("悬疑",)


def test_delete_category_books_empty_category_raises(monkeypatch):
    monkeypatch.setattr(books_api, "execute", lambda *a, **k: pytest.fail("不应执行 SQL"))
    for raw in ("", "   "):
        with pytest.raises(HTTPException) as exc:
            books_api.delete_books_by_category(BookCategoryDelete(category=raw))
        assert exc.value.status_code == 400
        assert "请先选择" in exc.value.detail


def test_delete_category_books_with_no_active_books(monkeypatch):
    monkeypatch.setattr(books_api, "execute", lambda *a, **k: 0)
    res = books_api.delete_books_by_category(BookCategoryDelete(category="空分类"))
    assert res["ok"] is True
    assert res["deleted"] == 0
    assert "没有可删除的书籍" in res["message"]


# ---------------------------------------------------------------------------
# 迁移与页面静态检查
# ---------------------------------------------------------------------------

def test_soft_delete_migration_is_additive_and_idempotent():
    root = Path(__file__).resolve().parent.parent
    sql_text = (root / "migrations" / "006_books_soft_delete.sql").read_text(encoding="utf-8")
    assert "ADD COLUMN IF NOT EXISTS deleted_at timestamptz" in sql_text
    assert "CREATE INDEX IF NOT EXISTS" in sql_text
    assert "DROP" not in sql_text.upper()
    assert "DELETE FROM" not in sql_text.upper()


def test_books_template_has_management_features():
    root = Path(__file__).resolve().parent.parent
    html = (root / "backend" / "templates" / "books.html").read_text(encoding="utf-8")
    for marker in [
        "回收站", "批量删除", "确认删除", "移入回收站",
        "viewBook", "openEdit", "saveBook", "restoreBook", "batchDeleteBooks",
        "deleteBook", "/api/books/batch-delete", "/restore", "/api/books/recycle",
        "暂无书籍", "回收站为空", "请先勾选要删除的书籍",
        "彻底删除", "permanentDeleteBook", "/permanent",
        "清空回收站", "clearRecycle", "/api/books/recycle/clear",
        "删除该分类全部书籍", "deleteCategoryBooks", "/api/books/delete-category",
    ]:
        assert marker in html, f"books.html 缺少 {marker}"
