"""TARGET_CATEGORY 多分类过滤单元测试。

覆盖：
- parse_category_filter 对中英文逗号/顿号/分号/竖线、空值、列表、去重的解析
- 本机流水线 _fetch_books_page_from_database 单分类/多分类/全部 的 SQL 与参数
- 中继 seed-jobs 同款解析函数（hf_workers/vps_relay/shared.py）
"""

import importlib.util
from pathlib import Path

from pipeline import db as pipeline_db
from pipeline.db import _fetch_books_page_from_database
from pipeline.runtime import parse_category_filter


def _load_relay_shared():
    shared_path = Path(__file__).resolve().parents[1] / "hf_workers" / "vps_relay" / "shared.py"
    spec = importlib.util.spec_from_file_location("relay_shared_under_test", shared_path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


# ── parse_category_filter ──────────────────────────────────────────


def test_parse_category_filter_empty_values():
    assert parse_category_filter("") == []
    assert parse_category_filter("   ") == []
    assert parse_category_filter(None) == []
    assert parse_category_filter([]) == []


def test_parse_category_filter_supports_mixed_separators():
    assert parse_category_filter("文学小说,悬疑") == ["文学小说", "悬疑"]
    assert parse_category_filter("文学小说，悬疑、都市;科幻；言情|历史") == [
        "文学小说", "悬疑", "都市", "科幻", "言情", "历史",
    ]


def test_parse_category_filter_strips_and_dedupes_keeping_order():
    assert parse_category_filter(" 悬疑 , ,悬疑, 文学小说 ,悬疑") == ["悬疑", "文学小说"]
    assert parse_category_filter(["文学小说", " 悬疑 ", "文学小说", ""]) == ["文学小说", "悬疑"]


def test_parse_category_filter_single_category_unchanged():
    assert parse_category_filter("文学小说") == ["文学小说"]


def test_relay_shared_parser_matches_pipeline_parser():
    shared = _load_relay_shared()
    for raw in ("文学小说,悬疑", "文学小说，悬疑、都市", "", None, " 悬疑 , 悬疑 "):
        assert shared.parse_category_filter(raw) == parse_category_filter(raw)


# ── pipeline.db._fetch_books_page_from_database ────────────────────


def _capture_books_query(monkeypatch):
    captured = {}

    def fake_fetchall(statement, params=()):
        captured["sql"] = statement.as_string(None)
        captured["params"] = params
        return []

    monkeypatch.setattr(pipeline_db, "execute_postgres_fetchall", fake_fetchall)
    return captured


def test_fetch_books_single_category_uses_any_array(monkeypatch):
    captured = _capture_books_query(monkeypatch)
    _fetch_books_page_from_database(0, 100, "文学小说")
    assert "category = ANY(%s)" in captured["sql"]
    assert captured["params"] == (["文学小说"], 100, 0)


def test_fetch_books_multi_category_splits_into_array(monkeypatch):
    captured = _capture_books_query(monkeypatch)
    _fetch_books_page_from_database(200, 50, "文学小说，悬疑、都市")
    assert "category = ANY(%s)" in captured["sql"]
    assert captured["params"] == (["文学小说", "悬疑", "都市"], 50, 200)


def test_fetch_books_empty_category_returns_all_books(monkeypatch):
    captured = _capture_books_query(monkeypatch)
    _fetch_books_page_from_database(0, 100, "")
    assert "category = ANY" not in captured["sql"]
    # 空分类不过滤分类，但仍需排除回收站中的书籍（deleted_at 非空）
    assert "deleted_at IS NULL" in captured["sql"]
    assert captured["params"] == (100, 0)
