"""数据库连接韧性测试：keepalive DSN 规范化、失效连接重试与断点保存异常归类。"""

from contextlib import contextmanager

import psycopg
import pytest

from pipeline import db as pipeline_db


def _operr(msg, sqlstate=None):
    exc = psycopg.OperationalError(msg)
    if sqlstate is not None:
        exc.sqlstate = sqlstate
    return exc


def test_ensure_libpq_keepalives_adds_missing_params_to_uri():
    dsn = "postgresql://user:pwd@202.93.4.34:5432/audiobook"
    result = pipeline_db.ensure_libpq_keepalives(dsn)
    assert "keepalives=1" in result
    assert "keepalives_idle=30" in result
    assert "keepalives_interval=10" in result
    assert "keepalives_count=3" in result
    assert result.startswith("postgresql://user:pwd@202.93.4.34:5432/audiobook?")


def test_ensure_libpq_keepalives_preserves_explicit_values():
    dsn = "postgresql://u:p@host:5432/db?keepalives_idle=120&sslmode=disable"
    result = pipeline_db.ensure_libpq_keepalives(dsn)
    assert "keepalives_idle=120" in result
    assert "keepalives_idle=30" not in result
    assert "sslmode=disable" in result
    assert "keepalives=1" in result


def test_ensure_libpq_keepalives_supports_keyword_conninfo():
    dsn = "host=202.93.4.34 port=5432 dbname=audiobook user=u"
    result = pipeline_db.ensure_libpq_keepalives(dsn)
    assert result.startswith(dsn)
    assert "keepalives=1" in result
    # 已有参数不重复追加
    assert result.count("keepalives_idle=") == 1


def test_ensure_libpq_keepalives_handles_empty():
    assert pipeline_db.ensure_libpq_keepalives("") == ""
    assert pipeline_db.ensure_libpq_keepalives(None) == ""


def test_pool_timeout_at_least_30_seconds():
    assert pipeline_db._POOL_TIMEOUT >= 30


def test_transient_connection_error_classification():
    # 连接级故障（无 sqlstate / 08xxx / 服务端关闭）可重试
    assert pipeline_db._is_transient_connection_error(
        psycopg.OperationalError("consuming input failed: server closed the connection unexpectedly")
    )
    assert pipeline_db._is_transient_connection_error(
        _operr("connection failed: connection to server failed", sqlstate="08006")
    )
    assert pipeline_db._is_transient_connection_error(
        _operr("terminating connection due to administrator command", sqlstate="57P01")
    )
    # 业务/语句错误不重试
    assert not pipeline_db._is_transient_connection_error(
        _operr("canceling statement due to statement timeout", sqlstate="57014")
    )
    assert not pipeline_db._is_transient_connection_error(ValueError("not a db error"))


def test_pool_timeout_exception_is_retryable():
    try:
        from psycopg_pool import PoolTimeout
    except ImportError:
        pytest.skip("psycopg_pool 未安装")
    assert pipeline_db._is_transient_connection_error(
        PoolTimeout("couldn't get a connection after 45.00 sec")
    )


class _FakeConn:
    def __init__(self):
        self.closed = False
        self.closed_calls = 0

    def close(self):
        self.closed = True
        self.closed_calls += 1


class _FakePool:
    def __init__(self):
        self.conns = []
        self._next = None

    @contextmanager
    def connection(self):
        self._next = _FakeConn()
        self.conns.append(self._next)
        yield self._next


def test_run_db_operation_retries_once_on_connection_drop(monkeypatch):
    pool = _FakePool()
    monkeypatch.setattr(pipeline_db, "_get_pool", lambda: pool)
    sleeps = []
    monkeypatch.setattr(pipeline_db.time, "sleep", lambda s: sleeps.append(s))
    attempts = {"n": 0}

    def _op(conn):
        attempts["n"] += 1
        if attempts["n"] == 1:
            raise psycopg.OperationalError(
                "consuming input failed: server closed the connection unexpectedly"
            )
        return "ok"

    assert pipeline_db._run_db_operation("postgresql://x", _op) == "ok"
    assert attempts["n"] == 2
    assert sleeps == [2.0]
    # 第一次失败后应主动关闭坏连接，第二次换用新连接
    assert len(pool.conns) == 2
    assert pool.conns[0].closed is True
    assert pool.conns[1].closed is False


def test_run_db_operation_does_not_retry_non_transient_error(monkeypatch):
    pool = _FakePool()
    monkeypatch.setattr(pipeline_db, "_get_pool", lambda: pool)
    attempts = {"n": 0}

    def _op(conn):
        attempts["n"] += 1
        raise _operr("canceling statement due to statement timeout", sqlstate="57014")

    with pytest.raises(psycopg.OperationalError):
        pipeline_db._run_db_operation("postgresql://x", _op)
    assert attempts["n"] == 1
    assert pool.conns[0].closed is False


def test_run_db_operation_gives_up_after_three_attempts_with_backoff(monkeypatch):
    pool = _FakePool()
    monkeypatch.setattr(pipeline_db, "_get_pool", lambda: pool)
    sleeps = []
    monkeypatch.setattr(pipeline_db.time, "sleep", lambda s: sleeps.append(s))
    attempts = {"n": 0}

    def _op(conn):
        attempts["n"] += 1
        raise psycopg.OperationalError("server closed the connection unexpectedly")

    with pytest.raises(psycopg.OperationalError):
        pipeline_db._run_db_operation("postgresql://x", _op)
    assert attempts["n"] == 3
    # 两次重试之间分别退避 2s、5s
    assert sleeps == [2.0, 5.0]


def test_run_db_operation_retries_pool_timeout(monkeypatch):
    try:
        from psycopg_pool import PoolTimeout
    except ImportError:
        pytest.skip("psycopg_pool 未安装")
    sleeps = []
    monkeypatch.setattr(pipeline_db.time, "sleep", lambda s: sleeps.append(s))

    class _TimeoutPool:
        def __init__(self):
            self.calls = 0

        @contextmanager
        def connection(self):
            self.calls += 1
            if self.calls < 3:
                raise PoolTimeout("couldn't get a connection after 45.00 sec")
            yield _FakeConn()

    pool = _TimeoutPool()
    monkeypatch.setattr(pipeline_db, "_get_pool", lambda: pool)
    assert pipeline_db._run_db_operation("postgresql://x", lambda conn: "ok") == "ok"
    assert pool.calls == 3
    assert sleeps == [2.0, 5.0]


def test_save_split_processing_state_raises_infra_error(monkeypatch):
    """断点状态保存失败应抛专用基础设施异常，便于调用方与 AI 生成失败区分。"""
    from pipeline import state as pipeline_state

    def _boom(*args, **kwargs):
        raise pipeline_state.SplitStatePersistenceError(
            "写入数据库断点状态失败，请检查表 book_processing_states: server closed the connection unexpectedly"
        )

    monkeypatch.setattr(pipeline_state, "execute_postgres", _boom)
    book = {"book_id": "30034612", "book_name": "惊悚悬念袖珍馆Ⅵ:奇岩城", "category": "文学小说"}
    state = {"parts": [], "mode": "standard_upload", "last_stage": "standard_shared_assets_ready"}

    with pytest.raises(pipeline_state.SplitStatePersistenceError) as excinfo:
        pipeline_state.save_split_processing_state(book, state)
    assert "保存续跑状态失败" in str(excinfo.value)
    assert isinstance(excinfo.value, RuntimeError)
