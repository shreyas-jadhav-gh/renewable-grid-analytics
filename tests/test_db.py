"""Tests for pipelines.common.db. No live database connection is made.

load_dotenv is replaced by a no-op in every test, so the real .env is never read and a deleted
variable stays deleted.
"""

import logging
from pathlib import Path

import pytest

from pipelines.common import db

SECRET = "s3cr3t-test-password"


@pytest.fixture(autouse=True)
def isolated_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """Fake credentials only; never touch the real .env or the real environment values."""
    monkeypatch.setattr(db, "load_dotenv", lambda *a, **k: False)
    for name in ("DB_HOST", "DB_PORT", "DB_NAME"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("PIPELINE_DB_USER", "test_user")
    monkeypatch.setenv("PIPELINE_DB_PASSWORD", SECRET)


def test_build_url_uses_env_and_defaults() -> None:
    url = db.build_url()
    assert url.username == "test_user"
    assert url.password == SECRET
    assert (url.host, url.port, url.database) == ("localhost", 5432, "grid_analytics")
    assert url.drivername == "postgresql+psycopg2"


def test_build_url_honours_optional_overrides(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DB_HOST", "db.example")
    monkeypatch.setenv("DB_PORT", "6543")
    monkeypatch.setenv("DB_NAME", "other_db")
    url = db.build_url()
    assert (url.host, url.port, url.database) == ("db.example", 6543, "other_db")


def test_password_is_hidden_in_repr_and_str() -> None:
    url = db.build_url()
    assert SECRET not in repr(url)
    assert SECRET not in str(url)


@pytest.mark.parametrize("name", ["PIPELINE_DB_USER", "PIPELINE_DB_PASSWORD"])
def test_missing_variable_raises_without_leaking_values(
    monkeypatch: pytest.MonkeyPatch, name: str
) -> None:
    monkeypatch.delenv(name)
    with pytest.raises(RuntimeError) as err:
        db.build_url()
    assert name in str(err.value)
    assert SECRET not in str(err.value)


def test_get_engine_is_lazy_and_does_not_connect() -> None:
    engine = db.get_engine()
    assert engine.url.username == "test_user"
    engine.dispose()


class _FakeResult:
    def one(self) -> tuple[str, str]:
        return ("test_user", "PostgreSQL fake 1.0")


class _FakeConn:
    def __enter__(self) -> "_FakeConn":
        return self

    def __exit__(self, *exc: object) -> None:
        return None

    def execute(self, _stmt: object) -> _FakeResult:
        return _FakeResult()


class _FakeEngine:
    disposed = False

    def connect(self) -> _FakeConn:
        return _FakeConn()

    def dispose(self) -> None:
        self.disposed = True


class _RecordingConn:
    def __init__(self) -> None:
        self.statements: list[str] = []

    def exec_driver_sql(self, sql: str) -> None:
        self.statements.append(sql)


class _RecordingEngine:
    """begin() yields one connection and records whether the transaction committed or rolled back."""

    def __init__(self, fail: bool = False) -> None:
        self.conn = _RecordingConn()
        self.fail = fail
        self.committed = False
        self.disposed = False

    def begin(self) -> "_RecordingEngine":
        return self

    def __enter__(self) -> _RecordingConn:
        return self.conn

    def __exit__(self, exc_type: object, *rest: object) -> None:
        self.committed = exc_type is None

    def dispose(self) -> None:
        self.disposed = True


def test_apply_sql_file_runs_whole_file_in_one_transaction(tmp_path: Path) -> None:
    f = tmp_path / "x.sql"
    f.write_text("create table t (a int); -- a: comment with a colon\n", encoding="utf-8")
    engine = _RecordingEngine()
    db.apply_sql_file(f, engine=engine)  # type: ignore[arg-type]
    # a lock timeout first (same transaction), then the whole file as ONE string
    assert engine.conn.statements == ["SET LOCAL lock_timeout = '30s'", f.read_text(encoding="utf-8")]
    assert engine.committed is True
    assert engine.disposed is False  # a caller-supplied engine is not ours to dispose


def test_apply_sql_file_uses_and_disposes_its_own_engine(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    fake = _RecordingEngine()
    monkeypatch.setattr(db, "get_engine", lambda: fake)
    f = tmp_path / "x.sql"
    f.write_text("select 1;", encoding="utf-8")
    db.apply_sql_file(f)
    assert fake.disposed is True


def test_the_opsd_ddl_defines_the_agreed_columns_and_key() -> None:
    sql = Path("sql/002_raw_opsd.sql").read_text(encoding="utf-8")
    assert "raw.opsd_hourly" in sql
    assert "PRIMARY KEY (utc_timestamp, zone_id, measure)" in sql
    for col in ("utc_timestamp  timestamptz", "zone_id", "measure", "value", "source_column", "loaded_at"):
        assert col in sql


def test_check_connection_logs_user_but_never_the_password(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    fake = _FakeEngine()
    monkeypatch.setattr(db, "get_engine", lambda: fake)
    with caplog.at_level(logging.INFO, logger="pipelines.common.db"):
        user, version = db.check_connection()
    assert (user, version) == ("test_user", "PostgreSQL fake 1.0")
    assert "test_user" in caplog.text
    assert SECRET not in caplog.text
    assert fake.disposed is True
