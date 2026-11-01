"""Tests for pipelines.common.db. No live database connection is made.

load_dotenv is replaced by a no-op in every test, so the real .env is never read and a deleted
variable stays deleted.
"""

import logging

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
