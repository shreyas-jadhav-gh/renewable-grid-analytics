"""Tests for pipelines.ingestion.entsoe_client. No network: a fake session, a fake clock, a fake token."""

import logging
import traceback
from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import pytest
import requests

from pipelines.ingestion import entsoe_client as ec
from pipelines.ingestion.entsoe_client import EntsoeClient, EntsoeError

TOKEN = "fake-token-123"
START = datetime(2020, 9, 15, tzinfo=UTC)
END = datetime(2020, 9, 16, tzinfo=UTC)
PARAMS = {"documentType": "A44"}

NO_DATA = (
    b'<?xml version="1.0" encoding="UTF-8"?>\r\n'
    b'<Acknowledgement_MarketDocument xmlns="urn:iec62325.351:tc57wg16:451-1:acknowledgementdocument:7:0">'
    b"<Reason><code>999</code><text>No matching data found for Data item Day-ahead Prices [12.1.D] "
    b"and interval 2020-09-14T22:00Z/2020-09-15T22:00Z.</text></Reason></Acknowledgement_MarketDocument>"
)
UNAUTHORIZED = (
    b'<Acknowledgement_MarketDocument xmlns="urn:iec62325.351:tc57wg16:451-1:acknowledgementdocument:7:0">'
    b"<Reason><code>999</code><text>Not authorized. Missing or invalid security token.</text></Reason>"
    b"</Acknowledgement_MarketDocument>"
)
OK_BODY = b"<Publication_MarketDocument>\r\n  <made-up-body/>\r\n</Publication_MarketDocument>"


class FakeResponse:
    def __init__(self, status: int, content: bytes = b"", headers: dict[str, str] | None = None) -> None:
        self.status_code, self.content, self.headers = status, content, headers or {}


class FakeSession:
    """Returns the queued items in order; an Exception item is raised instead of returned."""

    def __init__(self, *items: Any) -> None:
        self.items = list(items)
        self.calls: list[dict[str, Any]] = []

    def get(self, url: str, params: dict[str, Any], timeout: Any) -> FakeResponse:
        self.calls.append({"url": url, "params": dict(params), "timeout": timeout})
        item = self.items.pop(0)
        if isinstance(item, Exception):
            raise item
        return item


class FakeTime:
    """A clock that only moves when sleep() is called, so throttle and backoff are testable instantly."""

    def __init__(self) -> None:
        self.now = 1000.0
        self.sleeps: list[float] = []

    def clock(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.now += seconds


@pytest.fixture(autouse=True)
def isolated(monkeypatch: pytest.MonkeyPatch) -> None:
    """Fake env only (never the real .env) and a restored logging setup after every test."""
    monkeypatch.setattr(ec, "load_dotenv", lambda *a, **k: False)
    monkeypatch.delenv(ec.TOKEN_ENV_VAR, raising=False)
    factory = logging.getLogRecordFactory()
    monkeypatch.setattr(ec, "_secrets", set())
    monkeypatch.setattr(ec, "_factory_installed", False)
    yield
    logging.setLogRecordFactory(factory)


def make_client(*items: Any, **kwargs: Any) -> tuple[EntsoeClient, FakeSession, FakeTime]:
    session, fake = FakeSession(*items), FakeTime()
    client = EntsoeClient(api_key=TOKEN, session=session, sleep=fake.sleep, clock=fake.clock, **kwargs)
    return client, session, fake


# --- token handling ------------------------------------------------------------------------------


def test_token_comes_from_the_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv(ec.TOKEN_ENV_VAR, TOKEN)
    session = FakeSession(FakeResponse(200, OK_BODY))
    EntsoeClient(session=session).fetch(PARAMS, START, END)
    assert session.calls[0]["params"]["securityToken"] == TOKEN


def test_missing_token_error_names_the_variable_only() -> None:
    with pytest.raises(RuntimeError) as err:
        EntsoeClient()
    assert ec.TOKEN_ENV_VAR in str(err.value)


def test_repr_does_not_contain_the_token() -> None:
    client, _, _ = make_client()
    assert TOKEN not in repr(client)
    assert TOKEN not in str(vars(client).get("_session", ""))


def test_redact_removes_literal_token_and_query_parameter() -> None:
    text = f"GET /api?documentType=A44&securityToken={TOKEN}&periodStart=1 and also {TOKEN}"
    cleaned = ec.redact(text, TOKEN)
    assert TOKEN not in cleaned
    assert "securityToken=***" in cleaned
    assert "securityToken=other-value" not in ec.redact("x securityToken=other-value&y")


# --- request building and responses --------------------------------------------------------------


def test_fetch_builds_the_request_on_a_copy_and_returns_exact_bytes() -> None:
    client, session, _ = make_client(FakeResponse(200, OK_BODY))
    params = dict(PARAMS)
    result = client.fetch(params, START, END)
    assert result.content == OK_BODY  # byte for byte, CRLF included
    assert result.status_code == 200 and result.empty is False
    assert params == PARAMS  # caller's dict untouched
    call = session.calls[0]
    assert call["url"] == ec.API_URL and TOKEN not in call["url"]
    assert call["params"]["periodStart"] == "202009150000"
    assert call["params"]["periodEnd"] == "202009160000"
    assert call["timeout"] == (ec.CONNECT_TIMEOUT_S, ec.READ_TIMEOUT_S)


def test_period_is_converted_to_utc_and_naive_datetimes_are_refused() -> None:
    ist = timezone(timedelta(hours=5, minutes=30))
    assert ec.format_period(datetime(2020, 9, 15, 5, 30, tzinfo=ist)) == "202009150000"
    with pytest.raises(ValueError):
        ec.format_period(datetime(2020, 9, 15))


@pytest.mark.parametrize("status", [200, 400])
def test_no_matching_data_is_an_empty_result_not_an_error(status: int, caplog: pytest.LogCaptureFixture) -> None:
    client, session, _ = make_client(FakeResponse(status, NO_DATA))
    with caplog.at_level(logging.WARNING):
        result = client.fetch(PARAMS, START, END)
    assert result.empty is True and result.content == NO_DATA
    assert len(session.calls) == 1  # not retried
    assert any("no matching data" in r.getMessage() for r in caplog.records)


# --- retries -------------------------------------------------------------------------------------


def test_429_is_retried_and_retry_after_is_honoured() -> None:
    client, session, fake = make_client(FakeResponse(429, b"", {"Retry-After": "7"}), FakeResponse(200, OK_BODY))
    assert client.fetch(PARAMS, START, END).content == OK_BODY
    assert len(session.calls) == 2
    assert 7.0 in fake.sleeps


def test_5xx_then_success() -> None:
    client, session, fake = make_client(FakeResponse(503), FakeResponse(200, OK_BODY))
    assert client.fetch(PARAMS, START, END).empty is False
    assert len(session.calls) == 2
    assert 2.0 <= fake.sleeps[0] <= 3.0  # 2**1 plus jitter below 1 s


def test_five_failures_raise_a_clean_error() -> None:
    client, session, _ = make_client(*[FakeResponse(500) for _ in range(5)])
    with pytest.raises(EntsoeError) as err:
        client.fetch(PARAMS, START, END)
    assert len(session.calls) == 5
    assert "5 attempts" in str(err.value) and "HTTP 500" in str(err.value)
    assert TOKEN not in str(err.value)


def test_401_is_not_retried_and_shows_the_api_reason() -> None:
    client, session, _ = make_client(FakeResponse(401, UNAUTHORIZED), FakeResponse(200, OK_BODY))
    with pytest.raises(EntsoeError) as err:
        client.fetch(PARAMS, START, END)
    assert len(session.calls) == 1
    assert "HTTP 401" in str(err.value) and "Not authorized" in str(err.value)


def test_connection_error_with_the_url_inside_is_redacted_and_not_chained(caplog: pytest.LogCaptureFixture) -> None:
    leaky = requests.ConnectionError(f"HTTPSConnectionPool: Max retries exceeded with url: /api?securityToken={TOKEN}&x=1")
    client, session, _ = make_client(*[leaky for _ in range(5)])
    with caplog.at_level(logging.DEBUG), pytest.raises(EntsoeError) as err:
        client.fetch(PARAMS, START, END)
    assert len(session.calls) == 5
    assert err.value.__cause__ is None and err.value.__suppress_context__ is True
    shown = "".join(traceback.format_exception(err.value))
    assert TOKEN not in shown and "ConnectionError" in str(err.value)
    assert TOKEN not in caplog.text


# --- throttle ------------------------------------------------------------------------------------


def test_request_starts_are_spaced_by_the_minimum_interval() -> None:
    client, _, fake = make_client(*[FakeResponse(200, OK_BODY) for _ in range(3)], min_interval=0.15)
    starts = []
    original = client._session.get

    def recording_get(*a: Any, **k: Any) -> FakeResponse:
        starts.append(fake.now)
        return original(*a, **k)

    client._session.get = recording_get  # type: ignore[method-assign]
    for _ in range(3):
        client.fetch(PARAMS, START, END)
    gaps = [b - a for a, b in zip(starts, starts[1:])]
    assert all(g == pytest.approx(0.15) for g in gaps)


# --- logging redaction and raw saving ------------------------------------------------------------


def test_any_logger_that_prints_the_token_is_redacted(caplog: pytest.LogCaptureFixture) -> None:
    make_client()
    with caplog.at_level(logging.DEBUG):
        logging.getLogger("urllib3.connectionpool").warning("GET /api?securityToken=%s&a=1", TOKEN)
        logging.getLogger("some.other").error("oops %s", TOKEN)
    assert TOKEN not in caplog.text
    assert "securityToken=***" in caplog.text


def test_urllib3_debug_logging_is_switched_off() -> None:
    make_client()
    assert logging.getLogger("urllib3").level == logging.WARNING


def test_save_raw_writes_exact_bytes_and_no_token(tmp_path: Path) -> None:
    client, _, _ = make_client(FakeResponse(200, OK_BODY))
    body = client.fetch(PARAMS, START, END).content
    saved = ec.save_raw(body, tmp_path / "day_ahead_prices" / "DK_1" / "2020-09.xml")
    assert saved.read_bytes() == OK_BODY
    assert TOKEN.encode() not in saved.read_bytes()


def test_save_raw_refuses_to_overwrite(tmp_path: Path) -> None:
    target = tmp_path / "a.xml"
    ec.save_raw(b"first", target)
    with pytest.raises(FileExistsError):
        ec.save_raw(b"second", target)
    assert target.read_bytes() == b"first"
