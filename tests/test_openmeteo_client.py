"""Tests for the Open-Meteo client: no network, a fake session returns queued answers."""

import json
from typing import Any

import pytest
import requests

from pipelines.ingestion.openmeteo_client import (
    API_URL,
    USER_AGENT,
    OpenMeteoClient,
    OpenMeteoError,
    OpenMeteoLimitError,
)


class FakeResponse:
    def __init__(self, status: int, content: bytes = b"{}", headers: dict[str, str] | None = None) -> None:
        self.status_code, self.content, self.headers = status, content, headers or {}


def error(status: int, reason: str, **headers: str) -> FakeResponse:
    return FakeResponse(status, json.dumps({"error": True, "reason": reason}).encode(), headers)


class FakeSession:
    def __init__(self, *items: Any) -> None:
        self.items, self.calls, self.headers = list(items), [], {}

    def get(self, url: str, params: dict, timeout: tuple) -> FakeResponse:
        self.calls.append((url, params, timeout))
        item = self.items.pop(0)
        if isinstance(item, Exception):
            raise item
        return item


class Clock:
    """Fake time: sleeping advances it, so throttle gaps can be asserted without waiting."""

    def __init__(self) -> None:
        self.now, self.sleeps = 100.0, []

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.now += seconds

    def __call__(self) -> float:
        return self.now


def make(*items: Any, **kwargs: Any) -> tuple[OpenMeteoClient, FakeSession, Clock]:
    session, clock = FakeSession(*items), Clock()
    return OpenMeteoClient(session=session, sleep=clock.sleep, clock=clock, **kwargs), session, clock


def test_returns_the_body_bytes_untouched_and_sets_a_generic_user_agent() -> None:
    body = b'{"a": null,\n "b": 1.0}'  # odd spacing must survive: the raw file is an audit trail
    client, session, _ = make(FakeResponse(200, body))
    assert client.fetch({"latitude": "1"}) == body
    assert session.headers["User-Agent"] == USER_AGENT == "grid-analytics-research/1.0"
    url, params, _ = session.calls[0]
    assert url == API_URL and params == {"latitude": "1"}


def test_requests_are_spaced_by_the_minimum_interval() -> None:
    client, _, clock = make(FakeResponse(200), FakeResponse(200), min_interval=6.0)
    client.fetch({})
    client.fetch({})
    assert clock.sleeps == [pytest.approx(6.0)]


def test_minute_limit_429_is_retried_and_honours_retry_after() -> None:
    client, session, clock = make(error(429, "Minutely API request limit exceeded.", **{"Retry-After": "7"}), FakeResponse(200, b"ok"))
    assert client.fetch({}) == b"ok"
    assert len(session.calls) == 2
    assert 7.0 in clock.sleeps


@pytest.mark.parametrize("reason", ["Hourly API request limit exceeded.", "Daily API request limit exceeded."])
def test_hourly_or_daily_limit_stops_at_once(reason: str) -> None:
    client, session, _ = make(error(429, reason))
    with pytest.raises(OpenMeteoLimitError, match="budget used up"):
        client.fetch({})
    assert len(session.calls) == 1


def test_server_errors_and_network_errors_are_retried() -> None:
    client, session, _ = make(FakeResponse(503), requests.ConnectionError("secret-looking url"), FakeResponse(200, b"ok"))
    assert client.fetch({}) == b"ok"
    assert len(session.calls) == 3


def test_other_client_errors_are_not_retried_and_carry_the_api_reason() -> None:
    client, session, _ = make(error(400, "Latitude must be in range of -90 to 90"))
    with pytest.raises(OpenMeteoError, match="Latitude must be in range"):
        client.fetch({})
    assert len(session.calls) == 1


def test_gives_up_after_max_attempts_without_leaking_exception_text() -> None:
    client, session, _ = make(*[requests.ConnectionError("http://x/?q=1")] * 3, max_attempts=3)
    with pytest.raises(OpenMeteoError, match="after 3 attempts") as info:
        client.fetch({})
    assert "http://x" not in str(info.value)
    assert len(session.calls) == 3
