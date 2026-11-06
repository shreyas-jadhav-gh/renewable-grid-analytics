"""Open-Meteo Historical Weather API client: throttle, retries, and the exact response bytes.

Why our own small client: the loader must save the response exactly as received (nulls included)
before it parses anything, and it must treat the three kinds of 429 differently. There is no API key
and no secret here; the User-Agent is generic on purpose (no personal details).

Limits of the free tier (https://open-meteo.com/en/pricing): 600 calls/minute, 5,000/hour, 10,000/day,
where one request counts as locations x days/14 x variables/10 calls (a zone-year of 3 points and 5
variables is about 39 calls). So the pause between requests is long (6 s = at most 10 requests/min =
about 390 calls/min) and a minute-limit 429 is retried, but an hour or day limit stops the run: waiting
a minute cannot help.
"""

from __future__ import annotations

import json
import logging
import random
import time
from collections.abc import Callable, Mapping
from typing import Any

import requests

logger = logging.getLogger(__name__)

API_URL = "https://archive-api.open-meteo.com/v1/archive"
USER_AGENT = "grid-analytics-research/1.0"
CONNECT_TIMEOUT_S = 10
READ_TIMEOUT_S = 60
MIN_INTERVAL_S = 6.0
MAX_ATTEMPTS = 5
MAX_BACKOFF_S = 120.0


class OpenMeteoError(Exception):
    """A failed Open-Meteo request. The message holds the status and the API's own reason text only."""


class OpenMeteoLimitError(OpenMeteoError):
    """The hourly or daily request budget is used up. Retrying soon cannot help, so the run should stop."""


def _reason(content: bytes) -> str:
    """The API's `reason` text of an error answer ({"error": true, "reason": "..."}), or '' if there is none."""
    try:
        body = json.loads(content)
    except ValueError:
        return ""
    return str(body.get("reason", "")) if isinstance(body, dict) else ""


def _is_long_limit(reason: str) -> bool:
    """True for 'Hourly API request limit exceeded' / 'Daily ...' (a 'Minutely ...' limit is worth retrying)."""
    lowered = reason.lower()
    return "hourly" in lowered or "daily" in lowered


class OpenMeteoClient:
    """Throttled, retrying access to the Open-Meteo archive API. `fetch` returns the body bytes untouched."""

    def __init__(
        self,
        session: Any | None = None,
        min_interval: float = MIN_INTERVAL_S,
        max_attempts: int = MAX_ATTEMPTS,
        sleep: Callable[[float], None] = time.sleep,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._session = session if session is not None else requests.Session()
        self._session.headers["User-Agent"] = USER_AGENT
        self._min_interval = min_interval
        self._max_attempts = max_attempts
        self._sleep = sleep
        self._clock = clock
        self._last_start: float | None = None

    def _wait_turn(self) -> None:
        """Sleep just long enough that request starts are at least `min_interval` apart."""
        if self._last_start is not None:
            wait = self._last_start + self._min_interval - self._clock()
            if wait > 0:
                self._sleep(wait)
        self._last_start = self._clock()

    def _backoff(self, attempt: int, retry_after: str | None) -> float:
        """Delay before the next attempt: Retry-After if given, else 5 * 2^(attempt-1) seconds + jitter, capped."""
        if retry_after and retry_after.strip().isdigit():
            return min(float(retry_after), MAX_BACKOFF_S)
        return min(5.0 * 2.0 ** (attempt - 1), MAX_BACKOFF_S) + random.uniform(0, 1)

    def fetch(self, params: Mapping[str, Any]) -> bytes:
        """GET one answer and return its body exactly as received.

        429 (minute limit), 5xx, timeouts and connection errors are retried with backoff. An hourly or
        daily limit raises OpenMeteoLimitError at once; any other 4xx raises OpenMeteoError at once.
        """
        failure = "no attempt made"
        for attempt in range(1, self._max_attempts + 1):
            self._wait_turn()
            retry_after: str | None = None
            try:
                response = self._session.get(API_URL, params=dict(params), timeout=(CONNECT_TIMEOUT_S, READ_TIMEOUT_S))
            except requests.RequestException as exc:
                failure = type(exc).__name__  # class name only
            else:
                status = response.status_code
                if status == 200:
                    return response.content
                reason = _reason(response.content)
                failure = f"HTTP {status}" + (f": {reason}" if reason else "")
                if status == 429 and _is_long_limit(reason):
                    raise OpenMeteoLimitError(f"Open-Meteo request budget used up ({failure}); not retried")
                if status != 429 and status < 500:
                    raise OpenMeteoError(f"Open-Meteo request failed ({failure}); not retried")
                retry_after = response.headers.get("Retry-After")
            if attempt < self._max_attempts:
                delay = self._backoff(attempt, retry_after)
                logger.warning("Open-Meteo attempt %d/%d failed (%s); retrying in %.1fs", attempt, self._max_attempts, failure, delay)
                self._sleep(delay)
        raise OpenMeteoError(f"Open-Meteo request failed after {self._max_attempts} attempts (last: {failure})")
