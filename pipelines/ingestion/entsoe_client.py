"""Shared ENTSO-E Transparency API client: one place for token, throttle, retries and raw saving.

Why our own client and not entsoe-py's query methods: entsoe-py merges TimeSeries and resamples
before we see the data, retries only connection errors, and re-raises exceptions whose text holds the
full request URL (which contains the token). Here the loaders get the exact response bytes, and no
error, log line or traceback can carry the token. entsoe-py is still used for its Area table (EIC codes).

Every loader (prices now; load, generation and forecasts later) calls `EntsoeClient.fetch`.
"""

from __future__ import annotations

import logging
import os
import random
import re
import time
import xml.etree.ElementTree as ET
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Callable, Mapping

import requests
from dotenv import load_dotenv

logger = logging.getLogger(__name__)

API_URL = "https://web-api.tp.entsoe.eu/api"
TOKEN_ENV_VAR = "ENTSOE_API_KEY"
NO_DATA_MARKER = b"No matching data found"
CONNECT_TIMEOUT_S = 10
READ_TIMEOUT_S = 60
MIN_INTERVAL_S = 0.15  # about 6.7 requests/s, well under the 400 requests/min limit
MAX_ATTEMPTS = 5
MAX_BACKOFF_S = 60.0

_TOKEN_IN_TEXT = re.compile(r"securityToken=[^&\s'\"]+", re.IGNORECASE)


class EntsoeError(Exception):
    """A failed ENTSO-E request. The message is built from the status, the exception class name and
    the API's own reason text only, all passed through `redact`, so it is safe to log and print."""


@dataclass(frozen=True)
class RawResponse:
    """The answer to one request: the body exactly as received, and whether it means 'no data'."""

    content: bytes
    status_code: int
    empty: bool  # True for "No matching data found": a valid, empty answer rather than an error


# --- token redaction -----------------------------------------------------------------------------

_secrets: set[str] = set()
_factory_installed = False


def redact(text: str, token: str | None = None) -> str:
    """Remove the token from `text`: the literal value (if given or registered) and any securityToken=... part."""
    for secret in {*_secrets, *([token] if token else [])}:
        text = text.replace(secret, "***")
    return _TOKEN_IN_TEXT.sub("securityToken=***", text)


def _install_log_redaction(token: str) -> None:
    """Make every log record in the process redact the token, whichever logger or handler emits it.

    Why a record factory and not a handler filter: filters on a logger do not apply to records that
    child loggers (urllib3, requests) send up to it, and handlers can be added after us. The factory
    sees every record at creation. urllib3 is also pinned to WARNING because at DEBUG it logs the
    request path including the query string.
    """
    global _factory_installed
    _secrets.add(token)
    logging.getLogger("urllib3").setLevel(logging.WARNING)
    logging.getLogger("requests").setLevel(logging.WARNING)
    if _factory_installed:
        return
    previous = logging.getLogRecordFactory()

    def factory(*args: Any, **kwargs: Any) -> logging.LogRecord:
        record = previous(*args, **kwargs)
        message = record.getMessage()
        cleaned = redact(message)
        if cleaned != message:
            record.msg, record.args = cleaned, None
        return record

    logging.setLogRecordFactory(factory)
    _factory_installed = True


# --- helpers -------------------------------------------------------------------------------------


def format_period(moment: datetime) -> str:
    """Format a timezone-aware datetime as the API's UTC yyyymmddHHMM string."""
    if moment.tzinfo is None or moment.utcoffset() is None:
        raise ValueError("period bounds must be timezone-aware")
    return moment.astimezone(UTC).strftime("%Y%m%d%H%M")


def _reason_text(content: bytes) -> str:
    """Return the <text> reason of an ENTSO-E Acknowledgement document, or '' if there is none."""
    try:
        root = ET.fromstring(content)
    except ET.ParseError:
        return ""
    for element in root.iter():
        if element.tag.rsplit("}", 1)[-1] == "text" and element.text:
            return element.text.strip()
    return ""


def save_raw(content: bytes, path: Path) -> Path:
    """Write the response bytes exactly as received (binary, no newline or encoding changes).

    Refuses to replace an existing file (FileExistsError): raw responses are an audit trail.
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("xb") as f:
        f.write(content)
    return path


# --- the client ----------------------------------------------------------------------------------


class EntsoeClient:
    """Throttled, retrying, token-safe access to the ENTSO-E REST API."""

    def __init__(
        self,
        api_key: str | None = None,
        session: Any | None = None,
        min_interval: float = MIN_INTERVAL_S,
        max_attempts: int = MAX_ATTEMPTS,
        sleep: Callable[[float], None] = time.sleep,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if api_key is None:
            load_dotenv()
            api_key = os.getenv(TOKEN_ENV_VAR)
        if not api_key:
            raise RuntimeError(f"Missing {TOKEN_ENV_VAR}; set it in .env")  # the name only, never a value
        self.__token = api_key  # name-mangled and never logged, printed or returned
        self._session = session if session is not None else requests.Session()
        self._min_interval = min_interval
        self._max_attempts = max_attempts
        self._sleep = sleep
        self._clock = clock
        self._last_start: float | None = None
        _install_log_redaction(api_key)

    def __repr__(self) -> str:
        return "EntsoeClient()"  # deliberately no token

    def _wait_turn(self) -> None:
        """Sleep just long enough that request starts are at least `min_interval` apart."""
        if self._last_start is not None:
            wait = self._last_start + self._min_interval - self._clock()
            if wait > 0:
                self._sleep(wait)
        self._last_start = self._clock()

    def _backoff(self, attempt: int, retry_after: str | None) -> float:
        """Delay before the next attempt: Retry-After if the server gave one, else 2^attempt + jitter."""
        if retry_after and retry_after.strip().isdigit():
            return min(float(retry_after), MAX_BACKOFF_S)
        return min(2.0**attempt, MAX_BACKOFF_S) + random.uniform(0, 1)

    def fetch(self, params: Mapping[str, Any], start: datetime, end: datetime) -> RawResponse:
        """GET one document for [start, end) and return the raw bytes.

        `params` holds the document parameters (documentType, domains, ...); the period and token are
        added here on a copy. 429, 5xx, timeouts and connection errors are retried with backoff;
        other 4xx raise EntsoeError at once; "No matching data found" returns `empty=True`.
        """
        query = {
            **params,
            "periodStart": format_period(start),
            "periodEnd": format_period(end),
            "securityToken": self.__token,
        }
        failure = "no attempt made"
        for attempt in range(1, self._max_attempts + 1):
            self._wait_turn()
            retry_after: str | None = None
            try:
                response = self._session.get(API_URL, params=query, timeout=(CONNECT_TIMEOUT_S, READ_TIMEOUT_S))
            except requests.RequestException as exc:
                failure = f"{type(exc).__name__}"  # class name only: the exception text can hold the URL
            else:
                status, body = response.status_code, response.content
                if status in (200, 400) and NO_DATA_MARKER in body:
                    logger.warning("ENTSO-E answered 'no matching data' for %s", params.get("documentType"))
                    return RawResponse(body, status, empty=True)
                if status == 200:
                    return RawResponse(body, status, empty=False)
                reason = redact(_reason_text(body), self.__token)
                failure = f"HTTP {status}" + (f": {reason}" if reason else "")
                if status != 429 and status < 500:
                    raise EntsoeError(f"ENTSO-E request failed ({failure}); not retried") from None
                retry_after = response.headers.get("Retry-After")
            if attempt < self._max_attempts:
                delay = self._backoff(attempt, retry_after)
                logger.warning("ENTSO-E attempt %d/%d failed (%s); retrying in %.1fs", attempt, self._max_attempts, failure, delay)
                self._sleep(delay)
        raise EntsoeError(f"ENTSO-E request failed after {self._max_attempts} attempts (last: {failure})") from None
