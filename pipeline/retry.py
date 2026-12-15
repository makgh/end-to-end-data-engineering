"""Retry a step with exponential backoff, but only for errors worth retrying."""

from __future__ import annotations

import logging
import time
from collections.abc import Callable
from typing import TypeVar

import requests

log = logging.getLogger(__name__)
T = TypeVar("T")

# Network blips and 5xx responses are transient. Bad data, bad config and
# failing dbt tests are not: retrying them only delays the alert.
TRANSIENT_ERRORS: tuple[type[BaseException], ...] = (
    requests.ConnectionError,
    requests.Timeout,
    ConnectionError,
    TimeoutError,
)


def is_transient(exc: BaseException) -> bool:
    try:  # Postgres not reachable yet (e.g. still starting) is worth a retry.
        import psycopg

        if isinstance(exc, psycopg.OperationalError):
            return True
    except ImportError:
        pass
    if isinstance(exc, requests.HTTPError) and exc.response is not None:
        return exc.response.status_code == 429 or exc.response.status_code >= 500
    return isinstance(exc, TRANSIENT_ERRORS)


def with_retry(
    fn: Callable[[], T],
    *,
    attempts: int,
    base_delay: float,
    on_attempt: Callable[[int], None] | None = None,
    sleep: Callable[[float], None] = time.sleep,
) -> T:
    """Call fn up to `attempts` times; wait base_delay * 2**n between transient failures."""
    for attempt in range(1, attempts + 1):
        if on_attempt:
            on_attempt(attempt)
        try:
            return fn()
        except Exception as exc:
            if attempt == attempts or not is_transient(exc):
                raise
            delay = base_delay * 2 ** (attempt - 1)
            log.warning("transient failure, retrying", extra={
                "attempt": attempt, "retry_in_s": delay, "error": repr(exc)})
            sleep(delay)
    raise AssertionError("unreachable")
