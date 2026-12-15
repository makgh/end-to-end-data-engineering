"""One shared HTTP session with timeouts and retry-with-backoff.

Retries live in the transport (urllib3), so every caller gets the same
behaviour: transient failures (429, 5xx, dropped connections) are retried
with exponential backoff; permanent ones (400, 403, 404) fail at once.
"""

from __future__ import annotations

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from ingestion.config import HttpSettings

USER_AGENT = "nyc-taxi-pipeline/0.1 (learning project)"
RETRY_STATUSES = (429, 500, 502, 503, 504)


def build_session(settings: HttpSettings) -> requests.Session:
    retry = Retry(
        total=settings.max_retries,
        connect=settings.max_retries,
        read=settings.max_retries,
        status=settings.max_retries,
        backoff_factor=settings.backoff_factor,
        status_forcelist=RETRY_STATUSES,
        allowed_methods=frozenset({"GET", "HEAD"}),
        respect_retry_after_header=True,
        raise_on_status=False,
    )
    adapter = HTTPAdapter(max_retries=retry)
    session = requests.Session()
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    session.headers["User-Agent"] = USER_AGENT
    return session
