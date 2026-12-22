"""Bounded retry for transient refusals by a public data source."""

from __future__ import annotations

import time
from collections.abc import Callable, Mapping

RETRY_DELAYS_SECONDS = (15.0, 30.0)


def _is_transient(status: int) -> bool:
    # FRED's edge can answer 403 to a request it accepts moments later.
    return status in (403, 408, 429) or status >= 500


def with_retry(
    transport: Callable[[str, Mapping[str, str]], tuple[int, bytes]],
    *,
    retry_on: type[Exception],
    clock: Callable[[], float] | None = None,
    sleeper: Callable[[float], None] | None = None,
    deadline_monotonic: float | None = None,
) -> Callable[[str, Mapping[str, str]], tuple[int, bytes]]:
    """Wrap a transport. The last failure stands once the delays or the time budget run out."""
    now = clock or time.monotonic
    sleep = sleeper or time.sleep

    def affordable(delay: float) -> bool:
        return deadline_monotonic is None or deadline_monotonic - now() > delay

    def fetch(url: str, headers: Mapping[str, str]) -> tuple[int, bytes]:
        for delay in RETRY_DELAYS_SECONDS:
            try:
                status, body = transport(url, headers)
            except retry_on:
                if not affordable(delay):
                    raise
            else:
                if not _is_transient(status) or not affordable(delay):
                    return status, body
            sleep(delay)
        return transport(url, headers)

    return fetch
