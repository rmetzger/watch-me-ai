"""The one HTTP client all upstream requests go through (fair-use principle).

- On-disk cache keyed by URL. Cached entries are revalidated with
  ``If-None-Match`` / ``If-Modified-Since``. A 304 answer reuses the cached body
  (and does not count against GitHub's rate limit).
- ``max_age``: a cached entry younger than this is returned without any request.
- Per-host minimum spacing between requests and a per-host daily request budget.
- A per-day request counter per host, kept next to the cache.
"""

from __future__ import annotations

import hashlib
import json
import time
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from email.utils import parsedate_to_datetime
from pathlib import Path
from typing import Any
from urllib.parse import urlencode, urlsplit

import httpx

from flink_reviewer.config import FairUseConfig


class BudgetExceededError(RuntimeError):
    """The daily request budget for a host is used up."""


class HttpError(RuntimeError):
    """A non-success answer from upstream, with the server's message."""

    def __init__(self, message: str, status: int) -> None:
        super().__init__(message)
        self.status = status


class RateLimitedError(RuntimeError):
    """The upstream service says we are rate limited. Back off; don't retry now.

    ``retry_at`` is the earliest time upstream allows a retry, if it said so.
    """

    def __init__(self, message: str, retry_at: datetime | None = None) -> None:
        super().__init__(message)
        self.retry_at = retry_at


@dataclass(frozen=True)
class CachedResponse:
    url: str
    status: int
    body: Any
    headers: dict[str, str]
    from_cache: bool


_KEPT_HEADERS = ("etag", "last-modified", "link", "content-type")


class HttpClient:
    def __init__(
        self,
        fair_use: FairUseConfig,
        cache_dir: Path,
        *,
        transport: httpx.BaseTransport | None = None,
        sleep=time.sleep,
        clock=time.monotonic,
    ) -> None:
        self._fair_use = fair_use
        self._cache_dir = cache_dir / "http"
        self._client = httpx.Client(
            transport=transport,
            headers={"User-Agent": fair_use.user_agent},
            timeout=60.0,
            follow_redirects=True,
        )
        self._sleep = sleep
        self._clock = clock
        self._last_request: dict[str, float] = {}

    # -- public API --------------------------------------------------------

    def get_json(
        self,
        url: str,
        *,
        params: dict[str, Any] | None = None,
        headers: dict[str, str] | None = None,
        max_age_s: float | None = None,
        store: bool = True,
    ) -> CachedResponse:
        """GET through the cache. ``store=False`` neither reads nor writes it, for
        answers that depend on who is asking (the cache is keyed by URL only)."""
        full_url = f"{url}?{urlencode(sorted(params.items()))}" if params else url
        host = urlsplit(full_url).hostname or ""
        cache_file = self._cache_path(host, full_url)
        cached = self._read_cache(cache_file) if store else None

        if cached and max_age_s is not None and time.time() - cached["fetched_at"] < max_age_s:
            return self._to_response(cached, from_cache=True)

        request_headers = dict(headers or {})
        if cached:
            if cached["headers"].get("etag"):
                request_headers["If-None-Match"] = cached["headers"]["etag"]
            if cached["headers"].get("last-modified"):
                request_headers["If-Modified-Since"] = cached["headers"]["last-modified"]

        response = self._send(host, full_url, request_headers)

        if response.status_code == 304 and cached:
            cached["fetched_at"] = time.time()
            self._write_cache(cache_file, cached)
            return self._to_response(cached, from_cache=True)

        if response.status_code in (403, 429) and _is_rate_limited(response):
            raise RateLimitedError(
                f"{host} rate limit hit for {full_url}", _retry_at(response, datetime.now(UTC))
            )
        if response.is_error:
            raise HttpError(
                f"{response.status_code} for {full_url}: {_error_message(response)}",
                response.status_code,
            )

        entry = {
            "url": full_url,
            "status": response.status_code,
            "headers": {k: response.headers[k] for k in _KEPT_HEADERS if k in response.headers},
            "body": response.json(),
            "fetched_at": time.time(),
        }
        if store:
            self._write_cache(cache_file, entry)
        return self._to_response(entry, from_cache=False)

    def post_json(
        self, url: str, body: Any, *, headers: dict[str, str] | None = None
    ) -> CachedResponse:
        """POST a JSON body. Never cached; spacing and the daily budget apply as
        for GETs. Used by `flink-reviewer post` (D22) and the GitHub sign-in (D24)."""
        host = urlsplit(url).hostname or ""
        response = self._send(host, url, dict(headers or {}), method="POST", body=body)
        if response.status_code in (403, 429) and _is_rate_limited(response):
            raise RateLimitedError(
                f"{host} rate limit hit for {url}", _retry_at(response, datetime.now(UTC))
            )
        if response.is_error:
            raise HttpError(
                f"{response.status_code} for POST {url}: {_error_message(response)}",
                response.status_code,
            )
        return CachedResponse(
            url=url,
            status=response.status_code,
            body=response.json() if response.content else None,
            headers={k: response.headers[k] for k in _KEPT_HEADERS if k in response.headers},
            from_cache=False,
        )

    def requests_today(self) -> dict[str, int]:
        return self._read_counter()

    def close(self) -> None:
        self._client.close()

    # -- internals ---------------------------------------------------------

    def _send(
        self,
        host: str,
        url: str,
        headers: dict[str, str],
        *,
        method: str = "GET",
        body: Any = None,
    ) -> httpx.Response:
        policy = self._fair_use.policy_for(host)
        counts = self._read_counter()
        if counts.get(host, 0) >= policy.daily_request_budget:
            raise BudgetExceededError(
                f"daily request budget for {host} ({policy.daily_request_budget}) is used up"
            )
        last = self._last_request.get(host)
        if last is not None:
            wait = policy.min_interval_s - (self._clock() - last)
            if wait > 0:
                self._sleep(wait)
        try:
            if method == "GET":
                return self._client.get(url, headers=headers)
            return self._client.request(method, url, headers=headers, json=body)
        finally:
            self._last_request[host] = self._clock()
            counts[host] = counts.get(host, 0) + 1
            self._write_counter(counts)

    def _cache_path(self, host: str, url: str) -> Path:
        digest = hashlib.sha256(url.encode()).hexdigest()[:32]
        return self._cache_dir / host / f"{digest}.json"

    @staticmethod
    def _read_cache(path: Path) -> dict[str, Any] | None:
        if not path.is_file():
            return None
        try:
            return json.loads(path.read_text())
        except (OSError, json.JSONDecodeError):
            return None

    @staticmethod
    def _write_cache(path: Path, entry: dict[str, Any]) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_suffix(".tmp")
        tmp.write_text(json.dumps(entry))
        tmp.replace(path)

    def _counter_path(self) -> Path:
        return self._cache_dir / f"requests-{datetime.now(UTC):%Y-%m-%d}.json"

    def _read_counter(self) -> dict[str, int]:
        path = self._counter_path()
        if not path.is_file():
            return {}
        try:
            return json.loads(path.read_text())
        except (OSError, json.JSONDecodeError):
            return {}

    def _write_counter(self, counts: dict[str, int]) -> None:
        self._write_cache(self._counter_path(), counts)

    @staticmethod
    def _to_response(entry: dict[str, Any], *, from_cache: bool) -> CachedResponse:
        return CachedResponse(
            url=entry["url"],
            status=entry["status"],
            body=entry["body"],
            headers=entry["headers"],
            from_cache=from_cache,
        )


def _error_message(response: httpx.Response) -> str:
    try:
        return str(response.json().get("message", response.text))[:500]
    except ValueError:
        return response.text[:500]


def _is_rate_limited(response: httpx.Response) -> bool:
    if response.status_code == 429:
        return True
    return response.headers.get("x-ratelimit-remaining") == "0" or "retry-after" in response.headers


def _retry_at(response: httpx.Response, now: datetime) -> datetime | None:
    """The later of ``Retry-After`` (seconds or a date) and GitHub's reset time."""
    times = []
    retry_after = response.headers.get("retry-after", "")
    try:
        if retry_after.isdecimal():
            times.append(now + timedelta(seconds=int(retry_after)))
        elif retry_after:
            date = parsedate_to_datetime(retry_after)
            times.append(date if date.tzinfo else date.replace(tzinfo=UTC))
    except (ValueError, OverflowError):
        pass
    # The reset time is on every GitHub answer; it only applies at zero remaining.
    if response.headers.get("x-ratelimit-remaining") == "0":
        try:
            reset = int(response.headers.get("x-ratelimit-reset", ""))
            times.append(datetime.fromtimestamp(reset, UTC))
        except (ValueError, OverflowError, OSError):
            pass
    return max(times, default=None)
