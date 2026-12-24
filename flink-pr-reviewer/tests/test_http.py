import json
from datetime import UTC, datetime, timedelta
from pathlib import Path

import httpx
import pytest

from flink_reviewer.config import load_config
from flink_reviewer.fetch.http import (
    BudgetExceededError,
    HttpClient,
    HttpError,
    RateLimitedError,
    _retry_at,
)

URL = "https://api.github.com/repos/apache/flink/pulls/1"


class FakeServer:
    def __init__(self, responses):
        self.responses = list(responses)
        self.requests: list[httpx.Request] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        return self.responses.pop(0)


def make_client(tmp_path: Path, server: FakeServer, sleeps=None, override: str = ""):
    if override:
        (tmp_path / "o.toml").write_text(override)
    config = load_config(tmp_path / "o.toml" if override else None, include_local=False)
    return HttpClient(
        config.fair_use,
        tmp_path / "cache",
        transport=httpx.MockTransport(server),
        sleep=(sleeps.append if sleeps is not None else lambda _s: None),
        clock=lambda: 0.0,
    )


def test_etag_revalidation_reuses_cached_body(tmp_path: Path) -> None:
    server = FakeServer(
        [
            httpx.Response(200, json={"n": 1}, headers={"etag": '"abc"'}),
            httpx.Response(304),
        ]
    )
    client = make_client(tmp_path, server)

    first = client.get_json(URL)
    second = client.get_json(URL)

    assert first.body == second.body == {"n": 1}
    assert not first.from_cache and second.from_cache
    assert server.requests[1].headers["If-None-Match"] == '"abc"'
    assert server.requests[0].headers["User-Agent"] == "flink-pr-reviewer"


def test_fresh_cache_entry_needs_no_request(tmp_path: Path) -> None:
    server = FakeServer([httpx.Response(200, json=[1])])
    client = make_client(tmp_path, server)

    client.get_json(URL)
    again = client.get_json(URL, max_age_s=3600)

    assert again.from_cache and len(server.requests) == 1


def test_daily_budget_stops_requests(tmp_path: Path) -> None:
    server = FakeServer([httpx.Response(200, json={}), httpx.Response(200, json={})])
    client = make_client(
        tmp_path,
        server,
        override=(
            '[fair_use.hosts."api.github.com"]\nmin_interval_s = 0\ndaily_request_budget = 1\n'
        ),
    )

    client.get_json(URL)
    with pytest.raises(BudgetExceededError):
        client.get_json(URL + "/files")
    assert client.requests_today() == {"api.github.com": 1}


def test_requests_to_one_host_are_spaced(tmp_path: Path) -> None:
    server = FakeServer([httpx.Response(200, json={}), httpx.Response(200, json={})])
    sleeps: list[float] = []
    client = make_client(tmp_path, server, sleeps)

    client.get_json(URL)
    client.get_json(URL + "/files")

    assert sleeps == [1.0]  # api.github.com min_interval_s, clock frozen at 0


def test_rate_limit_is_reported(tmp_path: Path) -> None:
    server = FakeServer([httpx.Response(403, json={}, headers={"x-ratelimit-remaining": "0"})])
    with pytest.raises(RateLimitedError):
        make_client(tmp_path, server).get_json(URL)


def test_rate_limit_error_carries_the_retry_time(tmp_path: Path) -> None:
    server = FakeServer([httpx.Response(403, json={}, headers={"retry-after": "3600"})])
    before = datetime.now(UTC)
    with pytest.raises(RateLimitedError) as e:
        make_client(tmp_path, server).get_json(URL)
    assert timedelta(hours=1) <= e.value.retry_at - before < timedelta(hours=1, minutes=1)


@pytest.mark.parametrize(
    ("headers", "minutes"),
    [
        ({"retry-after": "3600"}, 60),
        ({"retry-after": "Tue, 24 Nov 2026 12:45:00 GMT"}, 45),
        ({"x-ratelimit-remaining": "0", "x-ratelimit-reset": "{reset}"}, 50),
        ({"retry-after": "60", "x-ratelimit-remaining": "0", "x-ratelimit-reset": "{reset}"}, 50),
        ({"retry-after": "60", "x-ratelimit-remaining": "7", "x-ratelimit-reset": "{reset}"}, 1),
        ({"retry-after": "soon", "x-ratelimit-remaining": "0", "x-ratelimit-reset": "?"}, None),
        ({}, None),
    ],
)
def test_retry_at(headers: dict[str, str], minutes: int | None) -> None:
    now = datetime(2026, 11, 24, 12, tzinfo=UTC)
    reset = str(int((now + timedelta(minutes=50)).timestamp()))
    headers = {k: v.replace("{reset}", reset) for k, v in headers.items()}

    expected = None if minutes is None else now + timedelta(minutes=minutes)
    assert _retry_at(httpx.Response(429, headers=headers), now) == expected


def test_errors_carry_the_server_message(tmp_path: Path) -> None:
    server = FakeServer([httpx.Response(403, json={"message": "token lifetime too long"})])
    with pytest.raises(HttpError, match="token lifetime too long"):
        make_client(tmp_path, server).get_json(URL)


def test_post_sends_json_and_counts_against_the_budget(tmp_path: Path) -> None:
    server = FakeServer([httpx.Response(200, json={"id": 1}), httpx.Response(200, json={"id": 2})])
    client = make_client(tmp_path, server)

    assert client.post_json(URL + "/reviews", {"event": "COMMENT"}).body == {"id": 1}
    assert client.post_json(URL + "/reviews", {"event": "COMMENT"}).body == {"id": 2}

    assert [r.method for r in server.requests] == ["POST", "POST"]
    assert json.loads(server.requests[0].content) == {"event": "COMMENT"}
    assert "if-none-match" not in server.requests[1].headers
    assert client.requests_today() == {"api.github.com": 2}


def test_post_errors_carry_the_server_message(tmp_path: Path) -> None:
    server = FakeServer([httpx.Response(422, json={"message": "line must be part of the diff"})])
    with pytest.raises(HttpError, match="line must be part of the diff") as e:
        make_client(tmp_path, server).post_json(URL + "/reviews", {})
    assert e.value.status == 422
