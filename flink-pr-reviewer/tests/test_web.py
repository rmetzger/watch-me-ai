import hashlib
import io
import json
from datetime import UTC, datetime
from pathlib import Path
from urllib.parse import urlencode

import pytest

from flink_reviewer.config import Config
from flink_reviewer.review.schema import ContextRef, Review, ReviewMeta, StoredComment
from flink_reviewer.service import pages
from flink_reviewer.service.auth import AuthError, Identity, OpenAuth
from flink_reviewer.service.queue import Queue
from flink_reviewer.service.web import (
    SECURITY_HEADERS,
    Request,
    Response,
    ReviewStore,
    WebApp,
    _Handler,
)
from flink_reviewer.service.worker import HEARTBEAT_KEY, STATE_KEY

EVIL = "<script>alert(1)</script> [x](javascript:alert(1))"
NOW = datetime(2026, 11, 24, 12, tzinfo=UTC)
SECRET = b"s" * 32


def make_review(head: str, created: str, body: str = "Fix it.") -> Review:
    return Review(
        repo="apache/flink",
        pr=42,
        title=f"Title {EVIL}",
        base_sha="b" * 40,
        head_sha=head * 40,
        verdict="REQUEST_CHANGES",
        summary=f"Summary **bold** {EVIL}",
        comments=[
            StoredComment(
                path="src/A.java",
                line=3,
                side="RIGHT",
                severity="blocking",
                category="correctness",
                body=body,
                confidence=0.9,
                excerpt=" ctx\n+added <b>\n-removed",
            )
        ],
        meta=ReviewMeta(
            tool_version="0",
            variant_hash="v",
            backend="fake",
            model="m",
            effort="high",
            created_at=created,
            duration_s=1,
            cost_usd_estimate=0.5,
        ),
    )


def write(reviews_dir: Path, review: Review) -> None:
    path = reviews_dir / str(review.pr) / f"{review.head_sha[:12]}.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(review.model_dump_json())


class FakeAuth:
    """Signed in as alice, unless a test sets ``error``."""

    def __init__(self) -> None:
        self.error: AuthError | None = None

    def identify(self, headers) -> Identity:
        if self.error:
            raise self.error
        return Identity("alice@example.org")


@pytest.fixture
def queue(config: Config) -> Queue:
    return Queue(config.paths.state_dir / "queue.sqlite3", clock=lambda: NOW)


@pytest.fixture
def auth() -> FakeAuth:
    return FakeAuth()


@pytest.fixture
def app(config: Config, queue: Queue, auth: FakeAuth) -> WebApp:
    write(config.paths.reviews_dir, make_review("a", "2026-11-01T00:00:00+00:00", f"Body {EVIL}"))
    write(config.paths.reviews_dir, make_review("c", "2026-11-02T00:00:00+00:00"))
    store = ReviewStore(config.paths.reviews_dir)
    return WebApp(config, queue, store, auth, clock=lambda: NOW, secret=SECRET)


def get(app: WebApp, target: str) -> tuple[int, str, dict]:
    response = app.handle(Request("GET", target, {}))
    return response.status, response.body.decode(), response.headers


def post(app: WebApp, form: dict, headers: dict | None = None):
    """POST the form like a browser on the same site; a header set to None is left out."""
    base = {
        "content-type": "application/x-www-form-urlencoded",
        "origin": "https://reviews.example.org",
        "host": "reviews.example.org",
    }
    merged = {k: v for k, v in {**base, **(headers or {})}.items() if v is not None}
    return app.handle(Request("POST", "/submit", merged, urlencode(form).encode()))


def csrf(app: WebApp) -> str:
    _, html, _ = get(app, "/submit")
    marker = 'name="csrf" value="'
    start = html.index(marker) + len(marker)
    return html[start : html.index('"', start)]


def assert_safe(html: str) -> None:
    assert "<script" not in html
    assert 'href="javascript:' not in html and "href='javascript:" not in html


def test_index_and_review_pages_escape_untrusted_content(app: WebApp) -> None:
    status, index, _ = get(app, "/")
    assert status == 200
    assert "/pr/42/" in index and "1 pull requests, 2 reviews" in index
    assert 'http-equiv="refresh"' not in index  # nothing in progress

    status, latest, _ = get(app, "/pr/42/")
    assert status == 200
    assert "cccccccccccc" in latest and "/pr/42/aaaaaaaaaaaa" in latest  # link to older review
    assert "<strong>bold</strong>" in latest
    assert "class='add'>+added &lt;b&gt;</span>" in latest
    assert "/submit?pr=42" in latest

    status, older, _ = get(app, "/pr/42/aaaaaaaaaaaa")
    assert status == 200 and "Body &lt;script&gt;" in older
    for page in (index, latest, older):
        assert_safe(page)

    assert get(app, "/pr/42/ffffffffffff")[0] == 404
    assert get(app, "/pr/43/")[0] == 404
    assert get(app, "/pr/../../etc/passwd")[0] == 404
    assert get(app, "/nothing")[0] == 404


def test_queued_pr_shows_status_and_refreshes(app: WebApp, queue: Queue) -> None:
    queue.submit("apache/flink", 7, "x")
    job, _ = queue.submit("apache/flink", 42, "x")

    _, review_html, _ = get(app, "/pr/42/")
    assert "Queued for review, position 2" in review_html
    assert 'http-equiv="refresh"' in review_html

    _, pending, _ = get(app, "/pr/7/")
    assert "Queued for review, position 1" in pending

    _, index, _ = get(app, "/")
    assert "In progress" in index and 'http-equiv="refresh"' in index

    queue.claim_next()
    queue.claim_next()
    queue.finish(job.id, "failed", f"Broke {EVIL}")
    _, failed, _ = get(app, "/pr/42/")
    assert "Latest request: failed" in failed and "Broke &lt;script&gt;" in failed
    assert 'http-equiv="refresh"' not in failed


def test_queue_page_shows_worker_and_budget(app: WebApp, queue: Queue, config: Config) -> None:
    _, html, _ = get(app, "/queue")
    assert "Offline" in html and "Nothing has finished yet" in html
    assert "No pull requests are waiting" in html

    queue.set_meta(HEARTBEAT_KEY, NOW.isoformat())
    queue.set_meta(STATE_KEY, "reviewing #42")
    job, _ = queue.submit("apache/flink", 42, "secret-submitter@example.org")
    queue.claim_next()
    queue.finish(job.id, "done", "Changes needed, 1 comment", head_sha="c" * 40, title=EVIL)
    ledger = config.paths.runs_dir / "ledger.jsonl"
    ledger.parent.mkdir(parents=True, exist_ok=True)
    ledger.write_text(json.dumps({"kind": "review", "ts": NOW.isoformat()}) + "\n")

    _, html, _ = get(app, "/queue")
    assert "Reviewing #42." in html
    assert "Reviews started today: 1 of 100;" in html
    assert "Last completed review: <span" in html
    assert get(app, "/status")[1] == html
    assert "/pr/42/cccccccccccc" in html
    assert "secret-submitter" not in html  # submitters aren't public
    assert_safe(html)


def test_queue_page_shows_all_waiting_jobs(app: WebApp, queue: Queue) -> None:
    for pr in range(1001, 1101):
        queue.submit("apache/flink", pr, "x")

    _, html, _ = get(app, "/queue")
    assert all(f">#{pr}</a>" in html for pr in range(1001, 1101))


@pytest.mark.parametrize(
    ("state", "label", "sentence"),
    [
        ("idle", "Running", "Ready for the next pull request."),
        ("stopped", "Offline", "wait until it is back"),
        (
            "paused until 14:00 UTC (model usage limit reached)",
            "Paused",
            "Paused until 14:00 UTC (model usage limit reached).",
        ),
    ],
)
def test_status_page_system_state(app: WebApp, queue: Queue, state, label, sentence) -> None:
    queue.set_meta(HEARTBEAT_KEY, NOW.isoformat())
    queue.set_meta(STATE_KEY, state)

    _, html, _ = get(app, "/status")
    assert f">{label}</span>" in html and sentence in html


def test_status_page_separates_running_and_waiting(app: WebApp, queue: Queue) -> None:
    running, _ = queue.submit("apache/flink", 7, "x")
    queue.submit("apache/flink", 42, "x")
    queue.claim_next()
    queue.describe(running.id, f"Running {EVIL}", "d" * 40)

    _, html, _ = get(app, "/status")
    in_review, _, rest = html.partition("<h2>Queue</h2>")
    waiting, _, _ = rest.partition("<h2>Recently finished</h2>")
    assert "#7</a>" in in_review and "Running &lt;script&gt;" in in_review
    # The title of a waiting PR comes from its earlier review.
    assert "<td>1</td>" in waiting and "#42</a>" in waiting and "Title &lt;script&gt;" in waiting
    assert "#7</a>" not in waiting
    assert_safe(html)


def test_submit_form_requires_sign_in(app: WebApp, auth: FakeAuth) -> None:
    auth.error = AuthError("Sign-in required.", 401)

    status, html, _ = get(app, "/submit")
    assert status == 401 and "Sign-in required." in html
    assert post(app, {"pr": "1"}).status == 401


def test_submit_form_prefills_escaped_value(app: WebApp) -> None:
    status, html, headers = get(app, '/submit?pr="><b>x')
    assert status == 200 and "Signed in as alice@example.org" in html
    assert 'value="&quot;&gt;&lt;b&gt;x"' in html
    assert headers["Cache-Control"] == "no-store"


def test_submit_queues_and_redirects(app: WebApp, queue: Queue) -> None:
    response = post(
        app,
        {"pr": "https://github.com/apache/flink/pull/30022", "csrf": csrf(app), "force": "1"},
    )

    assert response.status == 303 and response.headers["Location"] == "/pr/30022/"
    job = queue.latest_for_pr("apache/flink", 30022)
    assert job.status == "queued" and job.force and not job.allow_large
    assert job.requested_by == "alice@example.org"


@pytest.mark.parametrize(
    ("form", "headers", "status", "text"),
    [
        ({"pr": "1", "csrf": "wrong"}, {}, 403, "form expired"),
        ({"pr": "1"}, {"origin": "https://evil.example"}, 403, "Cross-site"),
        ({"pr": "1"}, {"origin": "null"}, 403, "Cross-site"),
        ({"pr": "1"}, {"sec-fetch-site": "cross-site"}, 403, "Cross-site"),
        ({"pr": "1"}, {"sec-fetch-site": "same-site"}, 403, "Cross-site"),
        ({"pr": "https://github.com/other/repo/pull/1"}, {}, 400, "only apache/flink"),
        ({"pr": "1"}, {"content-type": "text/plain"}, 415, "Unsupported"),
    ],
)
def test_submit_refusals(app: WebApp, queue: Queue, form, headers, status, text) -> None:
    response = post(app, {"csrf": csrf(app), **form}, headers)

    assert response.status == status
    assert text in response.body.decode()
    assert queue.active() == []


def test_submit_trusts_sec_fetch_site_over_rewritten_host(app: WebApp, queue: Queue) -> None:
    # A proxy that rewrites Host must not break same-origin posts from current browsers.
    headers = {"host": "localhost:8080", "sec-fetch-site": "same-origin"}

    assert post(app, {"pr": "5", "csrf": csrf(app)}, headers).status == 303
    assert queue.latest_for_pr("apache/flink", 5).status == "queued"


def test_submit_when_queue_is_full(app: WebApp, config: Config, queue: Queue) -> None:
    for n in range(config.web.max_queued):
        queue.submit("apache/flink", 1000 + n, "x")

    response = post(app, {"pr": "1", "csrf": csrf(app)})

    assert response.status == 503 and "queue is full" in response.body.decode()


def test_other_routes(app: WebApp) -> None:
    status, css, _ = get(app, "/style.css")
    assert status == 200 and "--accent" in css
    assert get(app, "/healthz")[0] == 200
    assert app.handle(Request("POST", "/queue", {})).status == 405
    assert app.handle(Request("DELETE", "/", {})).status == 405


def test_stylesheet_address_changes_with_its_content(app: WebApp) -> None:
    url = f"/style.css?v={hashlib.sha256(pages.CSS.encode()).hexdigest()[:12]}"
    for target in ("/", "/quality", "/status", "/pr/1/", "/nothing-here"):
        assert f'<link rel="stylesheet" href="{url}">' in get(app, target)[1]

    assert "immutable" in get(app, url)[2]["Cache-Control"]
    for other in ("/style.css", "/style.css?v=000000000000"):
        status, css, headers = get(app, other)
        assert status == 200 and css == pages.CSS
        assert headers["Cache-Control"] == "no-store"


def test_open_mode_identity(config: Config, queue: Queue) -> None:
    app = WebApp(config, queue, ReviewStore(config.paths.reviews_dir), OpenAuth(), secret=SECRET)
    assert "Signed in as local" in get(app, "/submit")[1]


# -- through the HTTP handler (in-process, no sockets) ----------------------


def raw(app: WebApp, request: bytes) -> bytes:
    class FakeSocket:
        def __init__(self) -> None:
            self.out = io.BytesIO()

        def makefile(self, mode, *args, **kwargs):
            return io.BytesIO(request) if "r" in mode else self.out

        def sendall(self, data: bytes) -> None:
            self.out.write(data)

        def settimeout(self, timeout: float) -> None:
            pass

    sock = FakeSocket()
    handler = type("H", (_Handler,), {"app": app, "finish": lambda self: self.wfile.flush()})
    handler(sock, ("127.0.0.1", 1), None)
    return sock.out.getvalue()


def test_handler_headers_and_limits(app: WebApp) -> None:
    ok = raw(app, b"GET / HTTP/1.0\r\n\r\n").decode()
    assert ok.startswith("HTTP/1.0 200")
    for name, value in SECURITY_HEADERS.items():
        assert f"{name}: {value}" in ok

    head = raw(app, b"HEAD / HTTP/1.0\r\n\r\n")
    assert head.startswith(b"HTTP/1.0 200") and head.endswith(b"\r\n\r\n")

    too_big = b"POST /submit HTTP/1.0\r\nContent-Length: 100000\r\n\r\n"
    assert raw(app, too_big).startswith(b"HTTP/1.0 413")
    chunked = b"POST /submit HTTP/1.0\r\nTransfer-Encoding: chunked\r\n\r\n"
    assert raw(app, chunked).startswith(b"HTTP/1.0 411")
    assert raw(app, b"PUT / HTTP/1.0\r\n\r\n").startswith(b"HTTP/1.0 501")


def test_handler_posts_form(app: WebApp, queue: Queue) -> None:
    body = urlencode({"pr": "#77", "csrf": csrf(app)}).encode()
    request = (
        b"POST /submit HTTP/1.0\r\nHost: reviews.example.org\r\n"
        b"Origin: https://reviews.example.org\r\n"
        b"Content-Type: application/x-www-form-urlencoded\r\n"
        b"Content-Length: " + str(len(body)).encode() + b"\r\n\r\n" + body
    )

    response = raw(app, request).decode()

    assert response.startswith("HTTP/1.0 303") and "Location: /pr/77/" in response
    assert queue.latest_for_pr("apache/flink", 77).status == "queued"


def test_handler_sends_every_cookie(app: WebApp, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(app, "handle", lambda _: Response(303, cookies=["a=1", "b=2"]))

    response = raw(app, b"GET / HTTP/1.0\r\n\r\n").decode()

    assert "Set-Cookie: a=1\r\n" in response and "Set-Cookie: b=2\r\n" in response


def test_review_page_names_the_ticket_it_used(app: WebApp, config: Config) -> None:
    review = make_review("c", "2026-11-05T00:00:00+00:00")
    meta = {"context": [ContextRef(name="FLINK-1", url="https://jira/1")]}
    meta["context_missing"] = [f"FLIP-2{EVIL}"]
    write(
        config.paths.reviews_dir,
        review.model_copy(update={"meta": review.meta.model_copy(update=meta)}),
    )

    _, html, _ = get(app, "/pr/42/")
    assert "also read <a href='https://jira/1'>FLINK-1</a>" in html
    assert "couldn't load FLIP-2&lt;script&gt;" in html
    assert_safe(html)
