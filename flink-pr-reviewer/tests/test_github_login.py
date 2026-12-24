import base64
import hashlib
import json
from urllib.parse import parse_qs, urlencode, urlsplit

import httpx
import pytest

from flink_reviewer.config import Config
from flink_reviewer.fetch.http import HttpClient
from flink_reviewer.service.auth import CLIENT_SECRET_ENV, DisabledAuth, make_auth
from flink_reviewer.service.github_login import SESSION_S, GitHubLogin
from flink_reviewer.service.queue import Queue, open_queue
from flink_reviewer.service.web import Request, Response, ReviewStore, WebApp

SITE = "https://reviews.example.org"


class FakeGitHub:
    """The two GitHub endpoints. The code is the login it signs in."""

    def __init__(self) -> None:
        self.requests: list[httpx.Request] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        if request.url.path == "/login/oauth/access_token":
            code = json.loads(request.content)["code"]
            if code == "down":
                raise httpx.ConnectError("no route")
            if code == "bad":
                return httpx.Response(200, json={"error": "bad_verification_code"})
            return httpx.Response(200, json={"access_token": f"token-{code}"})
        login = request.headers["authorization"].removeprefix("Bearer token-")
        return httpx.Response(200, json={"login": login}, headers={"etag": '"same"'})


class Clock:
    now = 1_000_000.0

    def __call__(self) -> float:
        return self.now


class Browser:
    """Keeps cookies between requests to the app."""

    def __init__(self, app: WebApp) -> None:
        self.app = app
        self.cookies: dict[str, str] = {}

    def request(self, method: str, target: str, body: str = "", **headers: str) -> Response:
        headers = {
            "cookie": "; ".join(f"{k}={v}" for k, v in self.cookies.items()),
            "content-type": "application/x-www-form-urlencoded",
            "sec-fetch-site": "same-origin",
            **{k.replace("_", "-"): v for k, v in headers.items()},
        }
        response = self.app.handle(Request(method, target, headers, body.encode()))
        for cookie in response.cookies:
            pair, *attributes = cookie.split("; ")
            name, _, value = pair.partition("=")
            assert name.startswith("__Host-")
            assert {"Path=/", "HttpOnly", "SameSite=Lax", "Secure"} <= set(attributes)
            if "Max-Age=0" in attributes:
                self.cookies.pop(name, None)
            else:
                self.cookies[name] = value
        return response

    def get(self, target: str) -> Response:
        return self.request("GET", target)

    def start(self, target: str = "/login") -> dict[str, str]:
        """Start a sign-in; returns the parameters sent to GitHub."""
        response = self.get(target)
        assert response.status == 303
        url = urlsplit(response.headers["Location"])
        assert (url.netloc, url.path) == ("github.com", "/login/oauth/authorize")
        return {k: v[0] for k, v in parse_qs(url.query).items()}

    def callback(self, **query: str) -> Response:
        return self.get(f"/auth/github/callback?{urlencode(query)}")

    def sign_in(self, login: str, target: str = "/login") -> Response:
        return self.callback(code=login, state=self.start(target)["state"])


@pytest.fixture
def github() -> FakeGitHub:
    return FakeGitHub()


@pytest.fixture
def clock() -> Clock:
    return Clock()


@pytest.fixture
def queue(config: Config) -> Queue:
    return open_queue(config)


def make_app(config: Config, queue: Queue, github: FakeGitHub, clock: Clock, **kwargs) -> WebApp:
    def http() -> HttpClient:
        return HttpClient(
            config.fair_use,
            config.paths.cache_dir,
            transport=httpx.MockTransport(github),
            sleep=lambda _s: None,
        )

    login = GitHubLogin(
        **{
            "client_id": "client",
            "client_secret": "hush",
            "public_url": SITE,
            "users": ["Alice"],
            "http_factory": http,
            "clock": clock,
            **kwargs,
        }
    )
    return WebApp(config, queue, ReviewStore(config.paths.reviews_dir), login)


@pytest.fixture
def app(config: Config, queue: Queue, github: FakeGitHub, clock: Clock) -> WebApp:
    return make_app(config, queue, github, clock)


@pytest.fixture
def browser(app: WebApp) -> Browser:
    return Browser(app)


def test_sign_in_then_submit(browser: Browser, queue: Queue, github: FakeGitHub) -> None:
    page = browser.get("/submit?pr=42")
    assert page.status == 401 and f'href="{SITE}/login?pr=42"' in page.body.decode()

    sent = browser.start("/login?pr=42")
    assert sent["client_id"] == "client" and "scope" not in sent
    assert sent["redirect_uri"] == f"{SITE}/auth/github/callback"
    back = browser.callback(code="alice", state=sent["state"])
    assert back.status == 303 and back.headers["Location"] == "/submit?pr=42"
    assert list(browser.cookies) == ["__Host-session"]  # the flow cookie is gone

    exchange = json.loads(github.requests[0].content)
    assert exchange["client_secret"] == "hush"
    digest = hashlib.sha256(exchange["code_verifier"].encode()).digest()
    assert base64.urlsafe_b64encode(digest).rstrip(b"=").decode() == sent["code_challenge"]

    form = browser.get("/submit?pr=42")
    html = form.body.decode()
    assert form.status == 200 and "Signed in as alice" in html and "Sign out" in html
    csrf = html.split('name="csrf" value="')[1].split('"')[0]
    posted = browser.request("POST", "/submit", urlencode({"pr": "42", "csrf": csrf}))
    assert posted.status == 303 and queue.latest_for_pr("apache/flink", 42).requested_by == "alice"


def test_reading_needs_no_sign_in(browser: Browser) -> None:
    assert browser.get("/").status == 200
    assert browser.get("/queue").status == 200


def test_account_not_on_the_list(browser: Browser, queue: Queue) -> None:
    browser.sign_in("mallory")

    page = browser.get("/submit")
    assert page.status == 403
    assert "mallory is not allowed" in page.body.decode() and "Sign out" in page.body.decode()
    assert browser.request("POST", "/submit", "pr=1").status == 403
    assert queue.active() == []


def test_each_sign_in_asks_github_who_it_is(app: WebApp, config: Config) -> None:
    # The HTTP cache is keyed by URL: one person's /user answer must never be
    # stored, or served to the next.
    for login in ("alice", "mallory"):
        browser = Browser(app)
        browser.sign_in(login)
        assert login in browser.get("/submit").body.decode()
    cached = [p.read_text() for p in config.paths.cache_dir.rglob("*.json")]
    assert not any(s in text for text in cached for s in ("alice", "mallory", "token-"))


def test_sign_out(browser: Browser) -> None:
    browser.sign_in("alice")
    assert browser.request("POST", "/logout", sec_fetch_site="cross-site").status == 403
    assert browser.get("/submit").status == 200

    assert browser.request("POST", "/logout").status == 303
    assert browser.get("/submit").status == 401


def test_callback_must_match_the_browser_that_started(
    app: WebApp, browser: Browser, github: FakeGitHub
) -> None:
    state = browser.start()["state"]

    assert Browser(app).callback(code="alice", state=state).status == 403
    assert browser.callback(code="alice", state="other").status == 403
    assert github.requests == [] and browser.get("/submit").status == 401


def test_flow_and_session_expire(browser: Browser, clock: Clock) -> None:
    state = browser.start()["state"]
    clock.now += 601
    assert browser.callback(code="alice", state=state).status == 403

    browser.sign_in("alice")
    clock.now += SESSION_S - 1
    assert browser.get("/submit").status == 200
    clock.now += 1
    assert browser.get("/submit").status == 401


@pytest.mark.parametrize(
    ("query", "status", "text"),
    [
        ({"error": "access_denied"}, 403, "cancelled"),
        ({"error": "<script>"}, 403, "did not complete"),
        ({"code": "bad"}, 502, "refused"),
        ({"code": "down"}, 503, "Could not reach GitHub"),
        ({"code": "<b>"}, 503, "Could not reach GitHub"),  # not a possible login
    ],
)
def test_failed_sign_ins(browser: Browser, query: dict, status: int, text: str) -> None:
    response = browser.callback(state=browser.start()["state"], **query)

    assert response.status == status and text in response.body.decode()
    assert "<script" not in response.body.decode()
    assert browser.cookies == {}


def test_failed_sign_ins_are_capped_per_client(
    browser: Browser, github: FakeGitHub, clock: Clock
) -> None:
    def sign_in(code: str, ip: str) -> int:
        target = f"/auth/github/callback?{urlencode({'code': code, 'state': state})}"
        return browser.request("GET", target, cf_connecting_ip=ip).status

    for i in range(5):
        state = browser.start()["state"]
        assert sign_in("bad", f"2001:db8::{i}") == 502
    asked = len(github.requests)

    state = browser.start()["state"]
    assert sign_in("alice", "2001:db8::99") == 429  # same /64
    assert len(github.requests) == asked
    for _ in range(6):  # another client; successes don't count
        state = browser.start()["state"]
        assert sign_in("alice", "203.0.113.7") == 303

    clock.now += 3600
    state = browser.start()["state"]
    assert sign_in("alice", "2001:db8::99") == 303


def test_forged_and_swapped_cookies(
    browser: Browser, config: Config, queue: Queue, github: FakeGitHub, clock: Clock
) -> None:
    browser.start()
    browser.cookies["__Host-session"] = browser.cookies["__Host-flow"]
    assert browser.get("/submit").status == 401

    other = Browser(make_app(config, queue, github, clock, client_secret="rotated"))
    other.sign_in("alice")
    browser.cookies = other.cookies
    assert browser.get("/submit").status == 401


def test_sessions_survive_a_restart_but_not_removal_from_the_list(
    browser: Browser, config: Config, queue: Queue, github: FakeGitHub, clock: Clock
) -> None:
    browser.sign_in("alice")

    browser.app = make_app(config, queue, github, clock)
    assert browser.get("/submit").status == 200
    browser.app = make_app(config, queue, github, clock, users=["bob"])
    assert browser.get("/submit").status == 403


def test_make_auth(config: Config, monkeypatch: pytest.MonkeyPatch) -> None:
    def http():
        raise AssertionError("no request needed yet")

    def web(**update):
        settings = {"submit_auth": "github", "github_client_id": "c", "github_users": ["alice"]}
        return config.web.model_copy(update={**settings, **update})

    monkeypatch.delenv(CLIENT_SECRET_ENV, raising=False)
    assert isinstance(make_auth(web(), http), DisabledAuth)
    monkeypatch.setenv(CLIENT_SECRET_ENV, "hush")
    assert isinstance(make_auth(web(), http), GitHubLogin)
    assert isinstance(make_auth(web(github_users=[" "]), http), DisabledAuth)
    assert isinstance(make_auth(web(github_client_id=""), http), DisabledAuth)
    make_auth(web(public_url="http://127.0.0.1:8080"), http)
    for url in ("http://reviews.example.org", "reviews.example.org", f"{SITE}/sub"):
        with pytest.raises(ValueError):
            make_auth(web(public_url=url), http)
