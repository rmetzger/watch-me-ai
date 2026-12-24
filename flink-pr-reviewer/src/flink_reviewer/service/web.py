"""The review website: reviews, queue status and the submit form.

Runs as `flink-reviewer web`, bound to localhost; the Cloudflare Tunnel is the
public entry point. The web process never calls a model. It reads stored
reviews and the queue, and adds jobs to the queue. Its only outbound requests
are for signing people in (GitHub, or the Cloudflare Access signing keys).

Routes (anything else is 404):
  GET  /                  latest review per PR, work in progress
  GET  /pr/<n>/           latest review of a PR, or its queue status
  GET  /pr/<n>/<sha12>    the review of one commit
  GET  /status            running, queued and finished jobs, worker state, limits
                          (/queue is the old address)
  GET  /quality           the review skill and its eval results
  GET  /quality/<bug>     one bug of the eval set
  GET  /submit            submit form (signed-in, allowed accounts)
  POST /submit            queue a review (same, plus a CSRF token)
  GET  /login             go to GitHub to sign in      (GitHub sign-in only,
  GET  /auth/github/callback  come back from GitHub     like the next two)
  POST /logout            sign out
  GET  /style.css, /healthz
"""

from __future__ import annotations

import hashlib
import hmac
import logging
import re
import secrets
import threading
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlencode, urlsplit

from pydantic import ValidationError

from flink_reviewer.budget import review_budget
from flink_reviewer.config import Config, project_root
from flink_reviewer.prs import parse_pr_ref
from flink_reviewer.review.schema import Review
from flink_reviewer.service import pages, quality_pages
from flink_reviewer.service.auth import AuthError, DisabledAuth, Identity, SubmitAuth, make_auth
from flink_reviewer.service.github_login import (
    CALLBACK_PATH,
    GitHubLogin,
    SignInRequiredError,
)
from flink_reviewer.service.quality import QualityStore
from flink_reviewer.service.queue import Queue, QueueFullError, open_queue
from flink_reviewer.service.worker import worker_status

log = logging.getLogger(__name__)

MAX_BODY_BYTES = 8 * 1024

SECURITY_HEADERS = {
    "Content-Security-Policy": (
        "default-src 'none'; style-src 'self'; img-src 'self'; "
        "base-uri 'none'; form-action 'self'; frame-ancestors 'none'"
    ),
    "X-Content-Type-Options": "nosniff",
    "X-Frame-Options": "DENY",
    # same-origin, not no-referrer: with no-referrer, browsers send "Origin: null"
    # on form posts, and the origin check below would refuse them.
    "Referrer-Policy": "same-origin",
    "X-Robots-Tag": "noindex",
}

_PR_PATH = re.compile(r"^/pr/(\d{1,7})/?(?:([0-9a-f]{7,40})|index\.html)?$")
_BUG_PATH = re.compile(r"^/quality/(FLINK-\d{1,6})$")
_HTML = "text/html; charset=utf-8"


@dataclass(frozen=True)
class Request:
    method: str
    target: str  # raw request target: path and query
    headers: Mapping[str, str]  # lower-case names
    body: bytes = b""


@dataclass
class Response:
    status: int
    body: bytes = b""
    content_type: str = _HTML
    headers: dict[str, str] = field(default_factory=dict)
    cookies: list[str] = field(default_factory=list)  # Set-Cookie values


class ReviewStore:
    """The stored reviews (``reviews/<pr>/<sha>.json``), re-read only when a
    file changes."""

    def __init__(self, reviews_dir: Path) -> None:
        self._dir = reviews_dir
        self._cache: dict[Path, tuple[tuple[int, int], Review]] = {}
        self._lock = threading.Lock()

    def all(self) -> list[Review]:
        with self._lock:
            current: dict[Path, tuple[tuple[int, int], Review]] = {}
            for path in self._dir.glob("*/*.json"):
                try:
                    stat = path.stat()
                except FileNotFoundError:
                    continue
                stamp = (stat.st_mtime_ns, stat.st_size)
                cached = self._cache.get(path)
                if cached and cached[0] == stamp:
                    current[path] = cached
                    continue
                try:
                    current[path] = (stamp, Review.model_validate_json(path.read_text()))
                except (OSError, ValidationError) as e:
                    log.warning("skipping unreadable review %s: %s", path, e)
            self._cache = current
            return [review for _, review in current.values()]

    def for_pr(self, pr: int) -> list[Review]:
        """Reviews of one PR, newest first."""
        reviews = [r for r in self.all() if r.pr == pr]
        return sorted(reviews, key=lambda r: r.meta.created_at, reverse=True)


def _now() -> datetime:
    return datetime.now(UTC)


class WebApp:
    def __init__(
        self,
        config: Config,
        queue: Queue,
        store: ReviewStore,
        auth: SubmitAuth,
        *,
        clock: Callable[[], datetime] = _now,
        secret: bytes | None = None,
        quality: QualityStore | None = None,
    ) -> None:
        self._config = config
        self._repo = config.upstream.repo
        self._queue = queue
        self._store = store
        self._quality = quality or QualityStore(project_root())
        self._auth = auth
        self._github = auth if isinstance(auth, GitHubLogin) else None
        self._clock = clock
        self._secret = secret or secrets.token_bytes(32)

    def handle(self, request: Request) -> Response:
        try:
            return self._route(request)
        except Exception:
            log.exception("error handling %s %s", request.method, request.target)
            return self._page(
                500, pages.error_page("Server error", "Something went wrong. Try again later.")
            )

    # -- routing -----------------------------------------------------------

    def _route(self, req: Request) -> Response:
        target = urlsplit(req.target)
        path = target.path
        if req.method == "POST":
            if path == "/submit":
                return self._submit(req)
            if path == "/logout" and self._github:
                return self._logout(req, self._github)
            return Response(405, b"Method not allowed\n", "text/plain", {"Allow": "GET, HEAD"})
        if req.method not in ("GET", "HEAD"):
            return Response(405, b"Method not allowed\n", "text/plain", {"Allow": "GET, HEAD"})

        if path in ("/", "/index.html"):
            return self._index()
        if path == "/quality":
            return self._page(200, quality_pages.quality_page(self._quality.get(), self._config))
        if bug := _BUG_PATH.match(path):
            return self._bug(bug.group(1))
        if path in ("/status", "/queue"):
            return self._status()
        if path == "/submit":
            return self._submit_form(req, parse_qs(target.query))
        if path == "/login" and self._github:
            return self._login(self._github, parse_qs(target.query))
        if path == CALLBACK_PATH and self._github:
            return self._login_callback(req, self._github, parse_qs(target.query))
        if path == "/style.css":
            return self._css(parse_qs(target.query))
        if path == "/healthz":
            return Response(200, b"ok\n", "text/plain; charset=utf-8")
        match = _PR_PATH.match(path)
        if match:
            return self._pr(int(match.group(1)), match.group(2))
        return self._not_found("There is no page at this address.")

    # -- pages -------------------------------------------------------------

    def _css(self, query: dict[str, list[str]]) -> Response:
        # Any other version is an old page or a guess, and gets the current styles
        # under the wrong address, so nobody may cache that.
        current = query.get("v") == [pages.CSS_VERSION]
        cache = "public, max-age=31536000, immutable" if current else "no-store"
        return Response(
            200, pages.CSS.encode(), "text/css; charset=utf-8", {"Cache-Control": cache}
        )

    def _index(self) -> Response:
        now = self._clock()
        reviews = self._store.all()
        note = quality_pages.index_note(reviews, self._quality.get().headline)
        return self._page(200, pages.index_page(reviews, self._queue.active(), now, note))

    def _pr(self, number: int, sha: str | None) -> Response:
        now = self._clock()
        versions = self._store.for_pr(number)
        job = self._queue.latest_for_pr(self._repo, number)
        position = self._queue.position(job) if job else 0
        if sha:
            review = next((v for v in versions if v.head_sha.startswith(sha)), None)
            if review is None:
                return self._not_found(f"No review of #{number} at commit {sha}.")
            return self._page(200, self._review_html(review, versions, job, position, now))
        if versions:
            return self._page(200, self._review_html(versions[0], versions, job, position, now))
        if job:
            return self._page(200, pages.pending_page(self._repo, job, position, now))
        return self._not_found(f"#{number} hasn't been reviewed yet.")

    def _review_html(self, review: Review, versions, job, position: int, now: datetime) -> str:
        score = self._quality.get().headline
        return pages.review_page(
            review, versions, job, position, now, quality_pages.review_note(review, score)
        )

    def _bug(self, bug: str) -> Response:
        quality = self._quality.get()
        result = quality.result(bug)
        if result is None:
            return self._not_found(f"{bug} isn't in the eval set.")
        return self._page(
            200, quality_pages.bug_page(result, quality.truth.get(bug), quality.labels.get(bug))
        )

    def _status(self) -> Response:
        now = self._clock()
        budget = review_budget(
            self._config.paths.runs_dir / "ledger.jsonl", self._config.budget, now
        )
        status = worker_status(self._queue, now)
        return self._page(
            200,
            pages.status_page(
                self._queue.overview(),
                self._queue.stats(timedelta(days=7)),
                budget,
                status,
                {r.pr: r.title for r in self._store.all()},
                now,
            ),
        )

    def _submit_form(self, req: Request, query: dict[str, list[str]]) -> Response:
        value = (query.get("pr") or [""])[0][:200]
        try:
            identity = self._auth.identify(req.headers)
        except AuthError as e:
            return self._refused(req, e, value)
        return self._form(200, identity, value=value)

    def _submit(self, req: Request) -> Response:
        try:
            identity = self._auth.identify(req.headers)
        except AuthError as e:
            return self._refused(req, e)
        if not _same_origin(req.headers):
            return self._page(403, pages.error_page("Cannot submit", "Cross-site request refused."))
        content_type = req.headers.get("content-type", "").split(";")[0].strip().lower()
        if content_type != "application/x-www-form-urlencoded":
            return Response(415, b"Unsupported form encoding\n", "text/plain")
        try:
            form = parse_qs(req.body.decode("utf-8"), max_num_fields=10)
        except (UnicodeDecodeError, ValueError):
            return Response(400, b"Malformed form\n", "text/plain")

        value = (form.get("pr") or [""])[0][:200]
        token = (form.get("csrf") or [""])[0]
        if not hmac.compare_digest(token, self._csrf_token(identity)):
            return self._form(
                403, identity, value=value, error="The form expired. Please submit it again."
            )
        try:
            number = parse_pr_ref(value, self._repo)
        except ValueError as e:
            return self._form(400, identity, value=value, error=str(e))
        try:
            job, created = self._queue.submit(
                self._repo,
                number,
                identity.name,
                force=form.get("force") == ["1"],
                allow_large=form.get("allow_large") == ["1"],
                max_queued=self._config.web.max_queued,
            )
        except QueueFullError as e:
            return self._form(503, identity, value=value, error=f"{e}. Try again later.")
        log.info(
            "job %s: #%s %s by %s", job.id, number, "queued" if created else "already queued",
            identity.name,
        )  # fmt: skip
        return Response(303, headers={"Location": f"/pr/{number}/"})

    # -- GitHub sign-in ----------------------------------------------------

    def _login(self, github: GitHubLogin, query: dict[str, list[str]]) -> Response:
        url, cookie = github.start((query.get("pr") or [""])[0][:200])
        return Response(
            303, headers={"Location": url, "Cache-Control": "no-store"}, cookies=[cookie]
        )

    def _login_callback(
        self, req: Request, github: GitHubLogin, query: dict[str, list[str]]
    ) -> Response:
        try:
            session, pr = github.finish(req.headers, {k: v[0] for k, v in query.items()})
        except AuthError as e:
            response = self._page(
                e.status, pages.sign_in_page("Not signed in", str(e), github.sign_in_url(""))
            )
            response.headers["Cache-Control"] = "no-store"
            response.cookies.append(github.clear_flow())
            return response
        location = "/submit" + (f"?{urlencode({'pr': pr})}" if pr else "")
        return Response(
            303,
            headers={"Location": location, "Cache-Control": "no-store"},
            cookies=[session, github.clear_flow()],
        )

    def _logout(self, req: Request, github: GitHubLogin) -> Response:
        if not _same_origin(req.headers):
            return self._page(403, pages.error_page("Cannot sign out", "Cross-site request."))
        return Response(303, headers={"Location": "/"}, cookies=[github.clear_session()])

    # -- helpers -----------------------------------------------------------

    def _refused(self, req: Request, error: AuthError, pr: str = "") -> Response:
        """Why someone can't submit, with a way to sign in or switch accounts."""
        if self._github and isinstance(error, SignInRequiredError):
            html = pages.sign_in_page(
                "Submit a pull request", str(error), self._github.sign_in_url(pr)
            )
        else:
            signed_in = bool(self._github and self._github.signed_in(req.headers))
            html = pages.error_page("Cannot submit", str(error), sign_out=signed_in)
        response = self._page(error.status, html)
        response.headers["Cache-Control"] = "no-store"
        return response

    def _form(self, status: int, identity: Identity, *, value: str, error: str | None = None):
        html = pages.submit_page(
            identity=identity.name,
            csrf_token=self._csrf_token(identity),
            repo=self._repo,
            max_diff_lines=self._config.budget.max_diff_lines,
            value=value,
            error=error,
            sign_out=self._github is not None,
        )
        response = self._page(status, html)
        response.headers["Cache-Control"] = "no-store"
        return response

    def _csrf_token(self, identity: Identity) -> str:
        return hmac.new(self._secret, identity.name.encode(), hashlib.sha256).hexdigest()

    def _not_found(self, message: str) -> Response:
        return self._page(404, pages.error_page("Not found", message))

    @staticmethod
    def _page(status: int, html: str) -> Response:
        return Response(status, html.encode(), _HTML, {"Cache-Control": "no-cache"})


def _same_origin(headers: Mapping[str, str]) -> bool:
    """Refuse cross-site form posts (defence in depth next to the CSRF token).

    Current browsers send ``Sec-Fetch-Site``, which no proxy rewrites, so it is
    checked first. Older ones are checked by comparing ``Origin`` with ``Host``.
    """
    site = headers.get("sec-fetch-site")
    if site is not None:
        return site in ("same-origin", "none")
    origin = headers.get("origin")
    if origin is None:
        return True  # very old client: the CSRF token still protects
    parts = urlsplit(origin)
    host = headers.get("host", "").lower()
    return parts.scheme in ("http", "https") and bool(host) and parts.netloc.lower() == host


# -- HTTP server -----------------------------------------------------------


class _Handler(BaseHTTPRequestHandler):
    server_version = "flink-pr-reviewer"
    timeout = 30
    app: WebApp  # set by make_server

    def version_string(self) -> str:
        return self.server_version

    def do_GET(self) -> None:
        self._serve()

    def do_HEAD(self) -> None:
        self._serve()

    def do_POST(self) -> None:
        self._serve()

    def _serve(self) -> None:
        headers = {name.lower(): value for name, value in self.headers.items()}
        body = b""
        if self.command == "POST":
            if "transfer-encoding" in headers:
                self._send(Response(411, b"Length required\n", "text/plain"))
                return
            try:
                length = int(headers.get("content-length", "0"))
            except ValueError:
                length = -1
            if not 0 <= length <= MAX_BODY_BYTES:
                self._send(Response(413, b"Request too large\n", "text/plain"))
                return
            body = self.rfile.read(length)
        self._send(self.app.handle(Request(self.command, self.path, headers, body)))

    def _send(self, response: Response) -> None:
        self.send_response(response.status)
        all_headers = {
            **SECURITY_HEADERS,
            "Content-Type": response.content_type,
            "Content-Length": str(len(response.body)),
            **response.headers,
        }
        for name, value in all_headers.items():
            self.send_header(name, value)
        for cookie in response.cookies:
            self.send_header("Set-Cookie", cookie)
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(response.body)


def make_server(app: WebApp, host: str, port: int) -> ThreadingHTTPServer:
    handler = type("Handler", (_Handler,), {"app": app})
    server = ThreadingHTTPServer((host, port), handler)
    server.daemon_threads = True
    return server


def serve(config: Config) -> None:
    from flink_reviewer.fetch.http import HttpClient

    auth = make_auth(config.web, lambda: HttpClient(config.fair_use, config.paths.cache_dir))
    if config.web.submit_auth == "open":
        log.warning("submit_auth = open: anyone who can reach this server can queue reviews")
    if isinstance(auth, DisabledAuth):
        log.warning(auth.reason)
    app = WebApp(config, open_queue(config), ReviewStore(config.paths.reviews_dir), auth)
    server = make_server(app, config.web.host, config.web.port)
    log.info("serving on http://%s:%s", config.web.host, config.web.port)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
