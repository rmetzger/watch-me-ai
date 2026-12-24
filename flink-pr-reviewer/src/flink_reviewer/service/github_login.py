"""Sign in with GitHub, so that listed accounts can submit PRs for review.

The OAuth web flow with state and PKCE. No scope is requested: the token can
only read public data, is used once to ask GitHub who signed in, and is then
dropped. Two signed cookies hold all the state:

- the flow cookie lasts ten minutes and ties GitHub's redirect to the browser
  that started the sign-in;
- the session cookie holds the login and lasts a week. The allowlist is checked
  on every request, so removing an account works as soon as the web process is
  restarted.

The signing keys are derived from the client secret. Sessions survive a
restart, and rotating the secret signs everybody out.
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import ipaddress
import logging
import re
import secrets
import threading
import time
from collections.abc import Callable, Mapping
from typing import Any
from urllib.parse import urlencode, urlsplit

import jwt

from flink_reviewer.service.auth import AuthError, Identity

log = logging.getLogger(__name__)

AUTHORIZE_URL = "https://github.com/login/oauth/authorize"
TOKEN_URL = "https://github.com/login/oauth/access_token"
USER_URL = "https://api.github.com/user"
CALLBACK_PATH = "/auth/github/callback"

SESSION_S = 7 * 24 * 3600
_FLOW_S = 600
# Anyone can call the callback with made-up codes, and each one costs a request
# from the daily github.com budget. Cap the failures per client address, so one
# client can't use the budget up and lock everybody out.
_MAX_FAILURES = 5
_FAILURE_WINDOW_S = 3600
_LOGIN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_-]{0,99}$")


class SignInRequiredError(AuthError):
    """Nobody is signed in; signing in may help."""

    def __init__(self) -> None:
        super().__init__("Sign in with GitHub to submit a pull request.", 401)


class GitHubLogin:
    def __init__(
        self,
        client_id: str,
        client_secret: str,
        public_url: str,
        users: list[str],
        http_factory: Callable[[], Any],
        clock: Callable[[], float] = time.time,
    ) -> None:
        url = urlsplit(public_url)
        local = url.scheme == "http" and url.hostname in ("127.0.0.1", "localhost")
        if not (url.hostname and (url.scheme == "https" or local)) or url.path.strip("/"):
            raise ValueError(f"web.public_url must be https://<host>, not {public_url!r}")
        self._users = {u.strip().lower() for u in users if u.strip()}
        if not (client_id and client_secret and self._users):
            raise ValueError("a client ID, a client secret and at least one user are required")
        self._base = f"{url.scheme}://{url.netloc}"
        self._secure = url.scheme == "https"
        self._client_id = client_id
        self._client_secret = client_secret
        self._session_key = self._derive_key(b"session")
        self._flow_key = self._derive_key(b"flow")
        self._http_factory = http_factory
        self._http: Any = None
        self._http_lock = threading.Lock()  # HttpClient isn't thread-safe
        self._clock = clock
        self._failures: dict[str, list[float]] = {}  # client -> times, guarded by _http_lock

    # -- who is it ---------------------------------------------------------

    def identify(self, headers: Mapping[str, str]) -> Identity:
        login = self.signed_in(headers)
        if login is None:
            raise SignInRequiredError
        if login.lower() not in self._users:
            raise AuthError(f"The GitHub account {login} is not allowed to submit reviews.")
        return Identity(login)

    def signed_in(self, headers: Mapping[str, str]) -> str | None:
        """The GitHub login of the session, whether or not it may submit."""
        claims = self._read_cookie(headers, "session", self._session_key)
        return claims["login"] if claims else None

    # -- the OAuth flow ----------------------------------------------------

    def sign_in_url(self, pr: str) -> str:
        """Absolute, because the site may have been opened over plain HTTP and
        browsers drop the ``Secure`` cookies there."""
        return f"{self._base}/login" + (f"?{urlencode({'pr': pr})}" if pr else "")

    def start(self, pr: str) -> tuple[str, str]:
        """(GitHub URL to go to, flow cookie). ``pr`` is put back into the submit
        form after the sign-in."""
        state = secrets.token_urlsafe(32)
        verifier = secrets.token_urlsafe(48)
        challenge = base64.urlsafe_b64encode(hashlib.sha256(verifier.encode()).digest())
        query = {
            "client_id": self._client_id,
            "redirect_uri": self._base + CALLBACK_PATH,
            "state": state,
            "code_challenge": challenge.rstrip(b"=").decode(),
            "code_challenge_method": "S256",
        }
        flow = {"state": state, "verifier": verifier, "pr": pr}
        cookie = self._write_cookie("flow", self._flow_key, flow, _FLOW_S)
        return f"{AUTHORIZE_URL}?{urlencode(query)}", cookie

    def finish(self, headers: Mapping[str, str], query: Mapping[str, str]) -> tuple[str, str]:
        """Handle GitHub's redirect. Returns (session cookie, PR to prefill)."""
        flow = self._read_cookie(headers, "flow", self._flow_key)
        state = query.get("state", "")
        if flow is None or not hmac.compare_digest(state.encode(), flow["state"].encode()):
            raise AuthError("The sign-in expired or was started in another browser. Try again.")
        if query.get("error") == "access_denied":
            raise AuthError("The sign-in was cancelled on GitHub.")
        code = query.get("code")
        if not code:
            raise AuthError("GitHub did not complete the sign-in. Try again.")
        login = self._fetch_login(code, flow["verifier"], _client(headers))
        log.info("%s signed in", login)
        session = self._write_cookie("session", self._session_key, {"login": login}, SESSION_S)
        return session, flow["pr"]

    def clear_flow(self) -> str:
        return self._cookie("flow", "", 0)

    def clear_session(self) -> str:
        return self._cookie("session", "", 0)

    def _fetch_login(self, code: str, verifier: str, client: str) -> str:
        try:
            with self._http_lock:
                failures = self._recent_failures(client)
                if len(failures) >= _MAX_FAILURES:
                    raise AuthError("Too many failed sign-ins. Try again in an hour.", 429)
                failures.append(self._clock())  # taken back once GitHub accepts the code
                if self._http is None:
                    self._http = self._http_factory()
                answer = self._http.post_json(
                    TOKEN_URL,
                    {
                        "client_id": self._client_id,
                        "client_secret": self._client_secret,
                        "code": code,
                        "redirect_uri": self._base + CALLBACK_PATH,
                        "code_verifier": verifier,
                    },
                    headers={"Accept": "application/json"},
                ).body
                token = answer.get("access_token")
                if not token:
                    # GitHub reports a bad code or secret in the body of a 200.
                    log.warning("GitHub refused the sign-in: %s", answer.get("error"))
                    raise AuthError("GitHub refused the sign-in. Try again.", 502)
                failures.pop()
                user = self._http.get_json(
                    USER_URL,
                    headers={
                        "Accept": "application/vnd.github+json",
                        "Authorization": f"Bearer {token}",
                    },
                    store=False,
                ).body
            login = user["login"]
            if not _LOGIN.match(login):
                raise ValueError("unexpected login")
            return login
        except AuthError:
            raise
        except Exception as e:  # network, request budget, unexpected answer: fail closed
            log.warning("GitHub sign-in failed: %s: %s", type(e).__name__, e)
            raise AuthError("Could not reach GitHub to sign in. Try again later.", 503) from e

    def _recent_failures(self, client: str) -> list[float]:
        oldest = self._clock() - _FAILURE_WINDOW_S
        recent = {c: [t for t in times if t > oldest] for c, times in self._failures.items()}
        self._failures = {c: times for c, times in recent.items() if times}
        return self._failures.setdefault(client, [])

    # -- signed cookies ----------------------------------------------------

    def _derive_key(self, purpose: bytes) -> bytes:
        message = b"flink-pr-reviewer " + purpose
        return hmac.new(self._client_secret.encode(), message, hashlib.sha256).digest()

    def _cookie_name(self, name: str) -> str:
        # Browsers accept a __Host- cookie only from this exact host over HTTPS,
        # so other rmetzger.de subdomains can't plant one.
        return f"__Host-{name}" if self._secure else name

    def _cookie(self, name: str, value: str, max_age: int) -> str:
        # Lax, not Strict: the flow cookie must come back on GitHub's redirect.
        secure = "; Secure" if self._secure else ""
        return (
            f"{self._cookie_name(name)}={value}; Path=/; Max-Age={max_age}; "
            f"HttpOnly; SameSite=Lax{secure}"
        )

    def _write_cookie(self, name: str, key: bytes, claims: dict[str, str], max_age: int) -> str:
        expires = int(self._clock()) + max_age
        return self._cookie(
            name, jwt.encode({**claims, "expires": expires}, key, algorithm="HS256"), max_age
        )

    def _read_cookie(
        self, headers: Mapping[str, str], name: str, key: bytes
    ) -> dict[str, Any] | None:
        wanted = self._cookie_name(name)
        for part in headers.get("cookie", "").split(";"):
            found, _, value = part.strip().partition("=")
            if found != wanted:
                continue
            try:
                claims = jwt.decode(value, key, algorithms=["HS256"])
            except jwt.PyJWTError:
                return None
            return claims if claims["expires"] > self._clock() else None
        return None


def _client(headers: Mapping[str, str]) -> str:
    """The visitor's address as Cloudflare reports it. IPv6 is cut to the /64
    network, because one visitor usually has a whole one."""
    try:
        address = ipaddress.ip_address(headers.get("cf-connecting-ip", ""))
    except ValueError:
        return ""
    if address.version == 6:
        return str(ipaddress.ip_network((address, 64), strict=False))
    return str(address)
