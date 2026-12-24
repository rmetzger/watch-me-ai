"""Who may submit PRs for review.

``web.submit_auth`` picks the method. ``github`` is in ``github_login.py``.

With ``cloudflare-access``, Cloudflare Access sits in front of ``/submit``: it signs people in
and adds a signed JWT (``Cf-Access-Jwt-Assertion``) to every request it lets
through. As Cloudflare recommends, we verify that token here too (signature,
audience, issuer, expiry), so a missing or misconfigured Access policy fails
closed instead of open. The signing keys come from the team domain through the
shared HTTP client and are cached for an hour.

Header names are looked up in lower case.
"""

from __future__ import annotations

import os
import re
import threading
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any, Protocol

import jwt

from flink_reviewer.config import WebConfig

CLIENT_SECRET_ENV = "FLINK_REVIEWER_GITHUB_CLIENT_SECRET"
ACCESS_HEADER = "cf-access-jwt-assertion"
_TEAM_DOMAIN = re.compile(r"^[a-z0-9-]+\.cloudflareaccess\.com$")
_KEY_CACHE_S = 3600
_MIN_FORCED_REFRESH_S = 300


class AuthError(Exception):
    def __init__(self, message: str, status: int = 403) -> None:
        super().__init__(message)
        self.status = status


@dataclass(frozen=True)
class Identity:
    name: str  # GitHub login, email address (Cloudflare Access), or "local" (open mode)


class SubmitAuth(Protocol):
    def identify(self, headers: Mapping[str, str]) -> Identity:
        """The submitter, or AuthError."""
        ...


class OpenAuth:
    """Anyone may submit. Local development only."""

    def identify(self, headers: Mapping[str, str]) -> Identity:
        return Identity("local")


class DisabledAuth:
    def __init__(self, reason: str) -> None:
        self.reason = reason

    def identify(self, headers: Mapping[str, str]) -> Identity:
        raise AuthError(self.reason, 503)


JwksFetcher = Callable[[bool], dict[str, Any]]  # (force_refresh) -> JWKS document


class CloudflareAccessAuth:
    def __init__(
        self,
        team_domain: str,
        audiences: list[str],
        submitters: list[str],
        fetch_jwks: JwksFetcher,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if not _TEAM_DOMAIN.match(team_domain):
            raise ValueError(f"not a Cloudflare Access team domain: {team_domain!r}")
        if not audiences:
            raise ValueError("at least one Access audience (AUD tag) is required")
        self._issuer = f"https://{team_domain}"
        self._audiences = list(audiences)
        self._submitters = {s.strip().lower() for s in submitters if s.strip()}
        self._fetch_jwks = fetch_jwks
        self._clock = clock
        self._keys: dict[str, Any] = {}
        self._lock = threading.Lock()
        self._last_forced_refresh: float | None = None

    def identify(self, headers: Mapping[str, str]) -> Identity:
        token = headers.get(ACCESS_HEADER)
        if not token:
            raise AuthError(
                "Sign-in required. This page must be reached through Cloudflare Access.", 401
            )
        claims = self.verify(token)
        email = str(claims.get("email") or "").strip()
        if not email:
            raise AuthError("The Access token carries no email address.")
        if self._submitters and email.lower() not in self._submitters:
            raise AuthError(f"{email} is not allowed to submit reviews.")
        return Identity(email)

    def verify(self, token: str) -> dict[str, Any]:
        try:
            kid = jwt.get_unverified_header(token).get("kid")
        except jwt.PyJWTError as e:
            raise AuthError("Invalid Access token.") from e
        key = self._key(kid)
        try:
            return jwt.decode(
                token,
                key,
                algorithms=["RS256"],
                audience=self._audiences,
                issuer=self._issuer,
                leeway=30,
                options={"require": ["exp", "iat", "iss", "aud"]},
            )
        except jwt.PyJWTError as e:
            raise AuthError(f"Invalid Access token: {e}.") from e

    def _key(self, kid: Any) -> Any:
        with self._lock:
            if not self._keys:
                self._load(force=False)
            if kid not in self._keys and self._may_force_refresh():
                self._load(force=True)  # keys rotate; look again, but not too often
            if kid not in self._keys:
                raise AuthError("The Access token is signed with an unknown key.")
            return self._keys[kid]

    def _may_force_refresh(self) -> bool:
        now = self._clock()
        last = self._last_forced_refresh
        if last is not None and now - last < _MIN_FORCED_REFRESH_S:
            return False
        self._last_forced_refresh = now
        return True

    def _load(self, *, force: bool) -> None:
        try:
            document = self._fetch_jwks(force)
            keyset = jwt.PyJWKSet.from_dict({"keys": document.get("keys", [])})
        except Exception as e:  # network, budget, malformed keys: fail closed
            raise AuthError("Could not load the Cloudflare Access signing keys.", 503) from e
        self._keys = {k.key_id: k.key for k in keyset.keys if k.key_id}


def make_auth(web: WebConfig, http_factory: Callable[[], Any]) -> SubmitAuth:
    """The configured submit authentication. ``http_factory`` returns the shared
    HTTP client (only called once keys are needed)."""
    if web.submit_auth == "open":
        return OpenAuth()
    if web.submit_auth == "github":
        return _github_login(web, http_factory)
    team_domain = web.access_team_domain.strip().lower().removeprefix("https://").rstrip("/")
    if not team_domain or not web.access_audiences:
        return DisabledAuth(
            "Submitting is disabled: Cloudflare Access is not configured "
            "(web.access_team_domain and web.access_audiences)."
        )
    url = f"https://{team_domain}/cdn-cgi/access/certs"
    client: list[Any] = []

    def fetch_jwks(force: bool) -> dict[str, Any]:
        if not client:
            client.append(http_factory())
        return client[0].get_json(url, max_age_s=None if force else _KEY_CACHE_S).body

    return CloudflareAccessAuth(team_domain, web.access_audiences, web.submitters, fetch_jwks)


def _github_login(web: WebConfig, http_factory: Callable[[], Any]) -> SubmitAuth:
    from flink_reviewer.service.github_login import GitHubLogin

    client_id = web.github_client_id.strip()
    client_secret = os.environ.get(CLIENT_SECRET_ENV, "").strip()
    users = [u for u in web.github_users if u.strip()]
    settings = {
        "web.github_client_id": client_id,
        "web.github_users": users,
        CLIENT_SECRET_ENV: client_secret,
    }
    missing = [name for name, value in settings.items() if not value]
    if missing:
        return DisabledAuth(
            f"Submitting is disabled: GitHub sign-in is not configured ({', '.join(missing)})."
        )
    return GitHubLogin(client_id, client_secret, web.public_url, users, http_factory)
