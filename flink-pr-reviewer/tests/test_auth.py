import time

import jwt
import pytest
from cryptography.hazmat.primitives.asymmetric import rsa
from jwt.algorithms import RSAAlgorithm

from flink_reviewer.config import load_config
from flink_reviewer.service.auth import (
    ACCESS_HEADER,
    AuthError,
    CloudflareAccessAuth,
    DisabledAuth,
    OpenAuth,
    make_auth,
)

TEAM = "example.cloudflareaccess.com"
AUD = "aud-tag"
KEY = rsa.generate_private_key(public_exponent=65537, key_size=2048)
OTHER_KEY = rsa.generate_private_key(public_exponent=65537, key_size=2048)


def jwks(*pairs) -> dict:
    keys = []
    for kid, private in pairs:
        jwk = RSAAlgorithm.to_jwk(private.public_key(), as_dict=True)
        keys.append({**jwk, "kid": kid, "alg": "RS256", "use": "sig"})
    return {"keys": keys, "public_cert": {}, "public_certs": []}


def token(key=KEY, kid="k1", **claims) -> str:
    now = int(time.time())
    payload = {
        "aud": [AUD],
        "iss": f"https://{TEAM}",
        "email": "Robert@Example.org",
        "iat": now,
        "exp": now + 600,
        **claims,
    }
    return jwt.encode(payload, key, algorithm="RS256", headers={"kid": kid})


class Fetcher:
    def __init__(self, document: dict) -> None:
        self.document = document
        self.calls: list[bool] = []

    def __call__(self, force: bool) -> dict:
        self.calls.append(force)
        if isinstance(self.document, Exception):
            raise self.document
        return self.document


def make(fetcher: Fetcher, submitters=(), clock=lambda: 1000.0) -> CloudflareAccessAuth:
    return CloudflareAccessAuth(TEAM, [AUD], list(submitters), fetcher, clock=clock)


def test_valid_token_identifies_the_submitter() -> None:
    fetcher = Fetcher(jwks(("k1", KEY)))
    auth = make(fetcher, submitters=["robert@example.org"])

    assert auth.identify({ACCESS_HEADER: token()}).name == "Robert@Example.org"
    assert auth.identify({ACCESS_HEADER: token()}).name == "Robert@Example.org"
    assert fetcher.calls == [False]  # keys are cached


@pytest.mark.parametrize(
    ("bad_token", "status"),
    [
        (None, 401),
        ("not a jwt", 403),
        (token(aud=["other"]), 403),
        (token(iss="https://evil.cloudflareaccess.com"), 403),
        (token(exp=int(time.time()) - 3600), 403),
        (token(key=OTHER_KEY), 403),  # right kid, wrong signature
        (token(email=""), 403),
        (jwt.encode({"aud": AUD}, None, algorithm="none", headers={"kid": "k1"}), 403),
    ],
)
def test_invalid_tokens_are_refused(bad_token, status: int) -> None:
    auth = make(Fetcher(jwks(("k1", KEY))))
    headers = {ACCESS_HEADER: bad_token} if bad_token else {}

    with pytest.raises(AuthError) as e:
        auth.identify(headers)
    assert e.value.status == status


def test_submitter_allowlist() -> None:
    auth = make(Fetcher(jwks(("k1", KEY))), submitters=["someone@example.org"])

    with pytest.raises(AuthError, match="not allowed"):
        auth.identify({ACCESS_HEADER: token()})


def test_unknown_key_refreshes_keys_at_most_every_five_minutes() -> None:
    fetcher = Fetcher(jwks(("k1", KEY)))
    now = [1000.0]
    auth = make(fetcher, clock=lambda: now[0])

    for _ in range(2):
        with pytest.raises(AuthError, match="unknown key"):
            auth.identify({ACCESS_HEADER: token(kid="k2")})
    assert fetcher.calls == [False, True]

    fetcher.document = jwks(("k1", KEY), ("k2", OTHER_KEY))  # rotated
    now[0] += 301
    assert auth.identify({ACCESS_HEADER: token(key=OTHER_KEY, kid="k2")})
    assert fetcher.calls == [False, True, True]


def test_key_fetch_failure_fails_closed() -> None:
    auth = make(Fetcher(RuntimeError("network down")))

    with pytest.raises(AuthError) as e:
        auth.identify({ACCESS_HEADER: token()})
    assert e.value.status == 503


def test_make_auth_modes(config) -> None:
    def http():
        raise AssertionError("not needed")

    assert isinstance(make_auth(config.web, http), DisabledAuth)  # default: not configured
    assert isinstance(
        make_auth(config.web.model_copy(update={"submit_auth": "open"}), http), OpenAuth
    )
    configured = config.web.model_copy(
        update={"access_team_domain": f"https://{TEAM}/", "access_audiences": [AUD]}
    )
    assert isinstance(make_auth(configured, http), CloudflareAccessAuth)
    with pytest.raises(ValueError):
        make_auth(configured.model_copy(update={"access_team_domain": "evil.example"}), http)


def test_default_config_fails_closed() -> None:
    web = load_config(include_local=False).web
    assert web.submit_auth == "cloudflare-access" and not web.access_audiences
