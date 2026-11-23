from pathlib import Path

import pytest

from flink_reviewer.render.serve import SECURITY_HEADERS, SiteHandler
from flink_reviewer.render.site import build_site
from flink_reviewer.review.schema import Review, ReviewMeta, StoredComment

EVIL = "<script>alert(1)</script> [x](javascript:alert(1))"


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


def test_site_pages_and_escaping(tmp_path: Path) -> None:
    reviews = tmp_path / "reviews"
    write(reviews, make_review("a", "2026-11-01T00:00:00+00:00", body=f"Body {EVIL}"))
    write(reviews, make_review("c", "2026-11-02T00:00:00+00:00"))

    assert build_site(reviews, tmp_path / "site") == 2

    index = (tmp_path / "site/index.html").read_text()
    latest = (tmp_path / "site/pr/42/index.html").read_text()
    older = (tmp_path / "site/pr/42/aaaaaaaaaaaa.html").read_text()
    assert "pr/42/index.html" in index and "1 pull requests, 2 reviews" in index
    assert "cccccccccccc" in latest and "aaaaaaaaaaaa.html" in latest  # link to older review
    assert "<strong>bold</strong>" in latest
    assert "class='add'>+added &lt;b&gt;</span>" in latest
    for page in (index, latest, older):
        assert "<script" not in page and 'href="javascript:' not in page
        assert "href='javascript:" not in page


def test_rebuild_replaces_old_files(tmp_path: Path) -> None:
    (tmp_path / "site").mkdir()
    (tmp_path / "site/stale.html").write_text("old")

    build_site(tmp_path / "reviews", tmp_path / "site")

    assert not (tmp_path / "site/stale.html").exists()
    assert "No reviews yet" in (tmp_path / "site/index.html").read_text()


@pytest.fixture
def server(tmp_path: Path):
    """A built site with an empty subdirectory (handled in-process, no sockets)."""
    build_site(tmp_path / "reviews", tmp_path / "site")
    (tmp_path / "site/sub").mkdir()
    return tmp_path / "site"


def handle(site: Path, request: bytes) -> bytes:
    import io

    class FakeSocket:
        def __init__(self) -> None:
            self.out = io.BytesIO()

        def makefile(self, mode, *args, **kwargs):
            return io.BytesIO(request) if "r" in mode else self.out

        def sendall(self, data: bytes) -> None:
            self.out.write(data)

    sock = FakeSocket()

    class Handler(SiteHandler):
        def __init__(self, *a, **kw):
            super().__init__(*a, directory=str(site), **kw)

        def finish(self) -> None:
            self.wfile.flush()

    Handler(sock, ("127.0.0.1", 1), None)
    return sock.out.getvalue()


def test_server_headers_and_restrictions(server: Path) -> None:
    ok = handle(server, b"GET /index.html HTTP/1.0\r\n\r\n").decode()
    assert ok.startswith("HTTP/1.0 200")
    for name, value in SECURITY_HEADERS.items():
        assert f"{name}: {value}" in ok

    assert handle(server, b"GET /sub/ HTTP/1.0\r\n\r\n").startswith(b"HTTP/1.0 404")
    assert handle(server, b"GET /../../etc/passwd HTTP/1.0\r\n\r\n").startswith(b"HTTP/1.0 404")
    assert handle(server, b"POST /index.html HTTP/1.0\r\n\r\n").startswith(b"HTTP/1.0 405")
