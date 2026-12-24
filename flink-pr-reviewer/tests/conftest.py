import socket
import subprocess
from pathlib import Path

import pytest

from flink_reviewer.config import Config, load_config


@pytest.fixture(autouse=True)
def _no_network(monkeypatch: pytest.MonkeyPatch) -> None:
    """Fair-use principle: tests never touch the network. Use recorded fixtures."""

    def guard(*_args: object, **_kwargs: object) -> None:
        raise RuntimeError("Tests must not access the network; use recorded fixtures.")

    monkeypatch.setattr(socket.socket, "connect", guard)
    monkeypatch.setattr(socket.socket, "connect_ex", guard)
    monkeypatch.setattr(socket, "create_connection", guard)


def git(cwd: Path, *args: str) -> str:
    return subprocess.run(
        ["git", "-c", "user.name=t", "-c", "user.email=t@t", "-C", str(cwd), *args],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()


@pytest.fixture
def upstream(tmp_path: Path) -> tuple[Path, str, str]:
    """A local "apache/flink" with PR 5: (repo, base sha, head sha)."""
    repo = tmp_path / "upstream"
    repo.mkdir()
    git(repo, "init", "-q", "-b", "master")
    (repo / "A.java").write_text("class A {\n    int a;\n}\n")
    git(repo, "add", ".")
    git(repo, "commit", "-qm", "base")
    base = git(repo, "rev-parse", "HEAD")
    git(repo, "checkout", "-qb", "pr")
    (repo / "A.java").write_text("class A {\n    long a;\n    long b;\n}\n")
    git(repo, "commit", "-qam", "[FLINK-1] change")
    head = git(repo, "rev-parse", "HEAD")
    git(repo, "update-ref", "refs/pull/5/head", head)
    git(repo, "checkout", "-q", "master")
    return repo, base, head


@pytest.fixture
def config(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Config:
    """The default config with every path inside tmp_path/home."""
    home = tmp_path / "home"
    monkeypatch.setenv("FLINK_REVIEWER_HOME", str(home))
    (home / "config").mkdir(parents=True)
    root = Path(__file__).resolve().parents[1]
    (home / "config" / "default.toml").write_text((root / "config/default.toml").read_text())
    (home / "prompts" / "default").mkdir(parents=True)
    (home / "prompts" / "default" / "system.md").write_text("system prompt")
    config = load_config(include_local=False)
    # The built-in prompt above; tests that need a skill set one up themselves.
    return config.model_copy(update={"review": config.review.model_copy(update={"skill": ""})})
