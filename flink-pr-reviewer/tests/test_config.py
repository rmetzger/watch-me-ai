from pathlib import Path

import pytest
from pydantic import ValidationError

from flink_reviewer.config import ENV_CONFIG, load_config, project_root
from flink_reviewer.eval.models import load_variant


def test_default_config_is_complete_and_valid() -> None:
    config = load_config(include_local=False)

    assert config.upstream.repo == "apache/flink"
    assert config.backend.type == "claude-code"
    assert config.budget.author_followups_per_pr == 3


def test_default_reviewer_is_the_evaluated_variant() -> None:
    """The website presents the variant's eval results as the quality of its reviews."""
    config = load_config(include_local=False)
    variant = load_variant("multi-flink-opus-judge", root=project_root())

    assert config.review.skill == variant.skill_path
    assert config.models.review == variant.model
    assert config.models.verify == variant.judge_model
    assert config.review.effort == (variant.effort or "")
    assert (project_root() / config.review.skill / "judge.md").is_file()


def test_paths_are_resolved_against_project_root() -> None:
    config = load_config(include_local=False)

    assert config.paths.cache_dir == (project_root() / ".cache").resolve()
    assert config.paths.reviews_dir.is_absolute()


def test_override_is_deep_merged(tmp_path: Path) -> None:
    override = tmp_path / "override.toml"
    override.write_text('[budget]\nmax_reviews_per_day = 1\n[fair_use]\nuser_agent = "test"\n')

    config = load_config(override, include_local=False)

    assert config.budget.max_reviews_per_day == 1
    assert config.budget.author_followups_per_pr == 3  # untouched sibling key survives
    assert config.fair_use.user_agent == "test"
    assert "api.github.com" in config.fair_use.hosts


def test_override_from_environment(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    override = tmp_path / "override.toml"
    override.write_text("[budget]\nmax_diff_lines = 42\n")
    monkeypatch.setenv(ENV_CONFIG, str(override))

    assert load_config(include_local=False).budget.max_diff_lines == 42


def test_unknown_keys_are_rejected(tmp_path: Path) -> None:
    override = tmp_path / "typo.toml"
    override.write_text("[budget]\nmax_reviews_per_dya = 1\n")

    with pytest.raises(ValidationError):
        load_config(override, include_local=False)


def test_unknown_host_falls_back_to_default_policy() -> None:
    fair_use = load_config(include_local=False).fair_use

    assert fair_use.policy_for("example.org") == fair_use.default_host
    assert fair_use.policy_for("api.github.com") == fair_use.hosts["api.github.com"]


def test_network_is_blocked_in_tests() -> None:
    import socket

    with pytest.raises(RuntimeError, match="network"):
        socket.create_connection(("example.org", 443))
