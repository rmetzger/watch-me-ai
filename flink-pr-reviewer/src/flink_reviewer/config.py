"""Configuration loading.

`config/default.toml` holds every default. Overrides are merged on top, in order:
`config/local.toml` (git-ignored, if present), then an explicit file passed by the
caller or named by the ``FLINK_REVIEWER_CONFIG`` environment variable.
"""

from __future__ import annotations

import os
import tomllib
from pathlib import Path
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict

ENV_HOME = "FLINK_REVIEWER_HOME"
ENV_CONFIG = "FLINK_REVIEWER_CONFIG"


class _Strict(BaseModel):
    """Base model that rejects unknown keys, so typos in config files fail loudly."""

    model_config = ConfigDict(extra="forbid", frozen=True)


class UpstreamConfig(_Strict):
    repo: str
    git_url: str
    base_branch: str


class BackendConfig(_Strict):
    type: Literal["claude-code"]
    claude_code_bin: str


class ModelsConfig(_Strict):
    triage: str
    review: str
    verify: str


class BudgetConfig(_Strict):
    max_reviews_per_day: int
    max_reviews_per_month: int
    max_diff_lines: int
    author_followups_per_pr: int


class ReviewConfig(_Strict):
    prompt_set: str
    skill: str
    effort: str
    timeout_min: int
    diff_context_lines: int
    ticket_context: bool


class WebConfig(_Strict):
    host: str
    port: int
    submit_auth: Literal["github", "cloudflare-access", "open"]
    public_url: str
    github_client_id: str
    github_users: list[str]
    access_team_domain: str
    access_audiences: list[str]
    submitters: list[str]
    max_queued: int


class WorkerConfig(_Strict):
    poll_interval_s: float
    max_attempts: int
    retry_after_min: float


class PostConfig(_Strict):
    note: str
    project_url: str


class HostPolicy(_Strict):
    min_interval_s: float
    daily_request_budget: int


class FairUseConfig(_Strict):
    user_agent: str
    git_fetch_interval_min: int
    jira_ttl_days: int
    flip_ttl_days: int
    default_host: HostPolicy
    hosts: dict[str, HostPolicy]

    def policy_for(self, host: str) -> HostPolicy:
        return self.hosts.get(host, self.default_host)


class PathsConfig(_Strict):
    cache_dir: Path
    data_dir: Path
    reviews_dir: Path
    runs_dir: Path
    prompts_dir: Path
    state_dir: Path

    def resolved(self, root: Path) -> PathsConfig:
        return PathsConfig(
            **{
                name: (root / value.expanduser()).resolve()
                for name, value in self.model_dump().items()
            }
        )


class Config(_Strict):
    upstream: UpstreamConfig
    backend: BackendConfig
    models: ModelsConfig
    review: ReviewConfig
    budget: BudgetConfig
    fair_use: FairUseConfig
    web: WebConfig
    worker: WorkerConfig
    post: PostConfig
    paths: PathsConfig


def project_root() -> Path:
    """The flink-pr-reviewer/ directory (overridable with FLINK_REVIEWER_HOME)."""
    env = os.environ.get(ENV_HOME)
    if env:
        return Path(env).resolve()
    return Path(__file__).resolve().parents[2]


def _deep_merge(base: dict[str, Any], override: dict[str, Any]) -> dict[str, Any]:
    merged = dict(base)
    for key, value in override.items():
        if isinstance(value, dict) and isinstance(merged.get(key), dict):
            merged[key] = _deep_merge(merged[key], value)
        else:
            merged[key] = value
    return merged


def _read_toml(path: Path) -> dict[str, Any]:
    with path.open("rb") as f:
        return tomllib.load(f)


def load_config(
    override: Path | None = None,
    *,
    root: Path | None = None,
    include_local: bool = True,
) -> Config:
    root = root or project_root()
    data = _read_toml(root / "config" / "default.toml")

    local = root / "config" / "local.toml"
    if include_local and local.is_file():
        data = _deep_merge(data, _read_toml(local))

    if override is None and os.environ.get(ENV_CONFIG):
        override = Path(os.environ[ENV_CONFIG])
    if override is not None:
        data = _deep_merge(data, _read_toml(override))

    config = Config.model_validate(data)
    return config.model_copy(update={"paths": config.paths.resolved(root)})
