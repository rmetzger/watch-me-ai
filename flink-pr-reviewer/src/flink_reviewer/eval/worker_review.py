"""Run an eval sample through the worker's own review code.

The other pipelines give the model a commit and git. This one builds the prompt the
worker builds for a PR and uses the worker's backend, so its scores describe the
reviews on the website.
"""

from __future__ import annotations

import subprocess
from pathlib import Path

from flink_reviewer.backends import Backend, make_backend
from flink_reviewer.config import load_config
from flink_reviewer.eval.backends import EvalResult, TokenUsage
from flink_reviewer.eval.models import VariantConfig
from flink_reviewer.git_worktree import CommitInfo
from flink_reviewer.review.diff import parse_diff
from flink_reviewer.review.pipeline import build_prompt, run_reviewer
from flink_reviewer.review.schema import ModelOutput


def render_output(output: ModelOutput) -> str:
    comments = [
        f"## [{c.severity}] `{c.path}:{c.line}`\n\n{c.body.strip()}" for c in output.comments
    ]
    return "\n\n".join([output.summary.strip(), *comments])


def run_worker_review(
    *,
    root: Path,
    skill_path: Path,
    variant: VariantConfig,
    commit: CommitInfo,
    workdir: Path,
    repeat: int,
    backend: Backend | None = None,
) -> EvalResult:
    config = load_config(root=root, include_local=False)
    review = config.review.model_copy(
        update={"skill": str(skill_path), "effort": variant.effort or ""}
    )
    models = config.models.model_copy(
        update={"review": variant.model, "verify": variant.judge_model or ""}
    )
    paths = config.paths.model_copy(
        update={"cache_dir": config.paths.cache_dir / "eval-worker" / f"r{repeat}"}
    )
    config = config.model_copy(update={"review": review, "models": models, "paths": paths})
    diff = subprocess.run(
        [
            "git", "-C", str(workdir), "diff", "--no-color", "--no-ext-diff",
            f"-U{review.diff_context_lines}", "--find-renames", commit.parent_sha, commit.sha,
        ],
        check=True, capture_output=True,
    ).stdout.decode("utf-8", errors="replace")  # fmt: skip
    snapshot = {
        "repo": config.upstream.repo,
        "pr": {
            "number": 0,
            "title": commit.subject,
            "body": commit.body,
            "author": "unknown",
            "labels": [],
            "base_ref": config.upstream.base_branch,
            "head_sha": commit.sha,
        },
        "commits": [{"sha": commit.sha, "message": commit.subject}],
    }
    result = run_reviewer(
        config,
        build_prompt(snapshot, parse_diff(diff), commit.parent_sha),
        workdir,
        backend or make_backend(config),
    )
    total = result.usage.get("total", {})
    return EvalResult(
        text=render_output(ModelOutput.model_validate(result.output)),
        structured_output=result.output,
        usage=TokenUsage(
            **{name: int(total.get(name, 0)) for name in TokenUsage.__dataclass_fields__}
        ),
        model_usage=result.usage.get("by_model", {}),
        reported_cost_usd=result.cost_usd_estimate,
        duration_s=result.duration_s,
    )
