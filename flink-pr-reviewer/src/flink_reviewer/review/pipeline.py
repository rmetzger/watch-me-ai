"""Review pipeline v1: context -> one deep-review pass -> anchor validation -> verdict.

The reviewer's input depends only on (snapshot, SHAs, variant), so reviews are
reproducible and usable for evaluation. Human review comments from the
snapshot are deliberately *not* shown to the model: they're the ground truth
for evaluation, and the bot should form its own opinion.
"""

from __future__ import annotations

import hashlib
import json
import re
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from flink_reviewer import __version__
from flink_reviewer.backends import AgentTask, Backend
from flink_reviewer.config import Config
from flink_reviewer.fetch.mirror import Mirror
from flink_reviewer.review.diff import DiffFile, excerpt, parse_diff, render_numbered
from flink_reviewer.review.schema import (
    ModelOutput,
    Review,
    ReviewMeta,
    StoredComment,
    UnanchoredComment,
    output_json_schema,
)

_JIRA_KEY = re.compile(r"\bFLINK-\d+\b")


class ReviewSkippedError(RuntimeError):
    """The PR is not reviewed (already reviewed at this commit, too large, ...)."""


def review_path(config: Config, number: int, head_sha: str) -> Path:
    return config.paths.reviews_dir / str(number) / f"{head_sha[:12]}.json"


def variant_hash(config: Config, prompt_dir: Path) -> str:
    """Identity of the reviewer setup: backend, models, review settings, prompts."""
    digest = hashlib.sha256()
    digest.update(config.backend.model_dump_json().encode())
    digest.update(config.models.model_dump_json().encode())
    digest.update(config.review.model_dump_json().encode())
    for path in sorted(prompt_dir.rglob("*.md")):
        digest.update(path.relative_to(prompt_dir).as_posix().encode())
        digest.update(path.read_bytes())
    return digest.hexdigest()[:16]


def build_prompt(snapshot: dict[str, Any], files: list[DiffFile], base_sha: str) -> str:
    pr = snapshot["pr"]
    jira = sorted(set(_JIRA_KEY.findall(pr["title"] + " " + pr["body"])))
    commits = "\n".join(
        f"- {c['sha'][:10]} {c['message'].splitlines()[0] if c['message'] else ''}"
        for c in snapshot["commits"]
    )
    file_list = "\n".join(
        f"- {f.path} (+{sum(ln.kind == '+' for h in f.hunks for ln in h.lines)}"
        f"/-{sum(ln.kind == '-' for h in f.hunks for ln in h.lines)})"
        for f in files
    )
    return f"""Review pull request {snapshot["repo"]}#{pr["number"]}.

<pr_metadata>
Title: {pr["title"]}
Author: {pr["author"]}
Base: {pr["base_ref"]} at {base_sha[:12]}, head: {pr["head_sha"][:12]}
JIRA: {", ".join(jira) or "none referenced"}
Labels: {", ".join(pr["labels"]) or "none"}
</pr_metadata>

<pr_description>
{pr["body"].strip() or "(empty)"}
</pr_description>

<commits>
{commits}
</commits>

<changed_files>
{file_list}
</changed_files>

<numbered_diff>
{render_numbered(files)}
</numbered_diff>

The working directory is the repository at the head commit. Explore it as
needed, then return your review in the required structured format."""


def review_pr(
    config: Config,
    snapshot: dict[str, Any],
    mirror: Mirror,
    backend: Backend,
    *,
    force: bool = False,
    allow_large: bool = False,
) -> tuple[Review, Path]:
    pr = snapshot["pr"]
    number, head_sha = pr["number"], pr["head_sha"]
    out_path = review_path(config, number, head_sha)
    if out_path.exists() and not force:
        raise ReviewSkippedError(
            f"PR {number} was already reviewed at {head_sha[:12]} ({out_path}); use --force"
        )

    mirror.ensure_pr(number, head_sha)
    base_sha = (
        mirror.merge_base(pr["base_sha"], head_sha)
        if mirror.has_commit(pr["base_sha"])
        else mirror.merge_base(f"refs/heads/{mirror.base_branch}", head_sha)
    )
    diff_text = mirror.diff(base_sha, head_sha, config.review.diff_context_lines)
    files = parse_diff(diff_text)

    changed = sum(f.changed_lines for f in files)
    if changed > config.budget.max_diff_lines and not allow_large:
        raise ReviewSkippedError(
            f"PR {number} changes {changed} lines (limit {config.budget.max_diff_lines}); "
            "use --allow-large"
        )

    prompt_dir = config.paths.prompts_dir / config.review.prompt_set
    worktree = mirror.checkout(head_sha, config.paths.cache_dir / "worktrees" / "review")
    task = AgentTask(
        system_prompt=(prompt_dir / "system.md").read_text(),
        prompt=build_prompt(snapshot, files, base_sha),
        workdir=worktree,
        schema=output_json_schema(),
        model=config.models.review,
        effort=config.review.effort,
        timeout_s=config.review.timeout_min * 60,
    )
    started_at = datetime.now(UTC)
    result = backend.run(task)
    output = ModelOutput.model_validate(result.output)

    anchors = {f.path: f.anchors for f in files}
    comments: list[StoredComment] = []
    unanchored: list[UnanchoredComment] = []
    for c in output.comments:
        if c.path not in anchors:
            unanchored.append(UnanchoredComment(**c.model_dump(), reason="file not in diff"))
        elif (c.side, c.line) not in anchors[c.path]:
            unanchored.append(UnanchoredComment(**c.model_dump(), reason="line not in diff"))
        else:
            comments.append(
                StoredComment(**c.model_dump(), excerpt=excerpt(files, c.path, c.side, c.line))
            )

    review = Review(
        repo=snapshot["repo"],
        pr=number,
        title=pr["title"],
        base_sha=base_sha,
        head_sha=head_sha,
        verdict=output.verdict,
        summary=output.summary,
        comments=comments,
        unanchored=unanchored,
        meta=ReviewMeta(
            tool_version=__version__,
            variant_hash=variant_hash(config, prompt_dir),
            backend=backend.name,
            model=result.model,
            effort=config.review.effort or "default",
            created_at=started_at.isoformat(timespec="seconds"),
            duration_s=round(result.duration_s, 1),
            num_turns=result.num_turns,
            cost_usd_estimate=result.cost_usd_estimate,
            usage=result.usage,
        ),
    )
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(review.model_dump_json(indent=2) + "\n")
    append_ledger(config, review, changed_lines=changed)
    return review, out_path


def append_ledger(config: Config, review: Review, *, changed_lines: int) -> None:
    total = review.meta.usage.get("total", {})
    entry = {
        "ts": review.meta.created_at,
        "kind": "review",
        "repo": review.repo,
        "pr": review.pr,
        "head_sha": review.head_sha,
        "variant": review.meta.variant_hash,
        "backend": review.meta.backend,
        "model": review.meta.model,
        "effort": review.meta.effort,
        "changed_lines": changed_lines,
        "input_tokens": total.get("input_tokens"),
        "cache_read_tokens": total.get("cache_read_input_tokens"),
        "cache_write_tokens": total.get("cache_creation_input_tokens"),
        "output_tokens": total.get("output_tokens"),
        "cost_usd_estimate": review.meta.cost_usd_estimate,
        "duration_s": review.meta.duration_s,
        "num_turns": review.meta.num_turns,
        "verdict": review.verdict,
        "comments": len(review.comments),
        "unanchored": len(review.unanchored),
    }
    ledger = config.paths.runs_dir / "ledger.jsonl"
    ledger.parent.mkdir(parents=True, exist_ok=True)
    with ledger.open("a") as f:
        f.write(json.dumps(entry) + "\n")
