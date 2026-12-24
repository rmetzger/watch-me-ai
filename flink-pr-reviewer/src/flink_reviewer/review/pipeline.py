"""Review pipeline: context -> review -> anchor validation -> verdict.

The review is one agent with a prompt or skill file, or, if ``review.skill`` is a
directory, several specialists and a judge (``multi_agent.py``).

The reviewer's input depends only on (snapshot, SHAs, variant), so reviews are
reproducible and usable for evaluation. Human review comments from the
snapshot are deliberately *not* shown to the model: they're the ground truth
for evaluation, and the bot should form its own opinion.
"""

from __future__ import annotations

import fcntl
import hashlib
import json
import re
from collections.abc import Iterator
from contextlib import AbstractContextManager, contextmanager
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Literal

from flink_reviewer import __version__
from flink_reviewer.backends import AgentResult, AgentTask, Backend
from flink_reviewer.config import Config, project_root
from flink_reviewer.fetch.context import PrContext, load_context
from flink_reviewer.fetch.mirror import Mirror
from flink_reviewer.review.diff import DiffFile, excerpt, parse_diff, render_numbered
from flink_reviewer.review.multi_agent import run_multi_agent
from flink_reviewer.review.schema import (
    ContextRef,
    ModelOutput,
    Review,
    ReviewMeta,
    StoredComment,
    UnanchoredComment,
    output_json_schema,
)

_JIRA_KEY = re.compile(r"\bFLINK-\d+\b")
SKILL_MARKER = "{{SKILL}}"
# Tags that structure the prompt. Tickets and FLIPs must not be able to close them.
_PROMPT_TAG = re.compile(
    r"<(?=/?(?:jira_ticket|flip|pr_metadata|pr_description|commits|changed_files|"
    r"numbered_diff|specialist_reports)\b)"
)


class ReviewSkippedError(RuntimeError):
    """The PR is not reviewed. ``reason``: "reviewed" (this commit already was)
    or "too-large" (the diff exceeds the size limit)."""

    def __init__(self, message: str, reason: Literal["reviewed", "too-large"]) -> None:
        super().__init__(message)
        self.reason = reason


@contextmanager
def file_lock(path: Path) -> Iterator[None]:
    """Exclusive lock between processes on this machine while the block runs."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        try:
            yield
        finally:
            fcntl.flock(lock, fcntl.LOCK_UN)


def review_lock(cache_dir: Path) -> AbstractContextManager[None]:
    """One review at a time per cache directory: reviews share one worktree, so
    the worker and a manual `flink-reviewer review` must not overlap."""
    return file_lock(cache_dir / "review.lock")


def review_path(config: Config, number: int, head_sha: str) -> Path:
    return config.paths.reviews_dir / str(number) / f"{head_sha[:12]}.json"


def variant_hash(config: Config, prompt_dir: Path) -> str:
    """Identity of the reviewer setup: backend, models, review settings, prompts,
    and the skill if one is set."""
    digest = hashlib.sha256()
    digest.update(config.backend.model_dump_json().encode())
    digest.update(config.models.model_dump_json().encode())
    digest.update(config.review.model_dump_json().encode())
    for path in sorted(prompt_dir.rglob("*.md")):
        digest.update(path.relative_to(prompt_dir).as_posix().encode())
        digest.update(path.read_bytes())
    if config.review.skill:
        digest.update(skill_hash(skill_path(config)).encode())
    return digest.hexdigest()[:16]


def skill_path(config: Config) -> Path:
    """``review.skill`` is relative to the flink-pr-reviewer/ directory, like the
    other repo paths, so the variant hash is the same on every machine."""
    return project_root() / config.review.skill


def skill_hash(path: Path) -> str:
    """Hash of a skill file, or of all Markdown files in a skill directory."""
    if not path.is_dir():
        return hashlib.sha256(path.read_bytes()).hexdigest()[:12]
    digest = hashlib.sha256()
    for file in sorted(path.rglob("*.md")):
        digest.update(file.relative_to(path).as_posix().encode() + b"\0")
        digest.update(file.read_bytes() + b"\0")
    return digest.hexdigest()[:12]


def system_prompt(config: Config, prompt_dir: Path) -> str:
    """``system.md`` of the prompt set, or ``skill.md`` with the skill inserted."""
    if not config.review.skill:
        return (prompt_dir / "system.md").read_text()
    return _insert_skill(prompt_dir / "skill.md", skill_path(config).read_text())


def _insert_skill(wrapper_file: Path, skill: str) -> str:
    wrapper = wrapper_file.read_text()
    if SKILL_MARKER not in wrapper:
        raise ValueError(f"{wrapper_file} has no {SKILL_MARKER} marker")
    return wrapper.replace(SKILL_MARKER, skill.strip())


def run_reviewer(
    config: Config,
    prompt: str,
    workdir: Path,
    backend: Backend,
    context: PrContext | None = None,
) -> AgentResult:
    """The model part of a review; the output matches ``ModelOutput``."""
    prompt_dir = config.paths.prompts_dir / config.review.prompt_set
    timeout_s = config.review.timeout_min * 60
    # How to use the ticket and FLIP, only for reviews that have one.
    has_context = bool(context and context.documents)
    guide = f"\n{(prompt_dir / 'context.md').read_text()}" if has_context else ""
    if config.review.skill and skill_path(config).is_dir():
        return run_multi_agent(
            backend,
            skill_dir=skill_path(config),
            specialist_prompt=lambda skill: _insert_skill(prompt_dir / "specialist.md", skill),
            judge_prompt=lambda skill: _insert_skill(prompt_dir / "skill.md", skill) + guide,
            prompt=prompt,
            workdir=workdir,
            model=config.models.review,
            judge_model=config.models.verify,
            effort=config.review.effort,
            timeout_s=timeout_s,
            cache_dir=config.paths.cache_dir / "review-stages",
            extra_specialists=(
                {"intent": (prompt_dir / "intent.md").read_text().strip()} if has_context else None
            ),
        )
    return backend.run(
        AgentTask(
            system_prompt=system_prompt(config, prompt_dir) + guide,
            prompt=prompt,
            workdir=workdir,
            schema=output_json_schema(),
            model=config.models.review,
            effort=config.review.effort,
            timeout_s=timeout_s,
        )
    )


def _context_blocks(context: PrContext) -> str:
    tags = {"jira": "jira_ticket", "flip": "flip"}
    blocks = [
        f"<{tags[d.kind]}>\n{_PROMPT_TAG.sub('< ', d.text)}\n</{tags[d.kind]}>\n\n"
        for d in context.documents
    ]
    if context.missing:
        blocks.append(f"Could not be loaded: {', '.join(context.missing)}.\n\n")
    return "".join(blocks)


def build_prompt(
    snapshot: dict[str, Any],
    files: list[DiffFile],
    base_sha: str,
    context: PrContext | None = None,
) -> str:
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

{_context_blocks(context or PrContext())}<commits>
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
            f"#{number} was already reviewed at its current commit {head_sha[:12]}.", "reviewed"
        )

    mirror.ensure_pr(number, head_sha)
    base = mirror.ensure_base(pr.get("base_ref") or mirror.base_branch, pr["base_sha"])
    base_sha = mirror.merge_base(base, head_sha)
    diff_text = mirror.diff(base_sha, head_sha, config.review.diff_context_lines)
    files = parse_diff(diff_text)

    changed = sum(f.changed_lines for f in files)
    if changed > config.budget.max_diff_lines and not allow_large:
        raise ReviewSkippedError(
            f"#{number} changes {changed} lines, more than the limit of "
            f"{config.budget.max_diff_lines}.",
            "too-large",
        )

    prompt_dir = config.paths.prompts_dir / config.review.prompt_set
    context = PrContext()
    if config.review.ticket_context:
        context = load_context(config.paths.data_dir, number)
    with review_lock(config.paths.cache_dir):
        worktree = mirror.checkout(head_sha, config.paths.cache_dir / "worktrees" / "review")
        started_at = datetime.now(UTC)
        result = run_reviewer(
            config, build_prompt(snapshot, files, base_sha, context), worktree, backend, context
        )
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
        risk=output.risk,
        risk_reason=output.risk_reason,
        summary=output.summary,
        comments=comments,
        unanchored=unanchored,
        meta=ReviewMeta(
            tool_version=__version__,
            variant_hash=variant_hash(config, prompt_dir),
            backend=backend.name,
            model=result.model,
            effort=config.review.effort or "default",
            skill=config.review.skill,
            skill_hash=skill_hash(skill_path(config)) if config.review.skill else "",
            context=[ContextRef(name=d.name, url=d.url) for d in context.documents],
            context_missing=context.missing,
            created_at=started_at.isoformat(timespec="seconds"),
            duration_s=round(result.duration_s, 1),
            num_turns=result.num_turns,
            cost_usd_estimate=result.cost_usd_estimate,
            usage=result.usage,
        ),
    )
    out_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = out_path.with_suffix(".tmp")  # the website must never see a partial file
    tmp_path.write_text(review.model_dump_json(indent=2) + "\n")
    tmp_path.replace(out_path)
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
        "skill": review.meta.skill,
        "verdict": review.verdict,
        "risk": review.risk,
        "comments": len(review.comments),
        "unanchored": len(review.unanchored),
    }
    ledger = config.paths.runs_dir / "ledger.jsonl"
    ledger.parent.mkdir(parents=True, exist_ok=True)
    with ledger.open("a") as f:
        f.write(json.dumps(entry) + "\n")
