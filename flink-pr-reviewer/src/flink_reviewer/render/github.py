"""A stored review as a GitHub "create review" request (`flink-reviewer post`, D21).

The review always goes out with event COMMENT. It is posted from a person's
account, where APPROVE or REQUEST_CHANGES would read as that person's vote, so
the verdict is written into the body as a recommendation (D9).

GitHub takes inline comments only on lines of its own diff, which has 3
context lines. Reviews are made with more context (``review.diff_context_lines``),
so the anchors are checked again against a 3-line diff, and comments that don't
fit go into the review body.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

from flink_reviewer import __version__
from flink_reviewer.review.diff import DiffFile
from flink_reviewer.review.schema import ModelComment, Review, StoredComment

GITHUB_DIFF_CONTEXT = 3

_RECOMMENDATION = {
    "APPROVE": "ready to merge from the bot's point of view.",
    "COMMENT": "comments, nothing blocking.",
    "REQUEST_CHANGES": "changes needed before merge.",
}


def github_anchors(files: list[DiffFile]) -> dict[str, set[tuple[str, int]]]:
    return {f.path: f.anchors for f in files}


def review_request(
    review: Review,
    anchors: dict[str, set[tuple[str, int]]],
    *,
    note: str,
    project_url: str,
) -> dict[str, Any]:
    """Body of ``POST /repos/{repo}/pulls/{pr}/reviews``."""
    inline: list[dict[str, Any]] = []
    outside: list[tuple[ModelComment, str]] = []
    for c in review.comments:
        if (c.side, c.line) in anchors.get(c.path, set()):
            inline.append(
                {"path": c.path, "line": c.line, "side": c.side, "body": _comment_body(c)}
            )
        else:
            outside.append((c, "not in GitHub's diff"))
    outside += [(c, c.reason) for c in review.unanchored]
    return {
        "commit_id": review.head_sha,
        "event": "COMMENT",
        "body": _review_body(review, outside, note=note, project_url=project_url),
        "comments": inline,
    }


def preview(review: Review, request: dict[str, Any]) -> str:
    """What `post` would send, for a person to read before it goes out."""
    excerpts = {(c.path, c.side, c.line): c.excerpt for c in review.comments}
    out = [
        f"# Review for {review.repo}#{review.pr} at {review.head_sha[:12]}",
        "",
        f"Event: {request['event']}. {len(request['comments'])} inline comment(s).",
        "",
        "## Review body",
        "",
        request["body"],
        "",
    ]
    for c in request["comments"]:
        side = "" if c["side"] == "RIGHT" else " (removed line)"
        out += [f"## `{c['path']}` line {c['line']}{side}", ""]
        excerpt = excerpts.get((c["path"], c["side"], c["line"]))
        if excerpt:
            out += ["```diff", excerpt, "```", ""]
        out += [c["body"], ""]
    return "\n".join(out)


def _comment_body(c: StoredComment) -> str:
    return f"_{c.severity} · {c.category}_\n\n{c.body.strip()}"


def _review_body(
    review: Review,
    outside: list[tuple[ModelComment, str]],
    *,
    note: str,
    project_url: str,
) -> str:
    parts = []
    if note.strip():
        parts.append(note.strip())
    lines = [f"Recommendation: {_RECOMMENDATION[review.verdict]}"]
    if review.risk:
        lines.append(f"Risk: {review.risk}. {review.risk_reason.strip()}")
    parts.append("  \n".join(lines))
    parts.append(review.summary.strip())
    if outside:
        parts.append("#### Comments outside the diff")
        for c, reason in outside:
            parts.append(
                f"`{c.path}` line {c.line} ({c.severity} · {c.category}; {reason})\n\n"
                f"{c.body.strip()}"
            )
    meta = review.meta
    tool = f"[flink-pr-reviewer]({project_url})" if project_url else "flink-pr-reviewer"
    skill = f", skill `{Path(meta.skill).stem}`" if meta.skill else ""
    parts.append(
        f"<sub>Reviewed commit {review.head_sha[:12]} with {meta.model}{skill}, "
        f"{tool} {__version__}.</sub>"
    )
    return "\n\n".join(parts)
