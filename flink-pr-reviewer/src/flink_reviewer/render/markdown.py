"""Markdown report for one review (GitHub renders it in the repo)."""

from __future__ import annotations

from itertools import groupby

from flink_reviewer.review.schema import Review

_VERDICT = {
    "APPROVE": "✅ Ready to merge (from the bot's point of view)",
    "COMMENT": "💬 Comments, no blocking issues",
    "REQUEST_CHANGES": "⛔ Changes needed before merge",
}
_SEVERITY_ORDER = {"blocking": 0, "question": 1, "suggestion": 2, "nit": 3}


def render(review: Review) -> str:
    url = f"https://github.com/{review.repo}/pull/{review.pr}"
    meta = review.meta
    cost = f" · ~${meta.cost_usd_estimate:.2f} at API prices" if meta.cost_usd_estimate else ""
    counts = {s: sum(c.severity == s for c in review.comments) for s in _SEVERITY_ORDER}
    count_text = ", ".join(f"{n} {s}" for s, n in counts.items() if n) or "no inline comments"

    out = [
        f"# Review of [{review.repo}#{review.pr}]({url}): {review.title}",
        "",
        "> Experimental AI review by flink-pr-reviewer. Not posted to the PR and not the",
        "> view of the Flink PMC.",
        "",
        f"**Verdict:** {_VERDICT[review.verdict]}  ",
        *([f"**Risk:** {review.risk}. {review.risk_reason.strip()}  "] if review.risk else []),
        f"**Reviewed commit:** `{review.head_sha[:12]}` (base `{review.base_sha[:12]}`)  ",
        f"**Comments:** {count_text}",
        "",
        "## Summary",
        "",
        review.summary.strip(),
        "",
    ]

    if review.comments:
        out += ["## Inline comments", ""]
        ordered = sorted(review.comments, key=lambda c: (c.path, c.line))
        for path, group in groupby(ordered, key=lambda c: c.path):
            out += [f"### `{path}`", ""]
            for c in group:
                side = "" if c.side == "RIGHT" else " (removed line)"
                out += [
                    f"**Line {c.line}{side}** · {c.severity} · {c.category} · "
                    f"confidence {c.confidence:.1f}",
                    "",
                ]
                if c.excerpt:
                    out += ["```diff", c.excerpt, "```", ""]
                out += [c.body.strip(), "", "---", ""]

    if review.unanchored:
        out += [
            "## Comments that couldn't be anchored to the diff",
            "",
            "These would go into the review summary on GitHub.",
            "",
        ]
        for c in review.unanchored:
            out += [
                f"- `{c.path}` line {c.line} ({c.severity}, {c.category}; {c.reason}): "
                f"{c.body.strip()}",
            ]
        out.append("")

    out += [
        "<sub>",
        f"variant {meta.variant_hash} · {meta.backend} · {meta.model} · effort {meta.effort} · "
        + (f"skill {meta.skill} · " if meta.skill else "")
        + f"{meta.duration_s:.0f}s · {meta.num_turns or '?'} turns{cost} · {meta.created_at}",
        "</sub>",
        "",
    ]
    return "\n".join(out)
