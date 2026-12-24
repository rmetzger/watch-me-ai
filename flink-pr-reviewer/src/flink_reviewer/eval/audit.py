"""Check every finding of a finished review against the code, to measure precision.

The judge in ``judge.py`` never sees the repository, so its noise count is a guess. The
auditor has the same checkout as the reviewer and must prove or refute each finding. It is
not told which variant wrote the review or what the ground-truth bug is.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

from flink_reviewer.eval.backends import EvalBackend, EvalRequest
from flink_reviewer.eval.models import AuditResult, FindingAudit, UsageRecord

AUDIT_SCHEMA: dict[str, Any] = {
    "type": "object",
    "properties": {
        "findings": {
            "type": "array",
            "items": {
                "type": "object",
                "properties": {
                    "title": {"type": "string"},
                    "status": {"type": "string", "enum": ["confirmed", "refuted", "unproven"]},
                    "would_fix": {"type": "boolean"},
                    "reason": {"type": "string"},
                },
                "required": ["title", "status", "would_fix", "reason"],
                "additionalProperties": False,
            },
        }
    },
    "required": ["findings"],
    "additionalProperties": False,
}


def build_audit_prompt(commit_prompt: str, review_text: str) -> str:
    return (
        f"{commit_prompt}\n\n"
        "# Your task\n\n"
        "Below is a code review of this commit. You are a Flink committer who has to decide "
        "for each finding whether the author should act on it. Do not look for new bugs.\n\n"
        "Split the review into its distinct findings and check each one in the checkout. Try "
        "to refute it first: look for the guard, contract or caller that makes it wrong.\n\n"
        "- `status`: `confirmed` if you traced the failure through the code and the trigger "
        "is reachable; `refuted` if the code contradicts it, or if it describes intended "
        "behavior or a problem that existed before this commit; `unproven` if you could "
        "settle neither.\n"
        "- `would_fix`: true if a maintainer would want the change made before or soon after "
        "merging. False for theoretical, cosmetic or negligible points, even if correct.\n"
        "- `reason`: the code that settles it, with file and line.\n\n"
        "If the review reports no issues, return an empty list.\n\n"
        f"## Review\n\n{review_text.strip()}\n"
    )


def audit_review(
    *,
    backend: EvalBackend,
    model: str,
    commit_prompt: str,
    review_text: str,
    workdir: Path,
    timeout_s: int = 1200,
) -> AuditResult:
    result = backend.run(
        EvalRequest(
            prompt=build_audit_prompt(commit_prompt, review_text),
            workdir=workdir,
            model=model,
            json_schema=AUDIT_SCHEMA,
            max_budget_usd=5.0,
            read_only=True,
            timeout_s=timeout_s,
        )
    )
    if result.is_error or result.structured_output is None:
        raise RuntimeError(f"Audit failed: {result.text[:300]}")
    return AuditResult(
        model=model,
        findings=[FindingAudit(**f) for f in result.structured_output["findings"]],
        usage=UsageRecord(
            input_tokens=result.usage.input_tokens,
            output_tokens=result.usage.output_tokens,
            cache_read_input_tokens=result.usage.cache_read_input_tokens,
            cache_creation_input_tokens=result.usage.cache_creation_input_tokens,
            model_usage=result.model_usage,
            reported_cost_usd=result.reported_cost_usd,
            duration_s=result.duration_s,
        ),
    )
