"""Pinned LLM judge that scores a review against isolated ground truth."""

from __future__ import annotations

import hashlib
import json
import tempfile
from pathlib import Path
from typing import Any

from flink_reviewer.eval.backends import EvalBackend, EvalRequest
from flink_reviewer.eval.models import GroundTruth, JudgeVerdict, UsageRecord

JUDGE_RUBRIC_VERSION = "v1"

JUDGE_SCHEMA: dict[str, Any] = {
    "type": "object",
    "properties": {
        "verdict": {"type": "string", "enum": ["caught", "partial", "missed"]},
        "confidence": {"type": "number", "minimum": 0.0, "maximum": 1.0},
        "matched_excerpt": {"type": "string"},
        "reasoning": {"type": "string"},
        "total_findings": {"type": "integer", "minimum": 0},
        "likely_noise_findings": {"type": "integer", "minimum": 0},
    },
    "required": [
        "verdict",
        "confidence",
        "matched_excerpt",
        "reasoning",
        "total_findings",
        "likely_noise_findings",
    ],
    "additionalProperties": False,
}


def scoring_identity(judge_model: str, truth: GroundTruth) -> str:
    """Stable hash covering judge model, rubric version, schema, and ground truth."""
    h = hashlib.sha256()
    h.update(judge_model.encode("utf-8"))
    h.update(b"\0")
    h.update(JUDGE_RUBRIC_VERSION.encode("utf-8"))
    h.update(b"\0")
    h.update(json.dumps(JUDGE_SCHEMA, sort_keys=True).encode("utf-8"))
    h.update(b"\0")
    h.update(truth.model_dump_json().encode("utf-8"))
    return h.hexdigest()[:12]


def build_judge_prompt(truth: GroundTruth, review_text: str) -> str:
    return (
        "You are a strict evaluation judge grading an automated code review against a "
        "known real bug introduced by an Apache Flink commit.\n\n"
        "Do NOT call any tools. Base your judgment strictly on the text below.\n\n"
        "## Ground-Truth Bug\n"
        f"- Bug JIRA: {truth.bug_jira}\n"
        f"- Subsystem: {truth.subsystem}\n"
        f"- Description: {truth.problem_description}\n\n"
        "## Automated Review Output\n"
        "```markdown\n"
        f"{review_text.strip() or '(empty review output)'}\n"
        "```\n\n"
        "## Grading Rubric\n"
        "- `caught`: The review clearly identifies the same root-cause bug described above "
        "(even if phrased differently or without the JIRA number).\n"
        "- `partial`: The review flags the right area/code path or a closely related symptom "
        "without identifying the actual failure mechanism/root cause.\n"
        "- `missed`: The review does not identify the bug (or says no issues found).\n"
        "- `total_findings`: Count distinct actionable issues/comments raised by the review.\n"
        "- `likely_noise_findings`: Count distinct findings that appear pedantic, stylistic, "
        "speculative/unproven, or unrelated to real defects.\n"
        "- `matched_excerpt`: Quote the most relevant short sentence from the review, "
        "or empty string if missed.\n"
    )


def score_review(
    *,
    backend: EvalBackend,
    judge_model: str,
    truth: GroundTruth,
    review_text: str,
    max_budget_usd: float = 0.50,
    timeout_s: int = 180,
) -> JudgeVerdict:
    # Run the judge inside a fresh empty temp dir with no tools so it cannot read repo files.
    with tempfile.TemporaryDirectory(prefix="flink-eval-judge-") as empty_dir:
        request = EvalRequest(
            prompt=build_judge_prompt(truth, review_text),
            workdir=Path(empty_dir),
            model=judge_model,
            json_schema=JUDGE_SCHEMA,
            max_budget_usd=max_budget_usd,
            read_only=True,
            no_tools=True,
            timeout_s=timeout_s,
        )
        result = backend.run(request)
    if result.is_error:
        raise RuntimeError(f"Judge failed for {truth.id}: {result.text[:500]}")

    payload = result.structured_output
    if payload is None:
        payload = json.loads(result.text)

    return JudgeVerdict(
        verdict=payload["verdict"],
        confidence=float(payload["confidence"]),
        matched_excerpt=str(payload.get("matched_excerpt", "")),
        reasoning=str(payload["reasoning"]),
        total_findings=int(payload["total_findings"]),
        likely_noise_findings=int(payload["likely_noise_findings"]),
        judge_model=judge_model,
        judge_usage=UsageRecord(
            input_tokens=result.usage.input_tokens,
            output_tokens=result.usage.output_tokens,
            cache_read_input_tokens=result.usage.cache_read_input_tokens,
            cache_creation_input_tokens=result.usage.cache_creation_input_tokens,
            model_usage=result.model_usage,
            reported_cost_usd=result.reported_cost_usd,
            duration_s=result.duration_s,
        ),
    )
