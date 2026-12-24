"""Review output contract (PLAN.md section 4.2)."""

from __future__ import annotations

from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field

Verdict = Literal["APPROVE", "COMMENT", "REQUEST_CHANGES"]
Risk = Literal["low", "medium", "high"]
Severity = Literal["blocking", "suggestion", "nit", "question"]
Side = Literal["RIGHT", "LEFT"]
Category = Literal[
    "correctness",
    "error-handling",
    "concurrency",
    "api-compatibility",
    "state-compatibility",
    "architecture",
    "performance",
    "tests",
    "documentation",
    "logging-messages",
    "style",
    "other",
]


class _Strict(BaseModel):
    model_config = ConfigDict(extra="forbid")


class ModelComment(_Strict):
    path: str = Field(description="File path exactly as shown in the diff header.")
    line: int = Field(description="Line number from the numbered diff (R<n> or L<n>).")
    side: Side = Field(description="RIGHT for R<n> lines (new code), LEFT for L<n> (removed).")
    severity: Severity
    category: Category
    body: str = Field(description="Markdown. What is wrong, why it matters, how to fix it.")
    confidence: float = Field(ge=0, le=1, description="How sure you are this is a real issue.")


class ModelOutput(_Strict):
    """What the model returns."""

    summary: str = Field(
        description="Markdown review summary: what the PR does, overall assessment, "
        "main concerns. Do not repeat every inline comment."
    )
    verdict: Verdict
    risk: Risk = Field(
        description="How much harm a bug left in this change could do once merged, judged "
        "from what it touches, its size and its tests, independent of the verdict. low: docs, "
        "tests, build, or small local changes whose failure would be obvious and harmless. "
        "medium: runtime or user-visible behavior in a contained area; a bug would hurt some "
        "jobs but not corrupt state or break compatibility. high: state, checkpointing, "
        "serialization, networking, scheduling, public API or concurrency in core paths, or "
        "a large change that is hard to verify; a bug could lose or corrupt data, break "
        "compatibility or affect many jobs."
    )
    risk_reason: str = Field(description="One or two sentences: why this risk level.")
    comments: list[ModelComment]


class StoredComment(ModelComment):
    excerpt: str = ""


class UnanchoredComment(ModelComment):
    reason: str


class ContextRef(_Strict):
    name: str  # FLINK-123 or FLIP-27
    url: str


class ReviewMeta(_Strict):
    tool_version: str
    variant_hash: str
    backend: str
    model: str
    effort: str
    skill: str = ""  # review.skill, if the review used one
    skill_hash: str = ""  # content of the skill file; reviews stored before the field have none
    context: list[ContextRef] = Field(default_factory=list)  # ticket and FLIP it was given
    context_missing: list[str] = Field(default_factory=list)  # named by the PR, not loadable
    created_at: str
    duration_s: float
    num_turns: int | None = None
    cost_usd_estimate: float | None = None
    usage: dict[str, Any] = Field(default_factory=dict)


class Review(_Strict):
    schema_version: int = 1
    repo: str
    pr: int
    title: str
    base_sha: str
    head_sha: str
    verdict: Verdict
    risk: Risk | None = None  # reviews stored before the field existed have none
    risk_reason: str = ""
    summary: str
    comments: list[StoredComment]
    unanchored: list[UnanchoredComment] = Field(default_factory=list)
    meta: ReviewMeta


def output_json_schema() -> dict[str, Any]:
    """JSON schema handed to the model backend for structured output."""
    return ModelOutput.model_json_schema()
