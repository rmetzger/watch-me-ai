"""Pydantic models and loaders for eval sets, ground truth, variants, and run artifacts."""

from __future__ import annotations

import hashlib
import json
import tomllib
from pathlib import Path
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field


class _Strict(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


class EvalSample(_Strict):
    """Input-only metadata for a bug-introducing commit. Contains NO ground truth."""

    id: str
    subsystem: str
    introducing_sha: str
    parent_sha: str
    introducing_pr: int | None = None
    introducing_date: str | None = None
    split: Literal["dev", "holdout"] = "holdout"


class EvalSet(_Strict):
    name: str
    description: str = ""
    repo: str = "apache/flink"
    samples: list[EvalSample]


class GroundTruth(_Strict):
    """Ground-truth bug details kept strictly separate from reviewer inputs."""

    id: str
    bug_jira: str
    introducing_sha: str
    introducing_pr: int | None = None
    introducing_jira: str | None = None
    fix_sha: str | None = None
    fix_pr: int | None = None
    revert_sha: str | None = None
    revert_pr: int | None = None
    subsystem: str
    problem_description: str


class VariantConfig(_Strict):
    """A (skill/prompt, model) combination evaluated against an eval set."""

    name: str
    skill: str
    skill_path: str
    model: str
    backend: Literal["claude-code", "agy"] = "claude-code"
    effort: str | None = None
    max_budget_usd: float | None = None
    timeout_s: int = 900
    description: str = ""
    notes: str = ""
    # "multi-agent" expects skill_path to be a directory, see eval/multi_agent.py.
    pipeline: Literal["single", "multi-agent"] = "single"
    specialists: list[str] = Field(default_factory=list)
    judge_model: str | None = None
    judge_effort: str | None = None
    # Directory with triage.md, verify.md and report.md, which replace the single judge.
    verify_path: str | None = None

    def resolved_skill_path(self, root: Path) -> Path:
        return (root / self.skill_path).resolve()

    def content_hash(self, root: Path) -> str:
        """Stable SHA-256 prefix over the variant config and skill file bytes."""
        h = hashlib.sha256()
        # Fields added after the first runs are hashed only when set, so that the
        # hashes recorded in eval/runs/ stay valid.
        added = {"pipeline", "specialists", "judge_model", "judge_effort", "verify_path"}
        unset = added - self.model_fields_set
        h.update(self.model_dump_json(exclude=unset).encode("utf-8"))
        h.update(b"\0")
        skill = self.resolved_skill_path(root)
        dirs = [skill] if skill.is_dir() else []
        if not dirs:
            h.update(skill.read_bytes())
        if self.verify_path is not None:
            dirs.append((root / self.verify_path).resolve())
        for directory in dirs:
            for path in sorted(directory.rglob("*.md")):
                h.update(str(path.relative_to(directory)).encode("utf-8") + b"\0")
                h.update(path.read_bytes() + b"\0")
        return h.hexdigest()[:12]


class UsageRecord(_Strict):
    input_tokens: int = 0
    output_tokens: int = 0
    cache_read_input_tokens: int = 0
    cache_creation_input_tokens: int = 0
    model_usage: dict[str, dict[str, Any]] = Field(default_factory=dict)
    reported_cost_usd: float | None = None
    estimated_cost_usd: float | None = None
    duration_s: float = 0.0


class StageRecord(_Strict):
    """One agent call of a multi-agent review."""

    name: str
    model: str
    output: dict[str, Any]
    usage: UsageRecord


class JudgeVerdict(_Strict):
    verdict: Literal["caught", "partial", "missed"]
    confidence: float = Field(ge=0.0, le=1.0)
    matched_excerpt: str = ""
    reasoning: str
    total_findings: int = Field(ge=0)
    likely_noise_findings: int = Field(ge=0)
    judge_model: str = ""
    judge_usage: UsageRecord | None = None


class FindingAudit(_Strict):
    title: str
    status: Literal["confirmed", "refuted", "unproven"]
    would_fix: bool
    reason: str

    @property
    def accepted(self) -> bool:
        return self.status == "confirmed" and self.would_fix


class AuditResult(_Strict):
    """Findings of one review, checked against the code by an auditor (eval/audit.py)."""

    model: str
    findings: list[FindingAudit]
    usage: UsageRecord


class SampleRunResult(_Strict):
    eval_set: str
    sample_id: str
    subsystem: str
    split: Literal["dev", "holdout"]
    introducing_sha: str
    variant_name: str
    variant_hash: str
    skill: str
    model: str
    repeat: int
    review_text: str
    review_usage: UsageRecord
    judge: JudgeVerdict | None = None
    error: str | None = None
    review_error: str | None = None
    judge_error: str | None = None
    review_input_hash: str = ""
    scoring_hash: str = ""
    stages: list[StageRecord] = Field(default_factory=list)
    audit: AuditResult | None = None
    timestamp: str


def _read_toml(path: Path) -> dict[str, Any]:
    with path.open("rb") as f:
        return tomllib.load(f)


def load_eval_set(name_or_path: str | Path, *, root: Path) -> EvalSet:
    path = Path(name_or_path)
    if not path.is_file():
        candidate = root / "eval" / "sets" / f"{name_or_path}.toml"
        if candidate.is_file():
            path = candidate
        else:
            raise FileNotFoundError(f"Eval set not found: {name_or_path}")
    return EvalSet.model_validate(_read_toml(path))


def load_ground_truth(sample_id: str, *, root: Path) -> GroundTruth:
    path = root / "eval" / "truth" / f"{sample_id}.json"
    if not path.is_file():
        raise FileNotFoundError(f"Ground truth not found for {sample_id}: {path}")
    return GroundTruth.model_validate(json.loads(path.read_text(encoding="utf-8")))


def load_variant(name_or_path: str | Path, *, root: Path) -> VariantConfig:
    path = Path(name_or_path)
    if not path.is_file():
        candidate = root / "eval" / "variants" / f"{name_or_path}.toml"
        if candidate.is_file():
            path = candidate
        else:
            raise FileNotFoundError(f"Variant not found: {name_or_path}")
    return VariantConfig.model_validate(_read_toml(path))


def list_eval_sets(*, root: Path) -> list[str]:
    sets_dir = root / "eval" / "sets"
    if not sets_dir.is_dir():
        return []
    return sorted(p.stem for p in sets_dir.glob("*.toml"))


def list_variants(*, root: Path) -> list[str]:
    variants_dir = root / "eval" / "variants"
    if not variants_dir.is_dir():
        return []
    return sorted(p.stem for p in variants_dir.glob("*.toml"))
