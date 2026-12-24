"""LLM check that a mined pair is real: the introducing diff must contain the bug."""

from __future__ import annotations

import json
import tempfile
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any, Literal

from pydantic import BaseModel

from flink_reviewer.eval.backends import EvalBackend, EvalRequest
from flink_reviewer.eval.mining import CandidatePair
from flink_reviewer.eval.models import EvalSample, GroundTruth
from flink_reviewer.git_worktree import read_commit_info

VALIDATION_SCHEMA: dict[str, Any] = {
    "type": "object",
    "properties": {
        "is_functional_bug": {"type": "boolean"},
        "introduced_by_commit": {"type": "boolean"},
        "detectable_in_review": {"type": "boolean"},
        "confidence": {"type": "number", "minimum": 0.0, "maximum": 1.0},
        "subsystem": {"type": "string"},
        "problem_description": {"type": "string"},
        "reasoning": {"type": "string"},
    },
    "required": [
        "is_functional_bug",
        "introduced_by_commit",
        "detectable_in_review",
        "confidence",
        "subsystem",
        "problem_description",
        "reasoning",
    ],
    "additionalProperties": False,
}

SUBSYSTEMS = (
    "checkpoint, state, runtime, network, core, datastream, table, table-planner, "
    "table-runtime, sql-client, connectors, formats, filesystems, python, kubernetes, "
    "yarn, metrics, rest, cep, hive, other"
)


class PairValidation(BaseModel):
    pair: CandidatePair
    is_functional_bug: bool
    introduced_by_commit: bool
    detectable_in_review: bool
    confidence: float
    subsystem: Literal[
        "checkpoint",
        "state",
        "runtime",
        "network",
        "core",
        "datastream",
        "table",
        "table-planner",
        "table-runtime",
        "sql-client",
        "connectors",
        "formats",
        "filesystems",
        "python",
        "kubernetes",
        "yarn",
        "metrics",
        "rest",
        "cep",
        "hive",
        "other",
    ]
    problem_description: str
    reasoning: str
    cost_usd: float = 0.0

    @property
    def accepted(self) -> bool:
        return (
            self.is_functional_bug
            and self.introduced_by_commit
            and self.detectable_in_review
            and self.confidence >= 0.8
        )


def build_validation_prompt(repo: Path, pair: CandidatePair) -> str:
    fix = read_commit_info(repo, pair.fix_sha, f"{pair.fix_sha}^", max_diff_chars=30_000)
    intro = read_commit_info(repo, pair.intro_sha, pair.intro_parent, max_diff_chars=150_000)
    return (
        "`git blame` paired an Apache Flink bug fix with the commit that supposedly "
        "introduced the bug. Decide whether the pair is right.\n\n"
        "- `is_functional_bug`: the fix repairs wrong runtime behavior in production code "
        "(not a feature, optimization, wording, test or cosmetic change).\n"
        "- `introduced_by_commit`: before the introducing commit the defect did not exist, "
        "and its diff adds the faulty code or makes existing code faulty. False if the "
        "commit only moved, reformatted or re-indented code that was already wrong, or if "
        "the bug only appeared because of a later change.\n"
        "- `detectable_in_review`: a reviewer with the introducing diff and the repository at "
        "that commit could work out the defect. False if it needs knowledge that did not "
        "exist then, or depends on an external system's undocumented behavior.\n"
        "- `subsystem`: one of " + SUBSYSTEMS + ".\n"
        "- `problem_description`: 2-4 sentences: where the defect is (class/method), the "
        "faulty logic, and the condition and resulting wrong behavior. Describe the defect as "
        "it exists in the introducing commit, not the fix.\n\n"
        f"## Fix: {fix.subject}\n{fix.body}\n```diff\n{fix.diff}\n```\n\n"
        f"## Introducing commit: {intro.subject}\n{intro.body}\n```diff\n{intro.diff}\n```\n"
    )


def validate_pair(
    backend: EvalBackend, model: str, repo: Path, pair: CandidatePair
) -> PairValidation:
    with tempfile.TemporaryDirectory(prefix="flink-eval-validate-") as empty_dir:
        result = backend.run(
            EvalRequest(
                prompt=build_validation_prompt(repo, pair),
                workdir=Path(empty_dir),
                model=model,
                json_schema=VALIDATION_SCHEMA,
                max_budget_usd=1.0,
                no_tools=True,
                timeout_s=300,
            )
        )
    if result.is_error or result.structured_output is None:
        raise RuntimeError(f"Validation failed for {pair.bug_jira}: {result.text[:300]}")
    return PairValidation(
        pair=pair, cost_usd=result.reported_cost_usd or 0.0, **result.structured_output
    )


def validate_pairs(
    backend: EvalBackend,
    model: str,
    repo: Path,
    pairs: list[CandidatePair],
    *,
    cache_dir: Path,
    concurrency: int = 4,
) -> list[PairValidation]:
    """Validate all pairs, keeping one JSON file per pair so that a rerun resumes."""
    cache_dir.mkdir(parents=True, exist_ok=True)

    def _one(pair: CandidatePair) -> PairValidation | None:
        path = cache_dir / f"{pair.bug_jira}.json"
        if path.is_file():
            cached = PairValidation.model_validate_json(path.read_text(encoding="utf-8"))
            if cached.pair == pair:
                return cached
        try:
            result = validate_pair(backend, model, repo, pair)
        except Exception as exc:
            print(f"[validate] {pair.bug_jira} ERR {exc}"[:300], flush=True)
            return None
        path.write_text(result.model_dump_json(indent=1), encoding="utf-8")
        print(f"[validate] {pair.bug_jira} accepted={result.accepted}", flush=True)
        return result

    with ThreadPoolExecutor(max_workers=concurrency) as pool:
        return [v for v in pool.map(_one, pairs) if v is not None]


def write_eval_set(
    validated: list[PairValidation],
    *,
    root: Path,
    name: str,
    description: str,
    holdout_from: str,
) -> int:
    """Write accepted pairs to ``eval/sets/<name>.toml`` and their truth files.

    Bugs introduced on or after ``holdout_from`` form the holdout split.
    """
    accepted = sorted(
        (v for v in validated if v.accepted), key=lambda v: v.pair.intro_date, reverse=True
    )
    lines = [
        "# Written by `flink-reviewer eval mine`. No ground truth in this file.",
        f"name = {json.dumps(name)}",
        f"description = {json.dumps(description)}",
        'repo = "apache/flink"',
    ]
    for v in accepted:
        p = v.pair
        sample = EvalSample(
            id=p.bug_jira,
            subsystem=v.subsystem,
            introducing_sha=p.intro_sha,
            parent_sha=p.intro_parent,
            introducing_pr=p.intro_pr,
            introducing_date=p.intro_date,
            split="holdout" if p.intro_date >= holdout_from else "dev",
        )
        lines += ["", "[[samples]]"]
        lines += [
            f"{k} = {json.dumps(val)}" for k, val in sample.model_dump().items() if val is not None
        ]
        truth = GroundTruth(
            id=p.bug_jira,
            bug_jira=p.bug_jira,
            introducing_sha=p.intro_sha,
            introducing_pr=p.intro_pr,
            introducing_jira=p.intro_jira,
            fix_sha=p.fix_sha,
            fix_pr=p.fix_pr,
            subsystem=v.subsystem,
            problem_description=v.problem_description,
        )
        (root / "eval" / "truth" / f"{p.bug_jira}.json").write_text(
            truth.model_dump_json(indent=2) + "\n", encoding="utf-8"
        )
    path = root / "eval" / "sets" / f"{name}.toml"
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return len(accepted)
