"""Check for changes to the Flink review skill.

Compares committed eval results of the skill in the working tree with those of
the skill at the PR's base. Calls no model: the runs are made beforehand with
``flink-reviewer eval run`` and committed with the skill change.
"""

from __future__ import annotations

import io
import json
import subprocess
import tarfile
import tempfile
import tomllib
from dataclasses import dataclass, field
from pathlib import Path

from pydantic import BaseModel, ConfigDict, Field, ValidationError

from flink_reviewer.eval.judge import scoring_identity
from flink_reviewer.eval.models import (
    EvalSet,
    SampleRunResult,
    VariantConfig,
    load_eval_set,
    load_ground_truth,
    load_variant,
)

POLICY_PATH = Path("eval/gate.toml")
_EPS = 1e-9


class GateError(Exception):
    """The gate can't compare the two skills, e.g. because eval results are missing."""


class GatePolicy(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    skill_path: str
    variant: str
    eval_set: str
    judge_model: str
    min_caught_gain: float = Field(gt=0)
    min_noise_drop: float = Field(gt=0)
    max_caught_drop: float = Field(ge=0)
    max_noise_rise: float = Field(ge=0)


@dataclass
class Evidence:
    """All complete passes over the eval set for one version of the skill."""

    variant_hash: str
    passes: list[dict[str, SampleRunResult]] = field(default_factory=list)
    sources: list[str] = field(default_factory=list)
    ignored: list[str] = field(default_factory=list)

    def caught(self, sample_id: str) -> float:
        """Share of passes that caught the bug."""
        hits = sum(p[sample_id].judge.verdict == "caught" for p in self.passes)
        return hits / len(self.passes)

    def noise(self) -> float:
        values = [r.judge.likely_noise_findings for p in self.passes for r in p.values()]
        return sum(values) / len(values)


@dataclass
class GateResult:
    passed: bool
    report: str


def load_policy(root: Path) -> GatePolicy:
    with (root / POLICY_PATH).open("rb") as f:
        return GatePolicy.model_validate(tomllib.load(f))


def run_gate(root: Path, base: str) -> GateResult:
    """Gate the working tree at ``root`` against its merge base with ``base``."""
    base_sha = _git(root, "merge-base", base, "HEAD").decode().strip()
    with tempfile.TemporaryDirectory(prefix="flink-eval-gate-") as tmp:
        base_root = Path(tmp)
        archive = _git(root, "archive", "--format=tar", base_sha, "eval")
        with tarfile.open(fileobj=io.BytesIO(archive)) as tar:
            tar.extractall(base_root, filter="data")
        return compare_trees(base_root, root)


def compare_trees(base_root: Path, head_root: Path) -> GateResult:
    # Only the PR that adds the gate has no policy at its base.
    policy = load_policy(base_root if (base_root / POLICY_PATH).is_file() else head_root)

    base_skill = _read_bytes(base_root / policy.skill_path)
    head_skill = _read_bytes(head_root / policy.skill_path)
    if base_skill == head_skill:
        return GateResult(True, f"`{policy.skill_path}` is unchanged, no eval run needed.\n")
    if base_skill is None:
        raise GateError(f"{policy.skill_path} doesn't exist at the base, nothing to compare with.")
    if head_skill is None:
        raise GateError(f"{policy.skill_path} was deleted or moved; change eval/gate.toml first.")

    base_variant = load_variant(policy.variant, root=base_root)
    head_variant = load_variant(policy.variant, root=head_root)
    _check_same_setup(policy, base_variant, head_variant)

    # Set and ground truth come from the base for both sides. Results scored
    # against a truth file that the PR edits don't match and are ignored.
    eval_set = load_eval_set(policy.eval_set, root=base_root)
    scoring = {
        s.id: scoring_identity(policy.judge_model, load_ground_truth(s.id, root=base_root))
        for s in eval_set.samples
    }
    baseline = collect_evidence(
        base_root, policy, eval_set, scoring, base_variant.content_hash(base_root)
    )
    candidate = collect_evidence(
        head_root, policy, eval_set, scoring, head_variant.content_hash(head_root)
    )
    if not baseline.passes:
        raise GateError(_missing("the skill at the base", policy, baseline))
    if not candidate.passes:
        raise GateError(_missing("the changed skill", policy, candidate))
    return _judge(policy, eval_set, baseline, candidate)


def collect_evidence(
    root: Path,
    policy: GatePolicy,
    eval_set: EvalSet,
    scoring: dict[str, str],
    variant_hash: str,
) -> Evidence:
    """Find every complete pass over the eval set made with this variant hash.

    All of them count, so a lucky run doesn't replace an unlucky one.
    """
    evidence = Evidence(variant_hash)
    for variant_dir in sorted((root / "eval" / "runs").glob(f"*/{policy.variant}")):
        by_repeat: dict[int, dict[str, SampleRunResult]] = {}
        for path in sorted(variant_dir.glob("*.json")):
            try:
                result = SampleRunResult.model_validate(json.loads(path.read_text("utf-8")))
            except (json.JSONDecodeError, ValidationError) as e:
                raise GateError(f"{path.relative_to(root)} is not a valid eval result: {e}") from e
            if (result.eval_set, result.variant_hash) == (eval_set.name, variant_hash):
                by_repeat.setdefault(result.repeat, {})[result.sample_id] = result

        for repeat, results in sorted(by_repeat.items()):
            valid = {
                s.id: results[s.id]
                for s in eval_set.samples
                if s.id in results
                and results[s.id].error is None
                and results[s.id].judge is not None
                and results[s.id].introducing_sha == s.introducing_sha
                # The first bugs_100 baseline doesn't record the parent.
                and results[s.id].parent_sha in ("", s.parent_sha)
                and results[s.id].scoring_hash == scoring[s.id]
            }
            source = f"{variant_dir.parent.relative_to(root).as_posix()} r{repeat}"
            if len(valid) == len(eval_set.samples):
                evidence.passes.append(valid)
                evidence.sources.append(source)
            else:
                evidence.ignored.append(f"{source} ({len(valid)}/{len(eval_set.samples)} usable)")
    return evidence


def _judge(
    policy: GatePolicy, eval_set: EvalSet, baseline: Evidence, candidate: Evidence
) -> GateResult:
    def caught(evidence: Evidence, split: str | None = None) -> float:
        return sum(
            evidence.caught(s.id) for s in eval_set.samples if split is None or s.split == split
        )

    failures = []
    total = len(eval_set.samples)
    rows = []
    for split in ("dev", "holdout"):
        size = sum(s.split == split for s in eval_set.samples)
        if not size:
            continue
        before, after = caught(baseline, split), caught(candidate, split)
        rows.append(f"| Caught, {split} ({size}) | {before:.1f} | {after:.1f} |")
        if before - after > policy.max_caught_drop + _EPS:
            failures.append(
                f"Regression: {split} went from {before:.1f} to {after:.1f} bugs caught "
                f"(allowed drop: {policy.max_caught_drop:g})."
            )
    caught_before, caught_after = caught(baseline), caught(candidate)
    noise_before, noise_after = baseline.noise(), candidate.noise()
    rows.append(f"| Caught, all ({total}) | {caught_before:.1f} | {caught_after:.1f} |")
    rows.append(f"| Noise findings per review | {noise_before:.2f} | {noise_after:.2f} |")

    if noise_after - noise_before > policy.max_noise_rise + _EPS:
        failures.append(
            f"Regression: noise per review went from {noise_before:.2f} to {noise_after:.2f} "
            f"(allowed rise: {policy.max_noise_rise:g})."
        )
    if (
        caught_after - caught_before < policy.min_caught_gain - _EPS
        and noise_before - noise_after < policy.min_noise_drop - _EPS
    ):
        failures.append(
            f"No improvement: needs {policy.min_caught_gain:g} more bugs caught or "
            f"{policy.min_noise_drop:g} less noise per review."
        )

    delta = {s.id: candidate.caught(s.id) - baseline.caught(s.id) for s in eval_set.samples}
    lines = [
        f"**{'FAIL' if failures else 'PASS'}**: `{policy.skill_path}` changed, compared on "
        f"`{policy.eval_set}` with `{policy.variant}`.",
        "",
        *(f"- {f}" for f in failures),
        *([""] if failures else []),
        f"| | Base `{baseline.variant_hash}` | This change `{candidate.variant_hash}` |",
        "| --- | ---: | ---: |",
        *rows,
        "",
        f"Newly caught: {_ids(k for k, d in delta.items() if d > _EPS)}",
        "",
        f"Newly lost: {_ids(k for k, d in delta.items() if d < -_EPS)}",
        "",
        f"Base runs: {', '.join(baseline.sources)}. New runs: {', '.join(candidate.sources)}.",
    ]
    if candidate.ignored:
        lines += ["", f"Ignored, incomplete: {', '.join(candidate.ignored)}."]
    return GateResult(not failures, "\n".join(lines) + "\n")


def _check_same_setup(policy: GatePolicy, base: VariantConfig, head: VariantConfig) -> None:
    labels = {"name", "skill", "description", "notes"}
    for name in sorted(VariantConfig.model_fields.keys() - labels):
        before, after = getattr(base, name), getattr(head, name)
        if before != after:
            raise GateError(
                f"Variant {policy.variant} changes {name} ({before} -> {after}) together with "
                "the skill, so the results can't be attributed to the skill. Use two PRs."
            )
    if head.skill_path != policy.skill_path:
        raise GateError(f"Variant {policy.variant} uses {head.skill_path}, not the gated skill.")


def _missing(what: str, policy: GatePolicy, evidence: Evidence) -> str:
    text = (
        f"No complete {policy.eval_set} run for {what} "
        f"(variant {policy.variant}, hash {evidence.variant_hash}, judge {policy.judge_model}).\n"
    )
    if evidence.ignored:
        text += (
            f"Incomplete, or made with another diff, judge or truth: {', '.join(evidence.ignored)}."
        )
        text += "\n"
    return text + (
        "With that version of the skill checked out, run this and commit the run directory:\n\n"
        f"    uv run flink-reviewer eval run --set {policy.eval_set} --variant {policy.variant} "
        f"--judge-model {policy.judge_model} --concurrency 4 --repo /path/to/flink"
    )


def _ids(ids) -> str:
    return ", ".join(sorted(ids)) or "none"


def _read_bytes(path: Path) -> bytes | None:
    return path.read_bytes() if path.is_file() else None


def _git(root: Path, *args: str) -> bytes:
    try:
        return subprocess.run(
            ["git", "-C", str(root), *args], check=True, capture_output=True
        ).stdout
    except subprocess.CalledProcessError as e:
        raise GateError(f"git {args[0]} failed: {e.stderr.decode(errors='replace')}") from e
