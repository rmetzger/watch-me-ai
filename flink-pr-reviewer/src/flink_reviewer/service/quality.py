"""Eval results for the website's quality page.

Reads the committed runs in ``eval/runs/`` and compares nothing itself; the
runs come from ``flink-reviewer eval run``. Results only change with a deploy,
so they are loaded once per process.
"""

from __future__ import annotations

import logging
import statistics
import threading
from collections import defaultdict
from collections.abc import Collection
from dataclasses import dataclass, field, replace
from datetime import datetime
from pathlib import Path

from pydantic import BaseModel, TypeAdapter, ValidationError

from flink_reviewer.config import Config
from flink_reviewer.eval.models import (
    GroundTruth,
    SampleRunResult,
    load_eval_set,
    load_ground_truth,
    load_variant,
)
from flink_reviewer.review.pipeline import skill_hash
from flink_reviewer.review.schema import Review

log = logging.getLogger(__name__)

# The skill new reviews use by default: a file, or a directory for a multi-agent review.
CUSTOM_SKILL = "eval/skills/custom-flink-review-multi"
CUSTOM_SKILL_NAME = "custom-flink-review-multi"  # as in the variants and eval results
# Our skills that older stored reviews were made with.
EARLIER_SKILLS = ("eval/skills/custom-flink-review.md",)


class LabelCheck(BaseModel):
    """A model's opinion on whether an eval commit really introduced its bug."""

    label_ok: bool
    functional_bug: bool
    introduced_by_commit: bool
    reasoning: str


@dataclass(frozen=True)
class Score:
    """One variant's results over a complete eval set or its complete holdout
    split, one result per bug.

    Skill name and model are the ones recorded in the results; the variant file
    may have changed since.
    """

    name: str
    skill: str
    model: str
    eval_set: str
    run: str  # directory name under eval/runs/
    results: tuple[SampleRunResult, ...]
    variant_hash: str
    holdout_only: bool = False
    # Only known while the variant and skill files are still what the run used:
    skill_hash: str = ""
    effort: str = ""
    final_model: str = ""  # the judge of a multi-agent review

    @property
    def current(self) -> bool:
        return bool(self.skill_hash)

    def count(self, verdict: str) -> int:
        return sum(r.judge.verdict == verdict for r in self.results if r.judge)

    def size(self) -> int:
        return len(self.results)

    def only(self, bugs: Collection[str]) -> Score:
        return replace(self, results=tuple(r for r in self.results if r.sample_id in bugs))

    @property
    def noise(self) -> float:
        return statistics.mean(r.judge.likely_noise_findings for r in self.results if r.judge)

    @property
    def cost(self) -> float | None:
        costs = [r.review_usage.reported_cost_usd for r in self.results]
        known = [c for c in costs if c is not None]
        return statistics.mean(known) if len(known) == len(costs) else None

    @property
    def seconds(self) -> float:
        return statistics.mean(r.review_usage.duration_s for r in self.results)

    @property
    def judge_model(self) -> str:
        return next((r.judge.judge_model for r in self.results if r.judge), "")

    @property
    def finished(self) -> datetime:
        return max(datetime.fromisoformat(r.timestamp) for r in self.results)

    def made(self, review: Review) -> bool:
        """Whether a stored review used exactly this skill text, model and effort."""
        meta = review.meta
        return (
            self.current
            and meta.skill_hash == self.skill_hash
            and self.same_model(meta.model, meta.effort)
            and (not self.final_model or self.final_model in meta.model.split(","))
        )

    def matches(self, config: Config) -> bool:
        """Whether new reviews with this config use exactly this setup."""
        return (
            self.current
            and config.review.skill == CUSTOM_SKILL
            and self.same_model(config.models.review, config.review.effort)
            and (not self.final_model or self.final_model == config.models.verify)
        )

    def same_model(self, model: str, effort: str) -> bool:
        # The backend reports every model a run used, joined with commas.
        return self.model in model.split(",") and _effort(effort) == self.effort


def _effort(value: str | None) -> str:
    return value or "default"


@dataclass(frozen=True)
class Quality:
    skill_text: str = ""
    headline: Score | None = None
    # The headline's setup on bugs of another set that were kept out of tuning.
    holdout: Score | None = None
    comparison: tuple[Score, ...] = ()
    truth: dict[str, GroundTruth] = field(default_factory=dict)
    labels: dict[str, LabelCheck] = field(default_factory=dict)  # for the headline's bugs

    def confirmed(self) -> Score | None:
        """The headline without the bugs whose commit the label check rejected or skipped."""
        if not (self.headline and self.labels):
            return None
        score = self.headline.only({bug for bug, check in self.labels.items() if check.label_ok})
        return score if score.results else None

    def result(self, bug: str) -> SampleRunResult | None:
        scores = [s for s in (self.headline, self.holdout) if s]
        return next((r for s in scores for r in s.results if r.sample_id == bug), None)


class QualityStore:
    def __init__(self, root: Path) -> None:
        self._root = root
        self._lock = threading.Lock()
        self._loaded: Quality | None = None

    def get(self) -> Quality:
        with self._lock:
            if self._loaded is None:
                self._loaded = load_quality(self._root)
            return self._loaded


def load_quality(root: Path) -> Quality:
    skill = root / CUSTOM_SKILL
    if not skill.exists():
        return Quality()
    by_run: dict[str, list[Score]] = {}
    for run_dir in sorted((root / "eval" / "runs").glob("*/")):
        by_run[run_dir.name] = _complete_scores(root, run_dir)

    # The biggest eval set wins, then the skill as it is now, then the newest run.
    custom = [s for scores in by_run.values() for s in scores if s.skill == CUSTOM_SKILL_NAME]
    full = [s for s in custom if not s.holdout_only]
    headline = max(full, key=lambda s: (s.size(), s.current, s.finished), default=None)
    holdout = max(
        (
            s
            for s in custom
            if headline
            and s.holdout_only
            and s.eval_set != headline.eval_set
            and s.variant_hash == headline.variant_hash
        ),
        key=lambda s: (s.size(), s.finished),
        default=None,
    )
    truth = {}
    for result in [r for s in (headline, holdout) if s for r in s.results]:
        try:
            truth[result.sample_id] = load_ground_truth(result.sample_id, root=root)
        except (OSError, ValueError) as e:
            log.warning("no ground truth for %s: %s", result.sample_id, e)

    # The run that compares the most skills, the newest if there are several.
    full_runs = [[s for s in scores if not s.holdout_only] for scores in by_run.values()]
    comparison: list[Score] = max(
        (scores for scores in full_runs if len({s.skill for s in scores}) > 1),
        key=lambda scores: (len({s.skill for s in scores}), max(s.finished for s in scores)),
        default=[],
    )
    comparison = sorted(comparison, key=lambda s: (-s.count("caught"), s.noise))
    return Quality(
        skill_text=_skill_text(skill),
        headline=headline,
        holdout=holdout,
        comparison=tuple(comparison),
        truth=truth,
        labels=_load_labels(root, headline.eval_set) if headline else {},
    )


def _skill_text(skill: Path) -> str:
    """The skill file, or every file of a skill directory under its name."""
    if not skill.is_dir():
        return skill.read_text(encoding="utf-8")
    # In reading order: what all specialists get, each specialist, then the judge.
    files = [skill / "shared.md", *sorted(skill.glob("specialists/*.md")), skill / "judge.md"]
    return "\n\n".join(
        f"=== {file.relative_to(skill)} ===\n\n{file.read_text(encoding='utf-8').strip()}"
        for file in files
    )


def _load_labels(root: Path, eval_set: str) -> dict[str, LabelCheck]:
    path = root / "eval" / "truth" / f"label_check_{eval_set}.json"
    if not path.is_file():
        return {}
    try:
        return TypeAdapter(dict[str, LabelCheck]).validate_json(path.read_text(encoding="utf-8"))
    except (OSError, ValidationError) as e:
        log.warning("skipping unreadable label check %s: %s", path, e)
        return {}


def _complete_scores(root: Path, run_dir: Path) -> list[Score]:
    """Scores of the variants that have a judged result for every bug in the set
    or in its holdout split."""
    groups: dict[tuple[str, str, str], dict[str, SampleRunResult]] = defaultdict(dict)
    for path in sorted(run_dir.glob("*/*.json")):
        try:
            result = SampleRunResult.model_validate_json(path.read_text(encoding="utf-8"))
        except (OSError, ValidationError) as e:
            log.warning("skipping unreadable eval result %s: %s", path, e)
            continue
        if result.judge is None or result.error:
            continue
        group = groups[result.variant_name, result.variant_hash, result.eval_set]
        known = group.get(result.sample_id)
        if known is None or result.repeat > known.repeat:
            group[result.sample_id] = result

    scores = []
    for (name, variant_hash, eval_set), results in groups.items():
        try:
            samples = load_eval_set(eval_set, root=root).samples
        except (OSError, ValueError) as e:
            log.warning("skipping eval results of %s in %s: %s", name, run_dir.name, e)
            continue
        everything = {s.id for s in samples}
        holdout = {s.id for s in samples if s.split == "holdout"}
        if not results or results.keys() not in (everything, holdout):
            continue
        ordered = tuple(results[key] for key in sorted(results, reverse=True))
        first = ordered[0]
        score = Score(
            name=name,
            skill=first.skill,
            model=first.model,
            eval_set=eval_set,
            run=run_dir.name,
            results=ordered,
            variant_hash=variant_hash,
            holdout_only=results.keys() != everything,
        )
        scores.append(_with_current_setup(score, root))
    return scores


def _with_current_setup(score: Score, root: Path) -> Score:
    try:
        variant = load_variant(score.name, root=root)
        if variant.content_hash(root) != score.variant_hash:
            return score
        used = skill_hash(variant.resolved_skill_path(root))
    except (OSError, ValueError):  # the variant is gone; its results still count
        return score
    return replace(
        score,
        skill_hash=used,
        effort=_effort(variant.effort),
        final_model=variant.judge_model or "",
    )
