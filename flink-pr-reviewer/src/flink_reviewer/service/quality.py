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
from dataclasses import dataclass
from pathlib import Path

from pydantic import ValidationError

from flink_reviewer.eval.models import (
    GroundTruth,
    SampleRunResult,
    VariantConfig,
    load_eval_set,
    load_ground_truth,
    load_variant,
)
from flink_reviewer.review.schema import Review

log = logging.getLogger(__name__)

CUSTOM_SKILL = "eval/skills/custom-flink-review.md"


@dataclass(frozen=True)
class Score:
    """One variant's results over a complete eval set, one result per bug."""

    variant: VariantConfig
    eval_set: str
    run: str  # directory name under eval/runs/
    current: bool  # made with the variant and skill as they are now
    results: tuple[SampleRunResult, ...]

    def count(self, verdict: str, split: str | None = None) -> int:
        return sum(
            r.judge.verdict == verdict and split in (None, r.split) for r in self.results if r.judge
        )

    def size(self, split: str | None = None) -> int:
        return sum(split in (None, r.split) for r in self.results)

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
    def date(self) -> str:
        return max(r.timestamp for r in self.results)[:10]

    def made(self, review: Review) -> bool:
        """Whether a stored review used this skill and model."""
        return review.meta.skill == self.variant.skill_path and self.uses(review.meta.model)

    def uses(self, model: str) -> bool:
        # The backend reports every model a run used, joined with commas.
        return self.variant.model in model.split(",")


@dataclass(frozen=True)
class Quality:
    skill_text: str = ""
    headline: Score | None = None
    comparison: tuple[Score, ...] = ()
    truth: dict[str, GroundTruth] | None = None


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
    if not skill.is_file():
        return Quality()
    by_run: dict[str, list[Score]] = {}
    for run_dir in sorted((root / "eval" / "runs").glob("*/")):
        by_run[run_dir.name] = _complete_scores(root, run_dir)

    # The biggest eval set wins, then the skill as it is now, then the newest run.
    custom = [
        s for scores in by_run.values() for s in scores if s.variant.skill_path == CUSTOM_SKILL
    ]
    headline = max(custom, key=lambda s: (s.size(), s.current, s.date), default=None)
    truth = {}
    for result in headline.results if headline else ():
        try:
            truth[result.sample_id] = load_ground_truth(result.sample_id, root=root)
        except (OSError, ValueError) as e:
            log.warning("no ground truth for %s: %s", result.sample_id, e)

    # The run that compares the most skills, the newest if there are several.
    comparison: list[Score] = []
    for scores in by_run.values():
        skills = {s.variant.skill for s in scores}
        if len(skills) > 1 and len(skills) >= len({s.variant.skill for s in comparison}):
            comparison = scores
    comparison = sorted(comparison, key=lambda s: (-s.count("caught"), s.noise))
    return Quality(skill.read_text(encoding="utf-8"), headline, tuple(comparison), truth)


def _complete_scores(root: Path, run_dir: Path) -> list[Score]:
    """Scores of the variants that have a judged result for every bug in the set."""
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
            variant = load_variant(name, root=root)
            wanted = {s.id for s in load_eval_set(eval_set, root=root).samples}
            current = variant.content_hash(root) == variant_hash
        except (OSError, ValueError) as e:
            log.warning("skipping eval results of %s in %s: %s", name, run_dir.name, e)
            continue
        if wanted and wanted == results.keys():
            ordered = tuple(results[key] for key in sorted(results, reverse=True))
            scores.append(Score(variant, eval_set, run_dir.name, current, ordered))
    return scores
