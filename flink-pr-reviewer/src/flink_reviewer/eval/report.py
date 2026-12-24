"""Markdown comparison report generator for evaluation runs."""

from __future__ import annotations

import json
import statistics
from collections import defaultdict
from pathlib import Path

from flink_reviewer.eval.models import SampleRunResult


def load_run_results(run_dir: Path) -> list[SampleRunResult]:
    results: list[SampleRunResult] = []
    for path in sorted(run_dir.rglob("*.json")):
        if path.name == "meta.json":
            continue
        results.append(SampleRunResult.model_validate(json.loads(path.read_text(encoding="utf-8"))))
    return results


def _effective_cost(res: SampleRunResult) -> float | None:
    if res.review_usage.reported_cost_usd is not None:
        return res.review_usage.reported_cost_usd
    return res.review_usage.estimated_cost_usd


def _review_succeeded(res: SampleRunResult) -> bool:
    if res.review_error is not None:
        return False
    if res.error is None:
        return True
    # Judge-only failure after a completed review still has recorded review output/usage.
    return bool(res.review_text) or res.review_usage.duration_s > 0.0


def _fmt_float(value: float | None, fmt: str = ".2f", prefix: str = "") -> str:
    if value is None:
        return "n/a"
    return f"{prefix}{value:{fmt}}"


def _mean_spread(values: list[float]) -> str:
    if not values:
        return "n/a"
    if len(values) == 1:
        return f"{values[0]:.1f}%"
    mean = statistics.mean(values)
    spread = (max(values) - min(values)) / 2.0
    return f"{mean:.1f}% ± {spread:.1f}%"


def validate_report_consistency(results: list[SampleRunResult]) -> None:
    """Reject mixed variant hashes/models or mixed judge models in a single report."""
    by_variant: dict[str, set[tuple[str, str, str]]] = defaultdict(set)
    judge_models: set[str] = set()
    for res in results:
        by_variant[res.variant_name].add((res.variant_hash, res.skill, res.model))
        if res.judge is not None and res.judge.judge_model:
            judge_models.add(res.judge.judge_model)

    for variant_name, identities in sorted(by_variant.items()):
        if len(identities) > 1:
            details = ", ".join(
                f"{v_hash} ({skill}/{model})" for v_hash, skill, model in sorted(identities)
            )
            raise ValueError(
                f"Mixed identities for variant {variant_name!r} in run directory: {details}. "
                "Use a fresh --run-dir or re-run stale samples."
            )

    if len(judge_models) > 1:
        models_str = ", ".join(sorted(judge_models))
        raise ValueError(
            f"Mixed judge models in run directory: {models_str}. "
            "Re-score with one pinned --judge-model before comparing."
        )


def render_report(results: list[SampleRunResult], *, title: str = "Flink PR Reviewer Eval") -> str:
    if not results:
        return f"# {title}\n\nNo results found.\n"

    validate_report_consistency(results)

    by_variant: dict[str, list[SampleRunResult]] = defaultdict(list)
    for res in results:
        by_variant[res.variant_name].append(res)

    lines = [
        f"# {title}",
        "",
        "## Summary by Variant",
        "",
        (
            "| Variant | Skill | Model | Hash | Samples | Caught | Partial | Missed | "
            "Recall (mean ± spread) | Findings / review | Noise / review | Accepted (audit) | "
            "Avg tokens | Avg cost / review | Total cost | Avg time |"
        ),
        (
            "| --- | --- | --- | --- | ---: | ---: | ---: | ---: | --- | ---: | ---: | "
            "--- | ---: | ---: | ---: | ---: |"
        ),
    ]

    for variant_name in sorted(by_variant):
        items = by_variant[variant_name]
        first = items[0]
        judged = [r for r in items if r.judge is not None and r.error is None]
        caught = sum(1 for r in judged if r.judge and r.judge.verdict == "caught")
        partial = sum(1 for r in judged if r.judge and r.judge.verdict == "partial")
        missed = sum(1 for r in judged if r.judge and r.judge.verdict == "missed")

        by_repeat: dict[int, list[SampleRunResult]] = defaultdict(list)
        for r in judged:
            by_repeat[r.repeat].append(r)
        repeat_recalls = [
            100.0 * sum(1 for r in grp if r.judge and r.judge.verdict == "caught") / len(grp)
            for grp in by_repeat.values()
            if grp
        ]
        recall_str = _mean_spread(repeat_recalls)

        avg_findings = (
            statistics.mean(r.judge.total_findings for r in judged if r.judge) if judged else None
        )
        avg_noise = (
            statistics.mean(r.judge.likely_noise_findings for r in judged if r.judge)
            if judged
            else None
        )

        # Include all completed reviews in token/time averages and every recorded review cost
        # in cost totals, even if a subsequent judge call failed.
        reviewed_items = [r for r in items if _review_succeeded(r)]
        avg_tokens = (
            statistics.mean(
                r.review_usage.input_tokens
                + r.review_usage.output_tokens
                + r.review_usage.cache_read_input_tokens
                + r.review_usage.cache_creation_input_tokens
                for r in reviewed_items
            )
            if reviewed_items
            else None
        )
        costs = [c for r in items if (c := _effective_cost(r)) is not None]
        avg_cost = statistics.mean(costs) if costs else None
        total_cost = sum(costs) if costs else None
        avg_time = (
            statistics.mean(r.review_usage.duration_s for r in reviewed_items)
            if reviewed_items
            else None
        )

        audits = [r.audit for r in items if r.audit is not None]
        audited = [f for a in audits for f in a.findings]
        audit_txt = "n/a"
        if audited:
            accepted = sum(f.accepted for f in audited)
            audit_txt = (
                f"{100.0 * accepted / len(audited):.0f}% ({accepted}/{len(audited)} findings, "
                f"{len(audits)} reviews)"
            )

        tokens_txt = f"{avg_tokens:,.0f}" if avg_tokens is not None else "n/a"
        time_txt = f"{avg_time:.1f}s" if avg_time is not None else "n/a"
        lines.append(
            f"| `{variant_name}` | `{first.skill}` | `{first.model}` | `{first.variant_hash}` "
            f"| {len(reviewed_items)}/{len(items)} | {caught} | {partial} | {missed} "
            f"| {recall_str} | {_fmt_float(avg_findings, '.1f')} | {_fmt_float(avg_noise, '.1f')} "
            f"| {audit_txt} | {tokens_txt} "
            f"| {_fmt_float(avg_cost, '.3f', '$')} | {_fmt_float(total_cost, '.2f', '$')} "
            f"| {time_txt} |"
        )

    # Per-sample matrix (using latest repeat per variant x sample)
    sample_ids = sorted({r.sample_id for r in results})
    variants = sorted(by_variant)
    latest: dict[tuple[str, str], SampleRunResult] = {}
    for r in results:
        key = (r.sample_id, r.variant_name)
        if key not in latest or r.repeat >= latest[key].repeat:
            latest[key] = r

    lines.extend(["", "## Per-Sample Verdict Matrix", ""])
    lines.append("| Sample | Split | Subsystem | " + " | ".join(f"`{v}`" for v in variants) + " |")
    lines.append("| --- | --- | --- | " + " | ".join("---" for _ in variants) + " |")

    sample_meta = {r.sample_id: (r.split, r.subsystem) for r in results}
    for sid in sample_ids:
        split, subsys = sample_meta[sid]
        cells = []
        for v in variants:
            res = latest.get((sid, v))
            if res is None:
                cells.append("—")
            elif res.error:
                cost = _effective_cost(res)
                cost_txt = f" ({_fmt_float(cost, '.2f', '$')})" if cost is not None else ""
                cells.append(f"ERR{cost_txt}")
            elif res.judge is None:
                cells.append("unjudged")
            else:
                cost = _effective_cost(res)
                cost_txt = f" ({_fmt_float(cost, '.2f', '$')})" if cost is not None else ""
                cells.append(f"{res.judge.verdict}{cost_txt}")
        lines.append(f"| `{sid}` | {split} | `{subsys}` | " + " | ".join(cells) + " |")

    return "\n".join(lines) + "\n"
