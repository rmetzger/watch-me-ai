"""Orchestrates (variant x sample x repeat) evaluation runs with caching and ledger logging."""

from __future__ import annotations

import json
import threading
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import UTC, datetime
from pathlib import Path

from flink_reviewer.eval.backends import EvalBackend, EvalRequest
from flink_reviewer.eval.judge import score_review
from flink_reviewer.eval.models import (
    EvalSample,
    EvalSet,
    SampleRunResult,
    UsageRecord,
    VariantConfig,
)
from flink_reviewer.eval.pricing import estimate_cost_usd, load_pricing
from flink_reviewer.eval.report import render_report
from flink_reviewer.git_worktree import CommitInfo, detached_worktree, read_commit_info


def build_review_prompt(sample: EvalSample, commit: CommitInfo, skill_text: str) -> str:
    """Build reviewer prompt from commit info + skill text. NEVER includes ground truth."""
    files_list = "\n".join(f"- `{p}`" for p in commit.changed_files[:60])
    if len(commit.changed_files) > 60:
        files_list += f"\n- ... (+{len(commit.changed_files) - 60} more files)"

    return (
        "## Harness Instructions (local historical commit evaluation)\n"
        f"- You are reviewing commit `HEAD` (`{commit.sha}`) against its parent "
        f"`{commit.parent_sha}` in a read-only local checkout of `apache/flink`.\n"
        "- Do NOT attempt to call GitHub APIs (`gh`), fetch URLs, query external issue trackers, "
        "edit files, or post comments. Output your complete review directly in your final "
        "response.\n"
        "- If the skill instructions below mention checking whether a PR is closed/draft/already "
        "commented on, skip that check and proceed with the review.\n"
        "- If the skill instructions mention spawning sub-agents for parallel checks, you may "
        "do so read-only.\n"
        "- The fixed point / base commit is `"
        f"{commit.parent_sha}`; review `git diff {commit.parent_sha}..HEAD`.\n\n"
        "## Skill Instructions\n"
        f"{skill_text.strip()}\n\n"
        "## Commit Under Review\n"
        f"- Commit: `{commit.sha}`\n"
        f"- Parent: `{commit.parent_sha}`\n"
        f"- Subject: {commit.subject}\n"
        f"- Commit message:\n{commit.body or '(empty)'}\n"
        f"- Changed files ({len(commit.changed_files)}):\n{files_list}\n\n"
        "## Diff (`git diff parent..HEAD`)\n"
        "```diff\n"
        f"{commit.diff}\n"
        "```\n"
    )


def _result_path(run_dir: Path, variant: VariantConfig, sample: EvalSample, repeat: int) -> Path:
    return run_dir / variant.name / f"{sample.id}.r{repeat}.json"


def _append_ledger(ledger_path: Path, result: SampleRunResult) -> None:
    ledger_path.parent.mkdir(parents=True, exist_ok=True)
    entry = {
        "timestamp": result.timestamp,
        "kind": "eval",
        "eval_set": result.eval_set,
        "sample_id": result.sample_id,
        "variant": result.variant_name,
        "variant_hash": result.variant_hash,
        "skill": result.skill,
        "model": result.model,
        "repeat": result.repeat,
        "input_tokens": result.review_usage.input_tokens,
        "output_tokens": result.review_usage.output_tokens,
        "cache_read_input_tokens": result.review_usage.cache_read_input_tokens,
        "cache_creation_input_tokens": result.review_usage.cache_creation_input_tokens,
        "reported_cost_usd": result.review_usage.reported_cost_usd,
        "estimated_cost_usd": result.review_usage.estimated_cost_usd,
        "duration_s": round(result.review_usage.duration_s, 3),
        "judge_verdict": result.judge.verdict if result.judge else None,
        "judge_cost_usd": (
            result.judge.judge_usage.reported_cost_usd
            if result.judge and result.judge.judge_usage
            else None
        ),
        "error": result.error,
    }
    with ledger_path.open("a", encoding="utf-8") as f:
        f.write(json.dumps(entry) + "\n")


def run_eval(
    *,
    root: Path,
    repo: Path,
    eval_set: EvalSet,
    variants: list[VariantConfig],
    backend: EvalBackend | None = None,
    backends: dict[str, EvalBackend] | None = None,
    judge_backend: EvalBackend | None = None,
    run_dir: Path,
    judge_model: str = "claude-sonnet-5-6",
    repeat: int = 1,
    skip_judge: bool = False,
    split: str | None = None,
    sample_ids: set[str] | None = None,
    cache_dir: Path | None = None,
    ledger_path: Path | None = None,
    use_cache: bool = True,
    concurrency: int = 1,
) -> list[SampleRunResult]:
    """Execute evaluation for all selected variants, samples, and repeats."""
    from flink_reviewer.eval.models import load_ground_truth

    def _backend_for(v: VariantConfig) -> EvalBackend:
        if backends and v.backend in backends:
            return backends[v.backend]
        if backend is not None:
            return backend
        raise ValueError(f"No backend configured for variant {v.name!r} ({v.backend!r})")

    scorer_backend = judge_backend or (backends.get("claude-code") if backends else None) or backend
    if not skip_judge and scorer_backend is None:
        raise ValueError("No judge backend configured.")

    samples = eval_set.samples
    if split is not None:
        samples = [s for s in samples if s.split == split]
    if sample_ids is not None:
        samples = [s for s in samples if s.id in sample_ids]

    worktrees_base = (cache_dir or (root / ".cache")) / "worktrees"
    ledger = ledger_path or (root / "runs" / "ledger.jsonl")
    pricing = load_pricing(root=root)

    run_dir.mkdir(parents=True, exist_ok=True)
    all_results: list[SampleRunResult] = []
    ledger_lock = threading.Lock()

    def _run_one(
        sample: EvalSample,
        commit: CommitInfo,
        truth: object,
        wt: Path,
        variant: VariantConfig,
        v_hash: str,
        skill_text: str,
        r: int,
    ) -> SampleRunResult:
        out_file = _result_path(run_dir, variant, sample, r)
        if use_cache and out_file.is_file():
            cached = SampleRunResult.model_validate(
                json.loads(out_file.read_text(encoding="utf-8"))
            )
            if cached.variant_hash == v_hash and cached.error is None:
                print(f"[cache] {sample.id} {variant.name} r{r}", flush=True)
                return cached

        now = datetime.now(UTC).isoformat()
        error_msg: str | None = None
        review_text = ""
        review_usage = UsageRecord()
        judge_verdict = None

        try:
            request = EvalRequest(
                prompt=build_review_prompt(sample, commit, skill_text),
                workdir=wt,
                model=variant.model,
                effort=variant.effort,
                max_budget_usd=variant.max_budget_usd,
                read_only=True,
                timeout_s=variant.timeout_s,
            )
            res = _backend_for(variant).run(request)
            review_text = res.text
            est_cost = estimate_cost_usd(
                model=variant.model,
                usage=res.usage,
                model_usage=res.model_usage,
                pricing=pricing,
            )
            review_usage = UsageRecord(
                input_tokens=res.usage.input_tokens,
                output_tokens=res.usage.output_tokens,
                cache_read_input_tokens=res.usage.cache_read_input_tokens,
                cache_creation_input_tokens=res.usage.cache_creation_input_tokens,
                model_usage=res.model_usage,
                reported_cost_usd=res.reported_cost_usd,
                estimated_cost_usd=est_cost,
                duration_s=res.duration_s,
            )
            if res.is_error:
                error_msg = review_text[:500] or "Backend returned is_error=True"
            elif truth is not None:
                assert scorer_backend is not None
                judge_verdict = score_review(
                    backend=scorer_backend,
                    judge_model=judge_model,
                    truth=truth,  # type: ignore[arg-type]
                    review_text=review_text,
                    workdir=root,
                )
        except Exception as exc:  # capture per-sample failure so remaining run
            error_msg = f"{type(exc).__name__}: {exc}"

        record = SampleRunResult(
            eval_set=eval_set.name,
            sample_id=sample.id,
            subsystem=sample.subsystem,
            split=sample.split,
            introducing_sha=sample.introducing_sha,
            variant_name=variant.name,
            variant_hash=v_hash,
            skill=variant.skill,
            model=variant.model,
            repeat=r,
            review_text=review_text,
            review_usage=review_usage,
            judge=judge_verdict,
            error=error_msg,
            timestamp=now,
        )
        out_file.parent.mkdir(parents=True, exist_ok=True)
        out_file.write_text(record.model_dump_json(indent=2), encoding="utf-8")
        with ledger_lock:
            _append_ledger(ledger, record)
        verdict_txt = judge_verdict.verdict if judge_verdict else ("ERR" if error_msg else "ok")
        cost_txt = (
            f"${review_usage.reported_cost_usd:.2f}"
            if review_usage.reported_cost_usd is not None
            else "n/a"
        )
        print(
            f"[done]  {sample.id} {variant.name} r{r} -> {verdict_txt} "
            f"({cost_txt}, {review_usage.duration_s:.1f}s)",
            flush=True,
        )
        return record

    for sample in samples:
        commit = read_commit_info(repo, sample.introducing_sha, sample.parent_sha)
        truth = None if skip_judge else load_ground_truth(sample.id, root=root)

        with detached_worktree(repo, sample.introducing_sha, worktrees_base) as wt:
            jobs = [
                (variant, variant.content_hash(root), variant.resolved_skill_path(root), r)
                for variant in variants
                for r in range(1, repeat + 1)
            ]
            if concurrency <= 1:
                for variant, v_hash, skill_path, r in jobs:
                    all_results.append(
                        _run_one(
                            sample,
                            commit,
                            truth,
                            wt,
                            variant,
                            v_hash,
                            skill_path.read_text(encoding="utf-8"),
                            r,
                        )
                    )
            else:
                with ThreadPoolExecutor(max_workers=concurrency) as pool:
                    futures = [
                        pool.submit(
                            _run_one,
                            sample,
                            commit,
                            truth,
                            wt,
                            variant,
                            v_hash,
                            skill_path.read_text(encoding="utf-8"),
                            r,
                        )
                        for variant, v_hash, skill_path, r in jobs
                    ]
                    for fut in as_completed(futures):
                        all_results.append(fut.result())

    report_md = render_report(all_results, title=f"Eval: {eval_set.name}")
    (run_dir / "report.md").write_text(report_md, encoding="utf-8")
    return all_results
