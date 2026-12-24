"""Orchestrates (variant x sample x repeat) evaluation runs with caching and ledger logging."""

from __future__ import annotations

import hashlib
import json
import os
import shutil
import tempfile
import threading
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import UTC, datetime
from pathlib import Path

from pydantic import ValidationError

from flink_reviewer.eval.audit import audit_review
from flink_reviewer.eval.backends import EvalBackend, EvalRequest
from flink_reviewer.eval.judge import score_review, scoring_identity
from flink_reviewer.eval.models import (
    AuditResult,
    EvalSample,
    EvalSet,
    GroundTruth,
    SampleRunResult,
    StageRecord,
    UsageRecord,
    VariantConfig,
)
from flink_reviewer.eval.multi_agent import VERIFY_DIR, MultiAgentReviewer
from flink_reviewer.eval.pricing import estimate_cost_usd, load_pricing
from flink_reviewer.eval.report import load_run_results, render_report
from flink_reviewer.git_worktree import CommitInfo, isolated_checkout, read_commit_info

HARNESS_PROMPT_VERSION = "v1"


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


def build_commit_prompt(sample: EvalSample, commit: CommitInfo) -> str:
    """Harness rules, commit message and diff, without a skill (multi-agent stages add theirs)."""
    return build_review_prompt(sample, commit, "The instructions follow after the diff.")


def build_commit_brief(sample: EvalSample, commit: CommitInfo) -> str:
    """The commit prompt without the diff, for agents that need only a small part of it."""
    prompt = build_review_prompt(sample, commit, "The instructions follow below.")
    head = prompt[: prompt.rindex("## Diff (`git diff parent..HEAD`)\n")]
    return (
        f"{head}The diff is not included. Read the parts you need with "
        f"`git diff {commit.parent_sha}..HEAD -- <file>`.\n"
    )


def review_input_identity(
    variant_hash: str,
    sample: EvalSample,
    review_prompt: str,
) -> str:
    """Stable hash of all inputs that affect the reviewer's output."""
    h = hashlib.sha256()
    h.update(HARNESS_PROMPT_VERSION.encode("utf-8"))
    h.update(b"\0")
    h.update(variant_hash.encode("utf-8"))
    h.update(b"\0")
    h.update(sample.introducing_sha.encode("utf-8"))
    h.update(b"\0")
    h.update(sample.parent_sha.encode("utf-8"))
    h.update(b"\0")
    h.update(review_prompt.encode("utf-8"))
    return h.hexdigest()[:12]


def _atomic_write_text(path: Path, content: str) -> None:
    """Write ``content`` to a temp file in the same directory and replace ``path`` atomically."""
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=f".{path.name}.", suffix=".tmp", dir=str(path.parent))
    tmp_path = Path(tmp_name)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            f.write(content)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp_path, path)
    except Exception:
        tmp_path.unlink(missing_ok=True)
        raise


def _load_cached_result(path: Path) -> SampleRunResult | None:
    """Load a cached result, returning None if missing or damaged."""
    if not path.is_file():
        return None
    try:
        return SampleRunResult.model_validate(json.loads(path.read_text(encoding="utf-8")))
    except (OSError, json.JSONDecodeError, ValidationError):
        return None


def _review_matches_cache(
    cached: SampleRunResult,
    *,
    variant_hash: str,
    sample: EvalSample,
    review_hash: str,
) -> bool:
    if cached.review_error is not None:
        return False
    if cached.review_input_hash:
        return cached.review_input_hash == review_hash
    # Legacy artifact written before review_input_hash existed: reuse only if clean & matching.
    return (
        cached.error is None
        and cached.variant_hash == variant_hash
        and cached.introducing_sha == sample.introducing_sha
    )


def _judge_matches_cache(
    cached: SampleRunResult,
    *,
    judge_model: str,
    score_hash: str,
) -> bool:
    if cached.judge is None or cached.judge_error is not None:
        return False
    if cached.judge.judge_model != judge_model:
        return False
    if cached.scoring_hash:
        return cached.scoring_hash == score_hash
    return cached.error is None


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
    checkout_base: Path | None = None,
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

    ledger = ledger_path or (root / "runs" / "ledger.jsonl")
    pricing = load_pricing(root=root)

    run_dir.mkdir(parents=True, exist_ok=True)
    all_results: list[SampleRunResult] = []
    ledger_lock = threading.Lock()

    # Runs take long enough that skills get edited meanwhile. Work on a copy, so every
    # sample sees the files that variant_hash was computed from.
    snapshot = tempfile.TemporaryDirectory(prefix="flink-eval-skills-")
    skills: dict[str, tuple[str, Path]] = {}
    for v in variants:
        v_hash = v.content_hash(root)
        source = v.resolved_skill_path(root)
        copy = Path(snapshot.name) / v_hash / source.name
        if source.is_dir():
            shutil.copytree(source, copy, dirs_exist_ok=True)
            if v.verify_path is not None:
                shutil.copytree(root / v.verify_path, copy / VERIFY_DIR, dirs_exist_ok=True)
        else:
            copy.parent.mkdir(exist_ok=True)
            shutil.copyfile(source, copy)
        skills[v.name] = (v_hash, copy)

    def _run_one(
        sample: EvalSample,
        commit: CommitInfo,
        truth: GroundTruth | None,
        checkout_dir: Path,
        variant: VariantConfig,
        v_hash: str,
        skill_path: Path,
        r: int,
    ) -> SampleRunResult:
        out_file = _result_path(run_dir, variant, sample, r)
        multi_agent = variant.pipeline == "multi-agent"
        # The skill files of a multi-agent variant are covered by v_hash.
        review_prompt = (
            build_commit_prompt(sample, commit)
            if multi_agent
            else build_review_prompt(sample, commit, skill_path.read_text(encoding="utf-8"))
        )
        r_hash = review_input_identity(v_hash, sample, review_prompt)
        s_hash = scoring_identity(judge_model, truth) if truth is not None else ""

        cached = _load_cached_result(out_file) if use_cache else None
        review_cached = cached is not None and _review_matches_cache(
            cached, variant_hash=v_hash, sample=sample, review_hash=r_hash
        )
        judge_cached = (
            review_cached
            and cached is not None
            and not skip_judge
            and _judge_matches_cache(cached, judge_model=judge_model, score_hash=s_hash)
        )

        if review_cached and cached is not None and (skip_judge or judge_cached):
            print(f"[cache] {sample.id} {variant.name} r{r}", flush=True)
            return cached

        now = datetime.now(UTC).isoformat()
        review_error: str | None = None
        judge_error: str | None = None
        review_text = ""
        review_usage = UsageRecord()
        judge_verdict = None
        reused_review = False
        stages: list[StageRecord] = []
        audit: AuditResult | None = None

        if review_cached and cached is not None:
            review_text = cached.review_text
            review_usage = cached.review_usage
            stages = cached.stages
            audit = cached.audit
            reused_review = True
        else:
            try:
                if multi_agent:
                    res, stages = MultiAgentReviewer(
                        _backend_for(variant), root / ".cache" / "eval-stages"
                    ).review(
                        commit_prompt=review_prompt,
                        commit_brief=build_commit_brief(sample, commit),
                        skill_dir=skill_path,
                        variant=variant,
                        workdir=checkout_dir,
                        repeat=r,
                    )
                else:
                    request = EvalRequest(
                        prompt=review_prompt,
                        workdir=checkout_dir,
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
                    review_error = review_text[:500] or "Backend returned is_error=True"
            except Exception as exc:
                review_error = f"{type(exc).__name__}: {exc}"

        if review_error is None and truth is not None:
            assert scorer_backend is not None
            try:
                judge_verdict = score_review(
                    backend=scorer_backend,
                    judge_model=judge_model,
                    truth=truth,
                    review_text=review_text,
                    timeout_s=180,
                )
            except Exception as exc:
                judge_error = f"{type(exc).__name__}: {exc}"

        combined_error = review_error or (f"judge: {judge_error}" if judge_error else None)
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
            error=combined_error,
            review_error=review_error,
            judge_error=judge_error,
            review_input_hash=r_hash,
            scoring_hash=s_hash if judge_verdict is not None else "",
            stages=stages,
            audit=audit,
            timestamp=now,
        )
        _atomic_write_text(out_file, record.model_dump_json(indent=2))
        with ledger_lock:
            _append_ledger(ledger, record)
        verdict_txt = (
            judge_verdict.verdict if judge_verdict else ("ERR" if combined_error else "ok")
        )
        tag = "[rejudge]" if reused_review else "[done]  "
        cost_txt = (
            f"${review_usage.reported_cost_usd:.2f}"
            if review_usage.reported_cost_usd is not None
            else "n/a"
        )
        print(
            f"{tag} {sample.id} {variant.name} r{r} -> {verdict_txt} "
            f"({cost_txt}, {review_usage.duration_s:.1f}s)",
            flush=True,
        )
        return record

    def _run_sample(sample: EvalSample) -> list[SampleRunResult]:
        commit = read_commit_info(repo, sample.introducing_sha, sample.parent_sha)
        truth = None if skip_judge else load_ground_truth(sample.id, root=root)
        sample_results: list[SampleRunResult] = []
        with isolated_checkout(
            repo,
            sample.introducing_sha,
            sample.parent_sha,
            base_dir=checkout_base,
        ) as checkout_dir:
            jobs = [
                (variant, *skills[variant.name], r)
                for variant in variants
                for r in range(1, repeat + 1)
            ]
            # If only one sample is selected, fan out across variants; otherwise fan out across
            # samples so single-variant runs scale with --concurrency too.
            if concurrency > 1 and len(samples) == 1 and len(jobs) > 1:
                pool = ThreadPoolExecutor(max_workers=concurrency)
                try:
                    futures = [
                        pool.submit(
                            _run_one,
                            sample,
                            commit,
                            truth,
                            checkout_dir,
                            variant,
                            v_hash,
                            skill_path,
                            r,
                        )
                        for variant, v_hash, skill_path, r in jobs
                    ]
                    for fut in as_completed(futures):
                        sample_results.append(fut.result())
                except BaseException:
                    pool.shutdown(wait=True, cancel_futures=True)
                    raise
                else:
                    pool.shutdown(wait=True)
            else:
                for variant, v_hash, skill_path, r in jobs:
                    sample_results.append(
                        _run_one(
                            sample,
                            commit,
                            truth,
                            checkout_dir,
                            variant,
                            v_hash,
                            skill_path,
                            r,
                        )
                    )
        return sample_results

    if concurrency > 1 and len(samples) > 1:
        pool = ThreadPoolExecutor(max_workers=concurrency)
        try:
            futures = [pool.submit(_run_sample, sample) for sample in samples]
            for fut in as_completed(futures):
                all_results.extend(fut.result())
        except BaseException:
            pool.shutdown(wait=True, cancel_futures=True)
            raise
        else:
            pool.shutdown(wait=True)
    else:
        for sample in samples:
            all_results.extend(_run_sample(sample))

    snapshot.cleanup()

    # Render report.md from every artifact in run_dir so filtered retries keep the full population.
    full_results = load_run_results(run_dir)
    report_md = render_report(full_results, title=f"Eval: {eval_set.name}")
    _atomic_write_text(run_dir / "report.md", report_md)
    return all_results


def audit_run(
    *,
    repo: Path,
    eval_set: EvalSet,
    run_dir: Path,
    backend: EvalBackend,
    model: str,
    sample_ids: set[str] | None = None,
    concurrency: int = 1,
) -> None:
    """Audit the reviews in ``run_dir`` that have no audit yet and update them in place."""
    samples = {s.id: s for s in eval_set.samples}
    todo = []
    for path in sorted(run_dir.glob("*/*.json")):
        res = _load_cached_result(path)
        if res is None or res.review_error or res.sample_id not in samples:
            continue
        if sample_ids is not None and res.sample_id not in sample_ids:
            continue
        if res.audit is None or res.audit.model != model:
            todo.append((path, res))

    def _audit(path: Path, res: SampleRunResult) -> None:
        sample = samples[res.sample_id]
        commit = read_commit_info(repo, sample.introducing_sha, sample.parent_sha)
        try:
            with isolated_checkout(repo, sample.introducing_sha, sample.parent_sha) as workdir:
                audit = audit_review(
                    backend=backend,
                    model=model,
                    commit_prompt=build_commit_prompt(sample, commit),
                    review_text=res.review_text,
                    workdir=workdir,
                )
        except Exception as exc:
            print(f"[audit]  {res.sample_id} {res.variant_name} ERR {exc}"[:300], flush=True)
            return
        updated = res.model_copy(update={"audit": audit})
        _atomic_write_text(path, updated.model_dump_json(indent=2))
        accepted = sum(f.accepted for f in audit.findings)
        print(
            f"[audit]  {res.sample_id} {res.variant_name} r{res.repeat} "
            f"accepted {accepted}/{len(audit.findings)}",
            flush=True,
        )

    with ThreadPoolExecutor(max_workers=concurrency) as pool:
        for fut in [pool.submit(_audit, p, r) for p, r in todo]:
            fut.result()
    _atomic_write_text(
        run_dir / "report.md",
        render_report(load_run_results(run_dir), title=f"Eval: {eval_set.name}"),
    )
