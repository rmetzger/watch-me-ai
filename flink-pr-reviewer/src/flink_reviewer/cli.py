"""Command-line interface: `flink-reviewer`."""

from __future__ import annotations

import getpass
import logging
import os
from datetime import UTC, datetime
from pathlib import Path
from typing import Annotated

import typer

from flink_reviewer import __version__
from flink_reviewer.config import Config, load_config, project_root

app = typer.Typer(
    help="Agentic reviewer for Apache Flink pull requests.",
    no_args_is_help=True,
    add_completion=False,
)
eval_app = typer.Typer(
    help="Evaluate review skills and models on historical Apache Flink bugs.",
    no_args_is_help=True,
)
app.add_typer(eval_app, name="eval")

ConfigOption = Annotated[
    Path | None,
    typer.Option(
        "--config",
        help="Extra TOML file merged over the defaults (also: FLINK_REVIEWER_CONFIG).",
        exists=True,
        dir_okay=False,
    ),
]
PrArgs = Annotated[list[str], typer.Argument(help="PR numbers or URLs.")]


def _print_version(value: bool) -> None:
    if value:
        typer.echo(__version__)
        raise typer.Exit()


@app.callback()
def main(
    version: Annotated[
        bool,
        typer.Option(
            "--version", help="Show the version and exit.", is_eager=True, callback=_print_version
        ),
    ] = False,
) -> None:
    """Agentic reviewer for Apache Flink pull requests."""


@app.command("config")
def show_config(config: ConfigOption = None) -> None:
    """Print the effective configuration as JSON."""
    typer.echo(load_config(config).model_dump_json(indent=2))


@app.command("mirror-sync")
def mirror_sync(
    force: Annotated[bool, typer.Option(help="Fetch even within the fetch interval.")] = False,
    config: ConfigOption = None,
) -> None:
    """Create or update the local apache/flink mirror (one incremental fetch)."""
    cfg = load_config(config)
    fetched = _mirror(cfg).sync_base(force=force)
    typer.echo("mirror updated" if fetched else "mirror is fresh; nothing fetched")


@app.command("fetch")
def fetch(prs: PrArgs, config: ConfigOption = None) -> None:
    """Fetch PR snapshots (GitHub API) and PR heads (git) for later review."""
    from flink_reviewer.fetch.github import GitHubClient, fetch_pr_snapshot, github_token
    from flink_reviewer.fetch.http import (
        BudgetExceededError,
        HttpClient,
        HttpError,
        RateLimitedError,
    )

    cfg = load_config(config)
    mirror = _mirror(cfg)
    mirror.sync_base()
    http = HttpClient(cfg.fair_use, cfg.paths.cache_dir)
    failed = False
    try:
        github = GitHubClient(http, github_token())
        for number in _pr_numbers(prs, cfg):
            try:
                snapshot, changed = fetch_pr_snapshot(
                    github, cfg.upstream.repo, number, cfg.paths.data_dir
                )
            except HttpError as e:
                typer.echo(f"#{number}: GitHub error: {e}")
                failed = True
                if e.status in (401, 403):  # auth problem: same for every PR, stop asking
                    break
                continue
            except (BudgetExceededError, RateLimitedError) as e:
                typer.echo(f"stopping: {e}")
                failed = True
                break
            fetched = mirror.ensure_pr(number, snapshot["pr"]["head_sha"])
            typer.echo(
                f"#{number}: snapshot {'updated' if changed else 'unchanged'}, "
                f"head {snapshot['pr']['head_sha'][:12]} "
                f"{'fetched' if fetched else 'already in mirror'}"
            )
        typer.echo(f"requests today: {http.requests_today()}")
    finally:
        http.close()
    if failed:
        raise typer.Exit(1)


@app.command("review")
def review(
    prs: PrArgs,
    force: Annotated[bool, typer.Option(help="Review again at the same commit.")] = False,
    allow_large: Annotated[bool, typer.Option(help="Ignore the diff size limit.")] = False,
    config: ConfigOption = None,
) -> None:
    """Review fetched PRs and write reviews/<pr>/<sha>.json and .md."""
    from flink_reviewer.backends import BackendError, make_backend
    from flink_reviewer.fetch.github import load_snapshot
    from flink_reviewer.render.markdown import render
    from flink_reviewer.review.pipeline import ReviewSkippedError, review_pr

    cfg = load_config(config)
    mirror = _mirror(cfg)
    backend = make_backend(cfg)
    failed = False
    for number in _pr_numbers(prs, cfg):
        snapshot = load_snapshot(cfg.paths.data_dir, number)
        if snapshot is None:
            typer.echo(f"#{number}: no snapshot; run `flink-reviewer fetch {number}` first")
            failed = True
            continue
        typer.echo(f"#{number}: reviewing {snapshot['pr']['title']!r} ...")
        try:
            result, path = review_pr(
                cfg, snapshot, mirror, backend, force=force, allow_large=allow_large
            )
        except ReviewSkippedError as e:
            hint = {"reviewed": "--force", "too-large": "--allow-large"}[e.reason]
            typer.echo(f"#{number}: skipped: {e} (use {hint})")
            continue
        except BackendError as e:
            typer.echo(f"#{number}: backend failed: {e}")
            failed = True
            continue
        path.with_suffix(".md").write_text(render(result))
        cost = result.meta.cost_usd_estimate
        typer.echo(
            f"#{number}: {result.verdict}, {len(result.comments)} comments "
            f"({len(result.unanchored)} unanchored), {result.meta.duration_s:.0f}s"
            + (f", ~${cost:.2f}" if cost else "")
            + f" -> {path.with_suffix('.md')}"
        )
    if failed:
        raise typer.Exit(1)


@app.command("web")
def web(config: ConfigOption = None) -> None:
    """Run the review website with the submit form (localhost only)."""
    from flink_reviewer.service.web import serve

    _setup_logging()
    serve(load_config(config))


@app.command("worker")
def worker(config: ConfigOption = None) -> None:
    """Run the review worker: review queued PRs, one at a time."""
    from flink_reviewer.service.worker import run_worker

    _setup_logging()
    run_worker(load_config(config))


@app.command("submit")
def submit(
    prs: PrArgs,
    force: Annotated[bool, typer.Option(help="Review again at the same commit.")] = False,
    allow_large: Annotated[bool, typer.Option(help="Ignore the diff size limit.")] = False,
    config: ConfigOption = None,
) -> None:
    """Queue PRs for the worker, like the website's submit form."""
    from flink_reviewer.service.queue import QueueFullError, open_queue

    cfg = load_config(config)
    queue = open_queue(cfg)
    for number in _pr_numbers(prs, cfg):
        try:
            job, created = queue.submit(
                cfg.upstream.repo,
                number,
                f"cli:{getpass.getuser()}",
                force=force,
                allow_large=allow_large,
                max_queued=cfg.web.max_queued,
            )
        except QueueFullError as e:
            typer.echo(f"#{number}: {e}")
            raise typer.Exit(1) from e
        position = queue.position(job)
        typer.echo(
            f"#{number}: {'queued' if created else 'already queued'} as job {job.id} "
            f"(position {position})"
        )


@app.command("queue")
def queue_list(
    limit: Annotated[int, typer.Option(help="How many recent jobs to show.")] = 20,
    config: ConfigOption = None,
) -> None:
    """Show recent queue jobs, including error details."""
    from flink_reviewer.service.queue import open_queue
    from flink_reviewer.service.worker import worker_status

    queue = open_queue(load_config(config))
    typer.echo(f"worker: {worker_status(queue, datetime.now(UTC))}")
    for job in queue.recent(limit):
        typer.echo(
            f"{job.id:>5} #{job.pr:<6} {job.status:<8} {job.submitted_at} "
            f"{job.requested_by}: {job.message or ''}"
        )
        if job.detail:
            typer.echo("        " + job.detail.strip().replace("\n", "\n        ")[:2000])


@app.command("render")
def render_cmd(prs: PrArgs, config: ConfigOption = None) -> None:
    """Re-render the Markdown report of every stored review of the given PRs."""
    from flink_reviewer.render.markdown import render
    from flink_reviewer.review.schema import Review

    cfg = load_config(config)
    for number in _pr_numbers(prs, cfg):
        for path in sorted((cfg.paths.reviews_dir / str(number)).glob("*.json")):
            review = Review.model_validate_json(path.read_text())
            path.with_suffix(".md").write_text(render(review))
            typer.echo(f"rendered {path.with_suffix('.md')}")


def _mirror(cfg: Config):
    from flink_reviewer.fetch.mirror import Mirror

    return Mirror.from_config(cfg)


def _pr_numbers(values: list[str], cfg: Config) -> list[int]:
    from flink_reviewer.prs import parse_pr_ref

    try:
        return [parse_pr_ref(value, cfg.upstream.repo) for value in values]
    except ValueError as e:
        raise typer.BadParameter(str(e)) from e


def _setup_logging() -> None:
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s: %(message)s")


@eval_app.command("list-sets")
def eval_list_sets() -> None:
    """List available eval sets under eval/sets/."""
    from flink_reviewer.eval.models import list_eval_sets

    for name in list_eval_sets(root=project_root()):
        typer.echo(name)


@eval_app.command("list-variants")
def eval_list_variants() -> None:
    """List available variants under eval/variants/."""
    from flink_reviewer.eval.models import list_variants, load_variant

    root = project_root()
    for name in list_variants(root=root):
        v = load_variant(name, root=root)
        typer.echo(f"{v.name}\t{v.skill}\t{v.model}\t{v.content_hash(root)}")


@eval_app.command("run")
def eval_run(
    eval_set: Annotated[
        str, typer.Option("--set", help="Eval set name (in eval/sets/) or TOML path.")
    ] = "bugs_10",
    variant: Annotated[
        list[str] | None,
        typer.Option("--variant", "-v", help="Variant name or TOML path (repeatable)."),
    ] = None,
    repo: Annotated[
        Path | None,
        typer.Option("--repo", help="Path to local apache/flink git checkout (or FLINK_REPO)."),
    ] = None,
    run_dir: Annotated[
        Path | None,
        typer.Option(
            "--run-dir", help="Output directory for results (defaults to eval/runs/<ts>)."
        ),
    ] = None,
    judge_model: Annotated[
        str, typer.Option("--judge-model", help="Pinned model ID for scoring reviews.")
    ] = "claude-sonnet-5-6",
    repeat: Annotated[
        int, typer.Option("--repeat", min=1, help="Repeats per (variant, sample).")
    ] = 1,
    split: Annotated[
        str | None, typer.Option("--split", help="Optional split filter: dev or holdout.")
    ] = None,
    sample: Annotated[
        list[str] | None, typer.Option("--sample", help="Optional sample ID filter (repeatable).")
    ] = None,
    skip_judge: Annotated[
        bool, typer.Option("--skip-judge", help="Collect reviews and cost without scoring.")
    ] = False,
    no_cache: Annotated[
        bool, typer.Option("--no-cache", help="Re-run even if matching cached result exists.")
    ] = False,
    concurrency: Annotated[
        int, typer.Option("--concurrency", min=1, help="Parallel variants per sample.")
    ] = 1,
    config: ConfigOption = None,
) -> None:
    """Run one or more variants across an eval set and write report.md."""
    from flink_reviewer.eval.backends import AgyEvalBackend, ClaudeCodeEvalBackend
    from flink_reviewer.eval.models import list_variants, load_eval_set, load_variant
    from flink_reviewer.eval.runner import run_eval

    root = project_root()
    cfg = load_config(config, root=root)
    repo_path = repo or (Path(os.environ["FLINK_REPO"]) if os.environ.get("FLINK_REPO") else None)
    if repo_path is None:
        raise typer.BadParameter("Pass --repo /path/to/flink or set FLINK_REPO.")

    loaded_set = load_eval_set(eval_set, root=root)
    variant_names = variant or list_variants(root=root)
    if not variant_names:
        raise typer.BadParameter("No variants found.")
    loaded_variants = [load_variant(name, root=root) for name in variant_names]

    out_dir = run_dir or (
        root / "eval" / "runs" / f"{datetime.now(UTC).strftime('%Y%m%d-%H%M%S')}-{loaded_set.name}"
    )
    claude_backend = ClaudeCodeEvalBackend(binary=cfg.backend.claude_code_bin)
    backends = {
        "claude-code": claude_backend,
        "agy": AgyEvalBackend(),
    }

    sample_count = len(loaded_set.samples)
    if split is not None:
        sample_count = sum(1 for s in loaded_set.samples if s.split == split)
    if sample:
        sample_ids = set(sample)
        sample_count = sum(
            1
            for s in loaded_set.samples
            if (split is None or s.split == split) and s.id in sample_ids
        )
    typer.echo(
        f"Running {len(loaded_variants)} variant(s) x {sample_count} sample(s) "
        f"(repeat={repeat}) -> {out_dir}"
    )
    results = run_eval(
        root=root,
        repo=repo_path,
        eval_set=loaded_set,
        variants=loaded_variants,
        backends=backends,
        judge_backend=claude_backend,
        run_dir=out_dir,
        judge_model=judge_model,
        repeat=repeat,
        skip_judge=skip_judge,
        split=split,
        sample_ids=set(sample) if sample else None,
        cache_dir=cfg.paths.cache_dir,
        ledger_path=cfg.paths.runs_dir / "ledger.jsonl",
        use_cache=not no_cache,
        concurrency=concurrency,
    )
    typer.echo(f"Completed {len(results)} result(s). Report: {out_dir / 'report.md'}")


@eval_app.command("report")
def eval_report(
    run_dir: Annotated[
        Path, typer.Argument(help="Path to an eval run directory.", exists=True, file_okay=False)
    ],
    out: Annotated[
        Path | None, typer.Option("--out", help="Optional output Markdown path.")
    ] = None,
) -> None:
    """Render a comparison Markdown report from an existing eval run directory."""
    from flink_reviewer.eval.report import load_run_results, render_report

    md = render_report(load_run_results(run_dir), title=f"Eval: {run_dir.name}")
    if out is not None:
        out.write_text(md, encoding="utf-8")
        typer.echo(f"Wrote {out}")
    else:
        typer.echo(md)
