"""Command-line interface: `flink-reviewer`."""

from __future__ import annotations

import getpass
import logging
from datetime import UTC, datetime
from pathlib import Path
from typing import Annotated

import typer

from flink_reviewer import __version__
from flink_reviewer.config import Config, load_config

app = typer.Typer(
    help="Agentic reviewer for Apache Flink pull requests.",
    no_args_is_help=True,
    add_completion=False,
)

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
