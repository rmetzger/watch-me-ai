"""Command-line interface: `flink-reviewer`."""

from __future__ import annotations

import re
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
        for number in _pr_numbers(prs):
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
    for number in _pr_numbers(prs):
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
            typer.echo(f"#{number}: skipped: {e}")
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
    from flink_reviewer.render.site import build_site

    build_site(cfg.paths.reviews_dir, cfg.paths.site_dir)  # keep the website current
    if failed:
        raise typer.Exit(1)


site_app = typer.Typer(help="The review website.", no_args_is_help=True)
app.add_typer(site_app, name="site")


@site_app.command("build")
def site_build(config: ConfigOption = None) -> None:
    """Regenerate the website from all stored reviews."""
    from flink_reviewer.render.site import build_site

    cfg = load_config(config)
    count = build_site(cfg.paths.reviews_dir, cfg.paths.site_dir)
    typer.echo(f"built {count} review pages into {cfg.paths.site_dir}")


@site_app.command("serve")
def site_serve(config: ConfigOption = None) -> None:
    """Build the website, then serve it on the configured localhost port."""
    from flink_reviewer.render.serve import make_server
    from flink_reviewer.render.site import build_site

    cfg = load_config(config)
    build_site(cfg.paths.reviews_dir, cfg.paths.site_dir)
    server = make_server(cfg.paths.site_dir, cfg.site.host, cfg.site.port)
    typer.echo(f"serving {cfg.paths.site_dir} on http://{cfg.site.host}:{cfg.site.port}")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


@app.command("render")
def render_cmd(prs: PrArgs, config: ConfigOption = None) -> None:
    """Re-render the Markdown report of every stored review of the given PRs."""
    from flink_reviewer.render.markdown import render
    from flink_reviewer.review.schema import Review

    cfg = load_config(config)
    for number in _pr_numbers(prs):
        for path in sorted((cfg.paths.reviews_dir / str(number)).glob("*.json")):
            review = Review.model_validate_json(path.read_text())
            path.with_suffix(".md").write_text(render(review))
            typer.echo(f"rendered {path.with_suffix('.md')}")


def _mirror(cfg: Config):
    from flink_reviewer.fetch.mirror import Mirror

    return Mirror(
        cfg.paths.cache_dir / "flink.git",
        cfg.upstream.git_url,
        cfg.upstream.base_branch,
        cfg.fair_use.git_fetch_interval_min,
    )


def _pr_numbers(values: list[str]) -> list[int]:
    numbers = []
    for value in values:
        match = re.search(r"(\d+)/?$", value.strip())
        if not match:
            raise typer.BadParameter(f"not a PR number or URL: {value}")
        numbers.append(int(match.group(1)))
    return numbers
