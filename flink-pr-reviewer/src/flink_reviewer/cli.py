"""Command-line interface: `flink-reviewer`."""

from __future__ import annotations

import getpass
import logging
import os
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Annotated

import typer

from flink_reviewer import __version__
from flink_reviewer.config import Config, load_config, project_root

if TYPE_CHECKING:
    from flink_reviewer.review.schema import Review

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
    skill: Annotated[
        Path | None,
        typer.Option(
            help="Review skill (Markdown), e.g. eval/skills/custom-flink-review.md. "
            "Sets review.skill.",
            exists=True,
            dir_okay=False,
        ),
    ] = None,
    model: Annotated[
        str | None, typer.Option(help="Model of the review pass. Sets models.review.")
    ] = None,
    config: ConfigOption = None,
) -> None:
    """Review fetched PRs and write reviews/<pr>/<sha>.json and .md."""
    from flink_reviewer.backends import BackendError, make_backend
    from flink_reviewer.fetch.github import load_snapshot
    from flink_reviewer.render.markdown import render
    from flink_reviewer.review.pipeline import ReviewSkippedError, review_pr

    cfg = _with_review_overrides(load_config(config), skill, model)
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
            f"#{number}: {result.verdict}, risk {result.risk}, {len(result.comments)} comments "
            f"({len(result.unanchored)} unanchored), {result.meta.duration_s:.0f}s"
            + (f", ~${cost:.2f}" if cost else "")
            + f" -> {path.with_suffix('.md')}"
        )
    if failed:
        raise typer.Exit(1)


@app.command("post")
def post(
    pr: Annotated[str, typer.Argument(help="PR number or URL.")],
    sha: Annotated[
        str | None,
        typer.Option(help="Reviewed head commit (a prefix is enough). Default: newest review."),
    ] = None,
    note: Annotated[
        str | None, typer.Option(help="First paragraph of the review. Default: post.note.")
    ] = None,
    yes: Annotated[
        bool, typer.Option("--yes", help="Post it. Without --yes, only show what would be posted.")
    ] = False,
    force: Annotated[
        bool, typer.Option(help="Post even if this review was posted before.")
    ] = False,
    config: ConfigOption = None,
) -> None:
    """Show a stored review as a GitHub review, and post it with --yes (D22)."""
    import json

    from flink_reviewer.fetch.mirror import GitError
    from flink_reviewer.render.github import (
        GITHUB_DIFF_CONTEXT,
        github_anchors,
        preview,
        review_request,
    )
    from flink_reviewer.review.diff import parse_diff
    from flink_reviewer.review.pipeline import file_lock

    cfg = load_config(config)
    number = _pr_numbers([pr], cfg)[0]
    stored = _stored_reviews(cfg, number, sha)
    if not stored:
        typer.echo(f"#{number}: no stored review" + (f" at {sha}" if sha else ""))
        raise typer.Exit(1)
    review = stored[0]

    mirror = _mirror(cfg)
    try:
        # Reviews come with the repo, the mirror doesn't: on another machine it
        # may be missing or lack the reviewed commit (its base is an ancestor).
        mirror.ensure_pr(number, review.head_sha)
        diff = mirror.diff(review.base_sha, review.head_sha, GITHUB_DIFF_CONTEXT)
    except GitError as e:
        typer.echo(f"#{number}: can't diff the reviewed commit: {e}")
        raise typer.Exit(1) from e
    request = review_request(
        review,
        github_anchors(parse_diff(diff)),
        note=cfg.post.note if note is None else note,
        project_url=cfg.post.project_url,
    )
    typer.echo(preview(review, request))

    record = cfg.paths.data_dir / "prs" / str(number) / f"posted-{review.head_sha[:12]}.json"
    # Check, post and record under one lock, so that two `post --yes` running
    # at the same time can't both pass the check.
    with file_lock(cfg.paths.cache_dir / "post.lock"):
        if record.exists() and not force:
            posted = json.loads(record.read_text())
            typer.echo(f"Already posted: {posted['html_url']} (use --force to post again)")
            raise typer.Exit(1)
        if not yes:
            typer.echo("Nothing posted. Run again with --yes to post this review.")
            return
        response = _send_review(cfg, review, number, request)
        _record_post(cfg, record, review, number, request, response)
    typer.echo(f"#{number}: posted {response['html_url']}")


def _send_review(cfg: Config, review: Review, number: int, request: dict) -> dict:
    from flink_reviewer.fetch.github import GitHubClient, github_token, load_snapshot
    from flink_reviewer.fetch.http import HttpClient, HttpError, RateLimitedError

    snapshot = load_snapshot(cfg.paths.data_dir, number)
    if snapshot and snapshot["pr"]["head_sha"] != review.head_sha:
        typer.echo(
            f"note: the PR head is {snapshot['pr']['head_sha'][:12]} now; "
            "GitHub will show these comments as outdated"
        )
    token = github_token()
    if not token:
        typer.echo("no GitHub token: set GITHUB_TOKEN or log in with `gh auth login`")
        raise typer.Exit(1)
    http = HttpClient(cfg.fair_use, cfg.paths.cache_dir)
    try:
        return GitHubClient(http, token).post(
            f"/repos/{review.repo}/pulls/{number}/reviews", request
        )
    except (HttpError, RateLimitedError) as e:
        typer.echo(f"#{number}: not posted: {e}")
        raise typer.Exit(1) from e
    finally:
        http.close()


def _record_post(
    cfg: Config, record: Path, review: Review, number: int, request: dict, response: dict
) -> None:
    import json

    posted_at = datetime.now(UTC).isoformat(timespec="seconds")
    record.parent.mkdir(parents=True, exist_ok=True)
    record.write_text(
        json.dumps(
            {
                "posted_at": posted_at,
                "review_id": response["id"],
                "html_url": response["html_url"],
                "request": request,
            },
            indent=2,
            ensure_ascii=False,
        )
        + "\n"
    )
    ledger = cfg.paths.runs_dir / "ledger.jsonl"
    ledger.parent.mkdir(parents=True, exist_ok=True)
    with ledger.open("a") as f:
        entry = {
            "ts": posted_at,
            "kind": "post",
            "repo": review.repo,
            "pr": number,
            "head_sha": review.head_sha,
            "github_review_id": response["id"],
            "inline_comments": len(request["comments"]),
        }
        f.write(json.dumps(entry) + "\n")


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


def _with_review_overrides(cfg: Config, skill: Path | None, model: str | None) -> Config:
    review = cfg.review
    if skill is not None:
        path = skill.resolve()
        # Relative to the project like the other repo paths: the variant hash
        # then doesn't depend on where the checkout is.
        try:
            value = path.relative_to(project_root()).as_posix()
        except ValueError:
            value = str(path)
        review = review.model_copy(update={"skill": value})
    models = cfg.models.model_copy(update={"review": model}) if model else cfg.models
    return cfg.model_copy(update={"review": review, "models": models})


def _stored_reviews(cfg: Config, number: int, sha: str | None) -> list[Review]:
    """Stored reviews of a PR, newest first, optionally only those at ``sha``."""
    from flink_reviewer.review.schema import Review

    reviews = [
        Review.model_validate_json(path.read_text())
        for path in (cfg.paths.reviews_dir / str(number)).glob("*.json")
    ]
    if sha:
        reviews = [r for r in reviews if r.head_sha.startswith(sha)]
    return sorted(reviews, key=lambda r: r.meta.created_at, reverse=True)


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
        ledger_path=cfg.paths.runs_dir / "ledger.jsonl",
        use_cache=not no_cache,
        concurrency=concurrency,
    )
    typer.echo(f"Completed {len(results)} result(s). Report: {out_dir / 'report.md'}")


@eval_app.command("audit")
def eval_audit(
    run_dir: Annotated[
        Path, typer.Argument(help="Path to an eval run directory.", exists=True, file_okay=False)
    ],
    eval_set: Annotated[str, typer.Option("--set", help="Eval set the run used.")],
    repo: Annotated[Path, typer.Option("--repo", envvar="FLINK_REPO", help="Flink checkout.")],
    model: Annotated[str, typer.Option("--model", help="Auditor model.")] = "claude-opus-5-6",
    sample: Annotated[
        list[str] | None, typer.Option("--sample", help="Optional sample ID filter (repeatable).")
    ] = None,
    concurrency: Annotated[int, typer.Option("--concurrency", min=1)] = 1,
    config: ConfigOption = None,
) -> None:
    """Check each finding of a run against the code and add the result to the report."""
    from flink_reviewer.eval.backends import ClaudeCodeEvalBackend
    from flink_reviewer.eval.models import load_eval_set
    from flink_reviewer.eval.runner import audit_run

    root = project_root()
    cfg = load_config(config, root=root)
    audit_run(
        repo=repo,
        eval_set=load_eval_set(eval_set, root=root),
        run_dir=run_dir,
        backend=ClaudeCodeEvalBackend(binary=cfg.backend.claude_code_bin),
        model=model,
        sample_ids=set(sample) if sample else None,
        concurrency=concurrency,
    )


@eval_app.command("mine")
def eval_mine(
    name: Annotated[str, typer.Argument(help="Name of the eval set to write.")],
    repo: Annotated[Path, typer.Option("--repo", envvar="FLINK_REPO", help="Flink checkout.")],
    holdout_from: Annotated[
        str, typer.Option("--holdout-from", help="Bugs introduced from this date are holdout.")
    ],
    since: Annotated[str, typer.Option("--since", help="Oldest fix commit.")] = "2020-03-01",
    model: Annotated[str, typer.Option("--model")] = "claude-sonnet-5-6",
    concurrency: Annotated[int, typer.Option("--concurrency", min=1)] = 4,
    config: ConfigOption = None,
) -> None:
    """Mine bug/fix pairs that are in no other eval set, validate them and write a set."""
    from flink_reviewer.eval.backends import ClaudeCodeEvalBackend
    from flink_reviewer.eval.mining import mine_pairs
    from flink_reviewer.eval.models import list_eval_sets, load_eval_set
    from flink_reviewer.eval.validate import validate_pairs, write_eval_set

    root = project_root()
    cfg = load_config(config, root=root)
    existing = [
        s
        for other in list_eval_sets(root=root)
        if other != name
        for s in load_eval_set(other, root=root).samples
    ]
    pairs = mine_pairs(
        repo,
        since=since,
        exclude_jiras={s.id for s in existing},
        exclude_shas={s.introducing_sha for s in existing},
    )
    validated = validate_pairs(
        ClaudeCodeEvalBackend(binary=cfg.backend.claude_code_bin),
        model,
        repo,
        pairs,
        cache_dir=root / ".cache" / "eval-pairs",
        concurrency=concurrency,
    )
    count = write_eval_set(
        validated,
        root=root,
        name=name,
        description="Mined Flink bug-introducing commits, each checked by an LLM",
        holdout_from=holdout_from,
    )
    typer.echo(f"{count} of {len(pairs)} pairs accepted -> eval/sets/{name}.toml")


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


@eval_app.command("gate")
def eval_gate(
    base: Annotated[
        str, typer.Option("--base", help="Commit or branch the change is compared with.")
    ] = "origin/main",
    summary: Annotated[
        Path | None, typer.Option("--summary", help="Also append the report to this file.")
    ] = None,
) -> None:
    """Fail if the Flink review skill changed without eval runs that show an improvement."""
    from flink_reviewer.eval.gate import GateError, GateResult, run_gate

    try:
        result = run_gate(project_root(), base)
    except GateError as e:
        result = GateResult(False, f"**FAIL**: {e}\n")
    typer.echo(result.report)
    if summary is not None:
        with summary.open("a", encoding="utf-8") as f:
            f.write(result.report)
    if not result.passed:
        raise typer.Exit(1)
