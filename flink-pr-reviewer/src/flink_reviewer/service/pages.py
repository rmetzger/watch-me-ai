"""HTML pages of the review website.

Security: PR titles, review text and diff excerpts come from PR authors or the
model, so they're untrusted. Markdown is rendered with raw HTML disabled
(``html=False``; unsafe link schemes such as ``javascript:`` are not linked),
every other value is HTML-escaped, and the pages contain no scripts (the
server sends a CSP that forbids them). Pages that show work in progress reload
themselves with ``<meta http-equiv="refresh">``.
"""

from __future__ import annotations

import html
from datetime import UTC, datetime
from itertools import groupby

from markdown_it import MarkdownIt

from flink_reviewer.budget import BudgetStatus
from flink_reviewer.review.schema import Review
from flink_reviewer.service.queue import Job

_md = MarkdownIt("commonmark", {"html": False}).enable("table")

_VERDICT = {
    "APPROVE": ("Ready to merge", "approve"),
    "COMMENT": ("Comments", "comment"),
    "REQUEST_CHANGES": ("Changes needed", "changes"),
}
_SEVERITIES = ("blocking", "question", "suggestion", "nit")
_JOB_STATUS = {
    "queued": ("Queued", "comment"),
    "running": ("Reviewing", "comment"),
    "done": ("Done", "approve"),
    "skipped": ("Skipped", "muted"),
    "failed": ("Failed", "changes"),
}
REFRESH_S = 15

DISCLAIMER = (
    "Experimental AI reviews by flink-pr-reviewer. They are not posted to the pull "
    "requests and are not the view of the Apache Flink PMC."
)

CSS = """
:root { --fg:#1f2328; --muted:#59636e; --bg:#fff; --soft:#f6f8fa; --line:#d1d9e0;
  --add:#dafbe1; --del:#ffebe9; --approve:#1a7f37; --comment:#9a6700; --changes:#cf222e;
  --accent:#0969da; --on-accent:#fff; }
@media (prefers-color-scheme: dark) { :root { --fg:#e6edf3; --muted:#9198a1; --bg:#0d1117;
  --soft:#151b23; --line:#3d444d; --add:#12361f; --del:#3c1618; --approve:#3fb950;
  --comment:#d29922; --changes:#f85149; --accent:#4493f8; --on-accent:#0d1117; } }
* { box-sizing:border-box; }
body { margin:0; font:15px/1.55 -apple-system,BlinkMacSystemFont,"Segoe UI",Helvetica,Arial,
  sans-serif; color:var(--fg); background:var(--bg); }
nav { max-width:980px; margin:0 auto; padding:12px 16px; display:flex; gap:16px;
  align-items:center; flex-wrap:wrap; border-bottom:1px solid var(--line); }
nav a { text-decoration:none; } nav .brand { font-weight:600; margin-right:auto; }
main { max-width:980px; margin:0 auto; padding:16px 16px 64px; }
a { color:inherit; } h1 { font-size:1.5em; line-height:1.3; overflow-wrap:anywhere; }
h2 { margin-top:2em; }
h3 { font-size:1em; font-family:ui-monospace,SFMono-Regular,Menlo,monospace;
  word-break:break-all; }
.note { background:var(--soft); border:1px solid var(--line); border-radius:6px;
  padding:8px 12px; color:var(--muted); font-size:.9em; }
.banner { border:1px solid var(--line); border-left:4px solid var(--comment); border-radius:6px;
  padding:8px 12px; margin:16px 0; }
.banner.failed { border-left-color:var(--changes); }
.banner.skipped { border-left-color:var(--muted); }
.meta, .muted { color:var(--muted); font-size:.9em; }
.verdict, .status { display:inline-block; font-weight:600; border-radius:999px; padding:0 10px;
  border:1px solid currentColor; white-space:nowrap; font-size:.9em; }
.approve { color:var(--approve); } .comment { color:var(--comment); }
.changes { color:var(--changes); } .status.muted { color:var(--muted); }
.button, button { display:inline-block; background:var(--accent); color:var(--on-accent);
  border:0; border-radius:6px; padding:6px 14px; font:inherit; font-weight:600;
  text-decoration:none; cursor:pointer; }
.table-wrap { overflow-x:auto; }
table { border-collapse:collapse; width:100%; }
th, td { text-align:left; padding:8px; border-bottom:1px solid var(--line); vertical-align:top; }
.card { border:1px solid var(--line); border-radius:6px; margin:16px 0; overflow:hidden; }
.card header { background:var(--soft); padding:6px 12px; font-size:.9em;
  border-bottom:1px solid var(--line); }
.card .body { padding:4px 16px; overflow-wrap:anywhere; }
.sev { font-weight:600; text-transform:uppercase; font-size:.8em; letter-spacing:.03em; }
.sev-blocking { color:var(--changes); } .sev-suggestion, .sev-question { color:var(--comment); }
.sev-nit { color:var(--muted); }
pre { background:var(--soft); padding:8px 12px; overflow-x:auto; border-radius:6px;
  font-size:.85em; }
pre.diff { margin:0; border-radius:0; border-bottom:1px solid var(--line); padding:0; }
pre.diff span { display:block; padding:0 12px; white-space:pre; }
.add { background:var(--add); } .del { background:var(--del); }
code { font-family:ui-monospace,SFMono-Regular,Menlo,monospace; font-size:.9em; }
form { max-width:640px; }
label { display:block; margin:12px 0 4px; font-weight:600; }
label.check { font-weight:normal; display:flex; gap:8px; align-items:baseline; }
input[type=text] { width:100%; font:inherit; padding:6px 10px; color:var(--fg);
  background:var(--bg); border:1px solid var(--line); border-radius:6px; }
form button { margin-top:16px; }
.error { color:var(--changes); font-weight:600; }
@media (max-width:640px) { .hide-sm { display:none; } }
"""


# -- page frame ------------------------------------------------------------


def page(title: str, body: str, *, refresh: bool = False) -> str:
    refresh_tag = f'<meta http-equiv="refresh" content="{REFRESH_S}">\n' if refresh else ""
    return f"""<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<meta name="robots" content="noindex">
{refresh_tag}<title>{_e(title)}</title>
<link rel="stylesheet" href="/style.css">
</head>
<body>
<nav><a class="brand" href="/">Flink PR reviews</a><a href="/queue">Queue</a>
<a class="button" href="/submit">Submit a PR</a></nav>
<main>
<p class="note">{_e(DISCLAIMER)}</p>
{body}
</main>
</body>
</html>
"""


_SIGN_OUT = """
<form method="post" action="/logout"><button type="submit">Sign out</button></form>"""


def error_page(title: str, message: str, *, sign_out: bool = False) -> str:
    return page(title, f"<h1>{_e(title)}</h1>\n<p>{_e(message)}</p>{_SIGN_OUT if sign_out else ''}")


def sign_in_page(title: str, message: str, url: str) -> str:
    return page(
        title,
        f"<h1>{_e(title)}</h1>\n<p>{_e(message)}</p>\n"
        f'<p><a class="button" href="{_e(url)}">Sign in with GitHub</a></p>',
    )


# -- index -----------------------------------------------------------------


def index_page(reviews: list[Review], active: list[Job], now: datetime) -> str:
    """Latest review per PR, newest first, plus the work in progress."""
    latest: dict[int, Review] = {}
    for r in sorted(reviews, key=lambda r: r.meta.created_at, reverse=True):
        latest.setdefault(r.pr, r)
    rows = []
    for r in latest.values():
        label, css = _VERDICT[r.verdict]
        cost = f"${r.meta.cost_usd_estimate:.2f}" if r.meta.cost_usd_estimate else "-"
        rows.append(
            f"<tr><td><a href='{_pr_url(r.pr)}'>#{r.pr}</a></td>"
            f"<td><a href='{_pr_url(r.pr)}'>{_e(r.title)}</a></td>"
            f"<td><span class='verdict {css}'>{label}</span></td>"
            f"<td>{_counts(r)}</td>"
            f"<td class='hide-sm muted'>{_when(r.meta.created_at, now)}</td>"
            f"<td class='hide-sm muted'>{cost}</td></tr>"
        )
    total = sum(r.meta.cost_usd_estimate or 0 for r in reviews)
    parts = ["<h1>Flink PR reviews</h1>"]
    if active:
        items = "".join(
            f"<li><a href='{_pr_url(j.pr)}'>#{j.pr}</a> {_e(j.title or '')} · "
            f"{_status_badge(j)} {_job_timing(j, now)}</li>"
            for j in active
        )
        parts.append(f"<h2>In progress</h2>\n<ul>{items}</ul>")
    parts.append(
        f"""<h2>Reviewed pull requests</h2>
<div class="table-wrap"><table>
<thead><tr><th>PR</th><th>Title</th><th>Verdict</th><th>Comments</th>
<th class="hide-sm">Reviewed</th><th class="hide-sm">Cost</th></tr></thead>
<tbody>
{"".join(rows) or "<tr><td colspan='6'>No reviews yet.</td></tr>"}
</tbody>
</table></div>
<p class="muted">{len(latest)} pull requests, {len(reviews)} reviews.
Estimated cost at API prices: ${total:.2f}.</p>"""
    )
    return page("Flink PR reviews", "\n".join(parts), refresh=bool(active))


# -- one PR ----------------------------------------------------------------


def review_page(
    review: Review, versions: list[Review], job: Job | None, position: int, now: datetime
) -> str:
    """One review of a PR, with links to the other reviewed commits and the
    status of the PR's latest queue job if that's newer than the review."""
    banner = ""
    if job is not None and (
        job.active
        or (
            job.status in ("failed", "skipped")
            and (job.finished_at or "") > versions[0].meta.created_at
        )
    ):
        banner = _job_banner(job, position, now)
    return page(
        f"#{review.pr}: {review.title}",
        _review(review, versions, banner),
        refresh=job is not None and job.active,
    )


def pending_page(repo: str, job: Job, position: int, now: datetime) -> str:
    """A PR that has no review yet, only a queue job."""
    url = f"https://github.com/{repo}/pull/{job.pr}"
    title = f": {_e(job.title)}" if job.title else ""
    body = (
        f"<h1><a href='{_e(url)}'>{_e(repo)}#{job.pr}</a>{title}</h1>\n"
        f"{_job_banner(job, position, now)}"
    )
    return page(f"#{job.pr}", body, refresh=job.active)


def _job_banner(job: Job, position: int, now: datetime) -> str:
    if job.status == "queued":
        text = f"Queued for review, position {position} in the queue"
        extra = " The page updates itself."
    elif job.status == "running":
        text = "Review in progress"
        extra = " Reviews usually take a few minutes. The page updates itself."
    else:
        label, _ = _JOB_STATUS[job.status]
        text = f"Latest request: {label.lower()}"
        extra = f" {_e(job.message or '')}" if job.message else ""
        if job.status != "done":
            extra += f" <a href='/submit?pr={job.pr}'>Try again</a>"
    return (
        f"<p class='banner {job.status}'>{_status_badge(job)} {text} "
        f"({_job_timing(job, now)}).{extra}</p>"
    )


def _review(r: Review, versions: list[Review], banner: str) -> str:
    label, css = _VERDICT[r.verdict]
    url = f"https://github.com/{r.repo}/pull/{r.pr}"
    parts = [
        f"<h1><a href='{_e(url)}'>{_e(r.repo)}#{r.pr}</a>: {_e(r.title)}</h1>",
        banner,
        f"<p><span class='verdict {css}'>{label}</span> "
        f"<span class='meta'>· {_counts(r)} · reviewed commit <code>{r.head_sha[:12]}</code> "
        f"(base <code>{r.base_sha[:12]}</code>) · "
        f"<a href='/submit?pr={r.pr}'>request a new review</a></span></p>",
    ]
    if r.risk:
        parts.append(f"<p><strong>Risk: {_e(r.risk)}.</strong> {_e(r.risk_reason)}</p>")
    if len(versions) > 1:
        links = " · ".join(
            f"<code>{v.head_sha[:12]}</code>"
            if v is r
            else f"<a href='{_review_url(v)}'><code>{v.head_sha[:12]}</code></a>"
            for v in versions
        )
        parts.append(f"<p class='meta'>Reviewed commits, newest first: {links}</p>")

    parts += ["<h2>Summary</h2>", _md.render(r.summary)]

    if r.comments:
        parts.append("<h2>Inline comments</h2>")
        ordered = sorted(r.comments, key=lambda c: (c.path, c.line))
        for path, group in groupby(ordered, key=lambda c: c.path):
            parts.append(f"<h3>{_e(path)}</h3>")
            for c in group:
                side = "" if c.side == "RIGHT" else " (removed line)"
                parts.append(
                    "<div class='card'><header>"
                    f"<span class='sev sev-{c.severity}'>{c.severity}</span> · "
                    f"{_e(c.category)} · line {c.line}{side} · confidence {c.confidence:.1f} · "
                    f"<a href='{_e(url)}/files'>files on GitHub</a></header>"
                    f"{_diff(c.excerpt)}<div class='body'>{_md.render(c.body)}</div></div>"
                )

    if r.unanchored:
        parts.append("<h2>Comments outside the diff</h2>")
        for c in r.unanchored:
            parts.append(
                "<div class='card'><header>"
                f"<span class='sev sev-{c.severity}'>{c.severity}</span> · {_e(c.category)} · "
                f"<code>{_e(c.path)}</code> line {c.line} · {_e(c.reason)}</header>"
                f"<div class='body'>{_md.render(c.body)}</div></div>"
            )

    m = r.meta
    cost = f" · ~${m.cost_usd_estimate:.2f} at API prices" if m.cost_usd_estimate else ""
    parts.append(
        f"<p class='meta'>variant {_e(m.variant_hash)} · {_e(m.backend)} · {_e(m.model)} · "
        f"effort {_e(m.effort)} · "
        + (f"skill {_e(m.skill)} · " if m.skill else "")
        + f"{m.duration_s:.0f}s · {m.num_turns or '?'} turns{cost} · "
        f"{_e(m.created_at)}</p>"
    )
    return "\n".join(parts)


# -- queue -----------------------------------------------------------------


def queue_page(jobs: list[Job], budget: BudgetStatus, worker_status: str, now: datetime) -> str:
    rows = []
    for j in jobs:
        result = _e(j.message or "")
        if j.status == "done" and j.head_sha:
            result = f"<a href='/pr/{j.pr}/{_e(j.head_sha[:12])}'>{result or 'review'}</a>"
        rows.append(
            f"<tr><td><a href='{_pr_url(j.pr)}'>#{j.pr}</a></td>"
            f"<td>{_e(j.title or '')}</td>"
            f"<td>{_status_badge(j)}</td>"
            f"<td class='muted'>{_job_timing(j, now)}</td>"
            f"<td>{result}</td></tr>"
        )
    paused = (
        f"<p class='banner'>No new reviews start until the limit resets: "
        f"{_e(budget.exhausted)}.</p>"
        if budget.exhausted
        else ""
    )
    body = f"""<h1>Review queue</h1>
<p>Worker: {_e(worker_status)}. Reviews started today: {budget.today} of {budget.max_per_day};
this month: {budget.month} of {budget.max_per_month} (UTC).</p>
{paused}
<div class="table-wrap"><table>
<thead><tr><th>PR</th><th>Title</th><th>Status</th><th>When</th><th>Result</th></tr></thead>
<tbody>
{"".join(rows) or "<tr><td colspan='5'>Nothing submitted yet.</td></tr>"}
</tbody>
</table></div>"""
    return page("Review queue", body, refresh=any(j.active for j in jobs))


# -- submit form -----------------------------------------------------------


def submit_page(
    *,
    identity: str,
    csrf_token: str,
    repo: str,
    max_diff_lines: int,
    value: str = "",
    error: str | None = None,
    sign_out: bool = False,
) -> str:
    error_html = f"<p class='error'>{_e(error)}</p>" if error else ""
    body = f"""<h1>Submit a pull request</h1>
<p class="muted">Signed in as {_e(identity)}.</p>
{error_html}
<form method="post" action="/submit">
<input type="hidden" name="csrf" value="{_e(csrf_token)}">
<label for="pr">Pull request of {_e(repo)}</label>
<input type="text" id="pr" name="pr" required value="{_e(value)}" autocomplete="off"
  placeholder="30022 or https://github.com/{_e(repo)}/pull/30022">
<label class="check"><input type="checkbox" name="force" value="1">
Review again even if the current commit was already reviewed</label>
<label class="check"><input type="checkbox" name="allow_large" value="1">
Review even if the diff is larger than {max_diff_lines} changed lines</label>
<button type="submit">Queue review</button>
</form>
<p class="muted">Reviews run one at a time and usually take a few minutes. The PR's current
head commit is reviewed.</p>{_SIGN_OUT if sign_out else ""}"""
    return page("Submit a pull request", body)


# -- helpers ---------------------------------------------------------------


def _pr_url(pr: int) -> str:
    return f"/pr/{pr}/"


def _review_url(r: Review) -> str:
    return f"/pr/{r.pr}/{r.head_sha[:12]}"


def _status_badge(job: Job) -> str:
    label, css = _JOB_STATUS[job.status]
    return f"<span class='status {css}'>{label}</span>"


def _job_timing(job: Job, now: datetime) -> str:
    if job.status == "queued":
        return f"submitted {_when(job.submitted_at, now)}"
    if job.status == "running":
        return f"started {_when(job.started_at, now)}"
    return f"finished {_when(job.finished_at, now)}"


def _when(timestamp: str | None, now: datetime) -> str:
    if not timestamp:
        return "-"
    try:
        then = datetime.fromisoformat(timestamp)
    except ValueError:
        return _e(timestamp)
    if then.tzinfo is None:
        then = then.replace(tzinfo=UTC)
    seconds = (now - then).total_seconds()
    if seconds < 60:
        text = "just now"
    elif seconds < 3600:
        text = f"{int(seconds // 60)} min ago"
    elif seconds < 86400:
        text = f"{int(seconds // 3600)} h ago"
    else:
        text = then.astimezone(UTC).strftime("%Y-%m-%d")
    exact = then.astimezone(UTC).strftime("%Y-%m-%d %H:%M UTC")
    return f"<span title='{exact}'>{text}</span>"


def _diff(excerpt: str) -> str:
    if not excerpt:
        return ""
    lines = []
    for line in excerpt.splitlines():
        css = {"+": "add", "-": "del"}.get(line[:1], "")
        lines.append(f"<span class='{css}'>{_e(line)}</span>")
    return f"<pre class='diff'>{''.join(lines)}</pre>"


def _counts(r: Review) -> str:
    parts = [f"{n} {s}" for s in _SEVERITIES if (n := sum(c.severity == s for c in r.comments))]
    return ", ".join(parts) or "no inline comments"


def _e(value: str) -> str:
    return html.escape(value, quote=True)
