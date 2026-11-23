"""Static website for reviews (phase 3), served from the VM.

Security: everything shown comes from PR authors or the model, so it's
untrusted. Markdown is rendered with raw HTML disabled (``html=False``, unsafe
link schemes such as ``javascript:`` are not linked), every other value is
HTML-escaped, and the pages contain no scripts (the server sends a CSP that
forbids them).
"""

from __future__ import annotations

import html
import shutil
from itertools import groupby
from pathlib import Path

from markdown_it import MarkdownIt

from flink_reviewer.review.schema import Review

_md = MarkdownIt("commonmark", {"html": False}).enable("table")

_VERDICT = {
    "APPROVE": ("Ready to merge", "approve"),
    "COMMENT": ("Comments", "comment"),
    "REQUEST_CHANGES": ("Changes needed", "changes"),
}
_SEVERITIES = ("blocking", "question", "suggestion", "nit")

DISCLAIMER = (
    "Experimental AI reviews by flink-pr-reviewer. They are not posted to the pull "
    "requests and are not the view of the Apache Flink PMC."
)

CSS = """
:root { --fg:#1f2328; --muted:#59636e; --bg:#fff; --soft:#f6f8fa; --line:#d1d9e0;
  --add:#dafbe1; --del:#ffebe9; --approve:#1a7f37; --comment:#9a6700; --changes:#cf222e; }
@media (prefers-color-scheme: dark) { :root { --fg:#e6edf3; --muted:#9198a1; --bg:#0d1117;
  --soft:#151b23; --line:#3d444d; --add:#12361f; --del:#3c1618; --approve:#3fb950;
  --comment:#d29922; --changes:#f85149; } }
* { box-sizing:border-box; }
body { margin:0; font:15px/1.55 -apple-system,BlinkMacSystemFont,"Segoe UI",Helvetica,Arial,
  sans-serif; color:var(--fg); background:var(--bg); }
main { max-width:980px; margin:0 auto; padding:24px 16px 64px; }
a { color:inherit; } h1 { font-size:1.5em; line-height:1.3; } h2 { margin-top:2em; }
h3 { font-size:1em; font-family:ui-monospace,SFMono-Regular,Menlo,monospace;
  word-break:break-all; }
.note { background:var(--soft); border:1px solid var(--line); border-radius:6px;
  padding:8px 12px; color:var(--muted); font-size:.9em; }
.meta, .muted { color:var(--muted); font-size:.9em; }
.verdict { display:inline-block; font-weight:600; border-radius:999px; padding:2px 10px;
  border:1px solid currentColor; }
.approve { color:var(--approve); } .comment { color:var(--comment); }
.changes { color:var(--changes); }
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
@media (max-width:640px) { .hide-sm { display:none; } }
"""


def build_site(reviews_dir: Path, out_dir: Path) -> int:
    """(Re)generate the whole site. Returns the number of review pages."""
    reviews = [
        Review.model_validate_json(p.read_text()) for p in sorted(reviews_dir.glob("*/*.json"))
    ]
    reviews.sort(key=lambda r: r.meta.created_at, reverse=True)

    tmp = out_dir.with_name(out_dir.name + ".tmp")
    shutil.rmtree(tmp, ignore_errors=True)
    tmp.mkdir(parents=True)
    (tmp / "style.css").write_text(CSS)
    (tmp / "index.html").write_text(_page("Flink PR reviews", _index(reviews), depth=0))

    for number, group in groupby(sorted(reviews, key=lambda r: r.pr), key=lambda r: r.pr):
        versions = sorted(group, key=lambda r: r.meta.created_at, reverse=True)
        pr_dir = tmp / "pr" / str(number)
        pr_dir.mkdir(parents=True)
        for review in versions:
            page = _page(f"#{review.pr}: {review.title}", _review(review, versions), depth=2)
            (pr_dir / f"{review.head_sha[:12]}.html").write_text(page)
        latest = versions[0]
        (pr_dir / "index.html").write_text(
            _page(f"#{latest.pr}: {latest.title}", _review(latest, versions), depth=2)
        )

    shutil.rmtree(out_dir, ignore_errors=True)
    tmp.rename(out_dir)
    return len(reviews)


# -- pages -----------------------------------------------------------------


def _page(title: str, body: str, *, depth: int) -> str:
    root = "../" * depth
    return f"""<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<meta name="robots" content="noindex">
<title>{_e(title)}</title>
<link rel="stylesheet" href="{root}style.css">
</head>
<body><main>
<p class="note">{_e(DISCLAIMER)} <a href="{root}index.html">All reviews</a></p>
{body}
</main></body>
</html>
"""


def _index(reviews: list[Review]) -> str:
    latest: dict[int, Review] = {}
    for r in reviews:
        latest.setdefault(r.pr, r)
    rows = []
    for r in latest.values():
        label, css = _VERDICT[r.verdict]
        cost = f"${r.meta.cost_usd_estimate:.2f}" if r.meta.cost_usd_estimate else "-"
        rows.append(
            f"<tr><td><a href='pr/{r.pr}/index.html'>#{r.pr}</a></td>"
            f"<td><a href='pr/{r.pr}/index.html'>{_e(r.title)}</a></td>"
            f"<td><span class='verdict {css}'>{label}</span></td>"
            f"<td>{_counts(r)}</td>"
            f"<td class='hide-sm muted'>{_e(r.meta.created_at[:10])}</td>"
            f"<td class='hide-sm muted'>{cost}</td></tr>"
        )
    total = sum(r.meta.cost_usd_estimate or 0 for r in reviews)
    return f"""<h1>Flink PR reviews</h1>
<p class="muted">{len(latest)} pull requests, {len(reviews)} reviews.
Estimated cost at API prices: ${total:.2f}.</p>
<table>
<thead><tr><th>PR</th><th>Title</th><th>Verdict</th><th>Comments</th>
<th class="hide-sm">Reviewed</th><th class="hide-sm">Cost</th></tr></thead>
<tbody>
{"".join(rows) or "<tr><td colspan='6'>No reviews yet.</td></tr>"}
</tbody>
</table>"""


def _review(r: Review, versions: list[Review]) -> str:
    label, css = _VERDICT[r.verdict]
    url = f"https://github.com/{r.repo}/pull/{r.pr}"
    parts = [
        f"<h1><a href='{_e(url)}'>{_e(r.repo)}#{r.pr}</a>: {_e(r.title)}</h1>",
        f"<p><span class='verdict {css}'>{label}</span> "
        f"<span class='meta'>· {_counts(r)} · reviewed commit <code>{r.head_sha[:12]}</code> "
        f"(base <code>{r.base_sha[:12]}</code>)</span></p>",
    ]
    if len(versions) > 1:
        links = " · ".join(
            f"<code>{v.head_sha[:12]}</code>"
            if v is r
            else f"<a href='{v.head_sha[:12]}.html'><code>{v.head_sha[:12]}</code></a>"
            for v in versions
        )
        parts.append(f"<p class='meta'>Reviews of other commits: {links}</p>")

    parts += ["<h2>Summary</h2>", _md.render(r.summary)]

    if r.comments:
        parts.append("<h2>Inline comments</h2>")
        ordered = sorted(r.comments, key=lambda c: (c.path, c.line))
        for path, group in groupby(ordered, key=lambda c: c.path):
            parts.append(f"<h3>{_e(path)}</h3>")
            for c in group:
                side = "" if c.side == "RIGHT" else " (removed line)"
                file_url = f"{url}/files"
                parts.append(
                    "<div class='card'><header>"
                    f"<span class='sev sev-{c.severity}'>{c.severity}</span> · "
                    f"{_e(c.category)} · line {c.line}{side} · confidence {c.confidence:.1f} · "
                    f"<a href='{_e(file_url)}'>files on GitHub</a></header>"
                    f"{_diff(c.excerpt)}<div class='body'>{_md.render(c.body)}</div></div>"
                )

    if r.unanchored:
        parts.append("<h2>Comments outside the diff</h2>")
        parts.append("<p class='muted'>On GitHub these would go into the review summary.</p>")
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
        f"effort {_e(m.effort)} · {m.duration_s:.0f}s · {m.num_turns or '?'} turns{cost} · "
        f"{_e(m.created_at)}</p>"
    )
    return "\n".join(parts)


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
