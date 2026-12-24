"""HTML of the quality page and of the page for each eval bug."""

from __future__ import annotations

from flink_reviewer.config import Config
from flink_reviewer.eval.models import GroundTruth, SampleRunResult
from flink_reviewer.review.schema import Review
from flink_reviewer.service.pages import escape, markdown, page, tile
from flink_reviewer.service.quality import (
    CUSTOM_SKILL,
    EARLIER_SKILLS,
    LabelCheck,
    Quality,
    Score,
)

JIRA = "https://issues.apache.org/jira/browse/"
_VERDICT = {
    "caught": ("Caught", "approve"),
    "partial": ("Partly", "comment"),
    "missed": ("Missed", "changes"),
}


def quality_page(quality: Quality, config: Config) -> str:
    repo_url = config.post.project_url
    parts = ["<h1>Review quality</h1>"]
    if quality.headline:
        parts.append(_headline(quality, quality.headline, config))
    else:
        parts.append("<p>There are no complete eval results yet.</p>")
    if quality.comparison:
        parts.append(_comparison(quality.comparison))
    if quality.skill_text:
        source = f" (<a href='{escape(repo_url)}/{CUSTOM_SKILL}'>on GitHub</a>)" if repo_url else ""
        parts.append(
            f"<h2 id='skill'>The review skill</h2>\n<p>These are the full instructions the models "
            f"get for reviewing Flink code{source}. A short wrapper adds the output format.</p>\n"
            f"<pre class='wrap'>{escape(quality.skill_text.strip())}</pre>"
        )
    if quality.headline:
        parts.append(_bugs(quality, quality.headline, repo_url))
    return page("Review quality", "\n".join(parts))


def _headline(quality: Quality, score: Score, config: Config) -> str:
    total = score.size()
    caught, partial, missed = (score.count(v) for v in _VERDICT)
    model, day = escape(score.model), score.finished.date().isoformat()
    judge = f", with a final check by {escape(score.final_model)}" if score.final_model else ""
    if score.matches(config):
        usage = "New reviews on this site use the same skill and model."
    else:
        usage = (
            "New reviews on this site currently use a different setup, so these numbers "
            "don't describe them."
        )
    if not score.current:
        usage += (
            " The skill or its settings have changed since this run, so the text below may be "
            "newer than the scores."
        )
    cost = f" and costs ${score.cost:.2f} at API prices" if score.cost is not None else ""
    return f"""<p>To measure the reviewer, we give it {total} real commits to Apache Flink. We
found them by tracing later bug fixes back to the commit that seems to have introduced the bug. The
reviewer isn't told that there is a bug. Then we check whether its review points it out.</p>
<div class="tiles">
{tile(f"{caught} of {total}", "bugs caught", "approve")}
{tile(str(partial), "partly: right area, wrong cause", "comment")}
{tile(str(missed), "missed", "changes")}
{tile(f"{score.noise:.1f}", "noise findings per review")}
</div>
{_bar(caught, partial, missed)}
<p>Measured on {day} with <a href="#skill">our Flink review skill</a> on {model}{judge}.
A review takes {score.seconds:.0f} seconds on average{cost}. {usage}</p>
{_subsets(quality, score)}
<h2>What the numbers don't show</h2>
<ul>
<li>Another model call ({escape(score.judge_model)}) decides whether a review caught the bug and
how many findings are noise, meaning nitpicks or unproven claims. It can be wrong. You can read
its reasons for <a href="#bugs">each bug</a>.</li>
<li>Every commit in the test was picked because of a bug. We haven't yet measured how often
the reviewer raises false alarms on good pull requests.</li>
<li>The fixes are public, so the models may have seen some of them in training.</li>
<li>Each bug was reviewed once. A second run would give slightly different numbers.</li>
<li>In the test the model reviews a commit and can use git. On this site it gets the pull
request's diff and can only read files. In a smaller test with these limits it caught about as many
bugs, but raised more points that weren't worth acting on.</li>
</ul>"""


def _subsets(quality: Quality, score: Score) -> str:
    """The same reviewer on the bugs with a confirmed label and on the holdout bugs."""
    rows, text = [(f"All {score.size()} commits", score)], []
    confirmed = quality.confirmed()
    if confirmed:
        rejected = [c for c in quality.labels.values() if not c.label_ok]
        wrong = sum(c.functional_bug and not c.introduced_by_commit for c in rejected)
        rows.append((f"The {confirmed.size()} that passed a check", confirmed))
        checked = f"{len(quality.labels)} of the {score.size()}"
        text.append(
            f"<p>Not every commit in the test is right. An AI model checked {checked} and "
            f"rejected {len(rejected)}. In {wrong} of those, it says that a different "
            "commit introduced the bug, so the reviewer had little chance to find it. "
            "The rest are doubtful. This check can be wrong too.</p>"
        )
    if quality.holdout:
        size = quality.holdout.size()
        rows.append((f"{size} other bugs", quality.holdout))
        text.append(
            f"<p>The {size} other bugs come from a newer collection in which every commit passed "
            "such a check. They weren't used to improve the skill.</p>"
        )
    if not text:
        return ""
    body = "".join(
        f"<tr><td>{label}</td><td>{s.count('caught')} ({100 * s.count('caught') / s.size():.0f}%)"
        f"</td><td>{s.count('partial')}</td><td>{s.count('missed')}</td><td>{s.noise:.1f}</td></tr>"
        for label, s in rows
    )
    return f"""<h2>Which bugs count</h2>
{"".join(text)}
<div class="table-wrap"><table>
<thead><tr><th>Bugs</th><th>Caught</th><th>Partly</th><th>Missed</th>
<th>Noise per review</th></tr></thead>
<tbody>{body}</tbody>
</table></div>"""


def _bar(caught: int, partial: int, missed: int) -> str:
    # SVG attributes, because the CSP forbids inline styles.
    total = caught + partial + missed
    x, rects = 0.0, []
    for count, css in ((caught, "approve"), (partial, "comment"), (missed, "changes")):
        if count:
            width = 1000 * count / total
            rects.append(
                f"<rect class='{css}' x='{x:.1f}' width='{max(width - 3, 1):.1f}' height='12'/>"
            )
            x += width
    return (
        f"<svg class='bar' viewBox='0 0 1000 12' preserveAspectRatio='none' role='img' "
        f"aria-label='{caught} caught, {partial} partly, {missed} missed'>{''.join(rects)}</svg>"
    )


def _comparison(scores: tuple[Score, ...]) -> str:
    rows = "".join(
        f"<tr><td>{escape(s.skill)}</td><td>{escape(s.model)}</td>"
        f"<td>{s.count('caught')}</td><td>{s.count('partial')}</td><td>{s.count('missed')}</td>"
        f"<td>{s.noise:.1f}</td>"
        f"<td>{f'${s.cost:.2f}' if s.cost is not None else 'not reported'}</td></tr>"
        for s in scores
    )
    return f"""<h2>Compared with other skills</h2>
<p>The same {scores[0].size()} bugs, reviewed with the first version of our skill
(custom-flink-review, a single agent) and with two general-purpose ones, on three models.
With so few bugs, a difference of one or two is chance.</p>
<div class="table-wrap"><table>
<thead><tr><th>Skill</th><th>Model</th><th>Caught</th><th>Partly</th><th>Missed</th>
<th>Noise per review</th><th>Cost per review</th></tr></thead>
<tbody>{rows}</tbody>
</table></div>"""


def _bugs(quality: Quality, score: Score, repo_url: str) -> str:
    parts = [
        '<h2 id="bugs">Every bug in the test</h2>',
        "<p>Each page has the bug, the review and the reason for the result.</p>",
        _bug_table(score, quality.labels, repo_url),
    ]
    if quality.holdout:
        parts.append(f"<h2>The {quality.holdout.size()} other bugs</h2>")
        parts.append(_bug_table(quality.holdout, {}, repo_url))
    return "\n".join(parts)


def _bug_table(score: Score, labels: dict[str, LabelCheck], repo_url: str) -> str:
    def confirmed(bug: str) -> str:
        if not labels:
            return ""
        check = labels.get(bug)
        text = "not checked" if check is None else "yes" if check.label_ok else "no"
        return f"<td>{text}</td>"

    rows = "".join(
        f"<tr><td><a href='/quality/{escape(r.sample_id)}'>{escape(r.sample_id)}</a></td>"
        f"<td>{escape(r.subsystem)}</td>{confirmed(r.sample_id)}<td>{_badge(r)}</td></tr>"
        for r in score.results
    )
    data = (
        f"<p class='muted'><a href='{escape(repo_url)}/eval/runs/{escape(score.run)}'>"
        "Raw results on GitHub</a></p>"
        if repo_url
        else ""
    )
    checked = "<th>Passed check</th>" if labels else ""
    return f"""<div class="table-wrap"><table>
<thead><tr><th>Bug</th><th>Area</th>{checked}<th>Result</th></tr></thead>
<tbody>{rows}</tbody>
</table></div>
{data}"""


def bug_page(
    result: SampleRunResult, truth: GroundTruth | None, label: LabelCheck | None = None
) -> str:
    judge = result.judge
    description = f"<h2>The bug</h2>\n{markdown(truth.problem_description)}" if truth else ""
    ticket = truth.bug_jira if truth else result.sample_id
    reasoning = markdown(judge.reasoning) if judge else ""
    doubt = (
        "<h2>Doubts about this test case</h2>\n"
        "<p>An AI model that checked the test cases rejected it. Its reasons:</p>\n"
        + markdown(label.reasoning)
        if label and not label.label_ok
        else ""
    )
    return page(
        f"Eval: {result.sample_id}",
        f"""<h1>Eval: {escape(result.sample_id)}</h1>
<p>{_badge(result)} <span class="meta">· {escape(result.subsystem)} ·
<a href="{JIRA}{escape(ticket)}">Flink ticket</a> · <a href="/quality#bugs">all bugs</a></span></p>
{description}
{doubt}
<h2>Why it counts as {_VERDICT[judge.verdict][0].lower() if judge else "unjudged"}</h2>
{reasoning}
<h2>The review</h2>
<p class="muted">Written by {escape(result.model)} for the commit we traced the bug to. Its
other findings may be wrong.</p>
<div class="card"><div class="body">{markdown(result.review_text)}</div></div>""",
    )


def _badge(result: SampleRunResult) -> str:
    label, css = _VERDICT[result.judge.verdict] if result.judge else ("Unjudged", "muted")
    return f"<span class='status {css}'>{label}</span>"


# -- notes on the other pages ------------------------------------------------


def review_note(review: Review, score: Score | None) -> str:
    """HTML that says how far the eval results apply to a review."""
    link = "<a href='/quality'>"
    if score and score.made(review):
        return (
            f"Reviewed with {link}our Flink review skill</a>. With this skill and model it caught "
            f"{score.count('caught')} of {score.size()} known bugs in our test."
            + (" The test doesn't cover checks against the ticket." if review.meta.context else "")
        )
    if review.meta.skill == CUSTOM_SKILL:
        return (
            f"Reviewed with {link}our Flink review skill</a>, but not with the exact version, "
            "model and effort we tested."
        )
    if review.meta.skill in EARLIER_SKILLS:
        return f"Reviewed with an earlier version of {link}our Flink review skill</a>."
    if review.meta.skill:
        return f"Reviewed with a skill that our {link}quality tests</a> don't cover."
    return f"Reviewed with a prompt that our {link}quality tests</a> don't cover."


def index_note(reviews: list[Review], score: Score | None) -> str:
    if score is None:
        return ""
    made = sum(score.made(r) for r in reviews)
    return (
        f"In our test, <a href='/quality'>the review skill</a> caught {score.count('caught')} of "
        f"{score.size()} known Flink bugs. {made} of the {len(reviews)} reviews here "
        f"were made with the tested skill and model. The <a href='/status'>status page</a> shows "
        "what is being reviewed now."
    )
