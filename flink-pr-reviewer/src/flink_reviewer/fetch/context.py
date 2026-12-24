"""The Jira ticket and FLIP behind a PR, from the public Apache APIs.

Everything goes through the shared HTTP client: tickets are cached for
``fair_use.jira_ttl_days``, FLIPs for ``fair_use.flip_ttl_days``. The result is stored
next to the PR snapshot. Missing context never stops a review; it is recorded, so the
website can say what the reviewer didn't see.
"""

from __future__ import annotations

import json
import logging
import re
from datetime import UTC, datetime
from html.parser import HTMLParser
from pathlib import Path
from typing import Any

import httpx
from pydantic import BaseModel

from flink_reviewer.config import Config, FairUseConfig
from flink_reviewer.fetch.http import (
    BudgetExceededError,
    HttpClient,
    HttpError,
    RateLimitedError,
)

log = logging.getLogger(__name__)

JIRA = "https://issues.apache.org/jira"
WIKI = "https://cwiki.apache.org/confluence"
_JIRA_FIELDS = (
    "summary,description,issuetype,status,priority,versions,fixVersions,components,"
    "issuelinks,parent,comment"
)
_BOTS = {"asf github bot", "flink jira bot", "asf subversion and git services"}

_TICKET = re.compile(r"\bFLINK-\d+\b")
_FLIP = re.compile(r"\bFLIP[-\s+](\d+)\b")  # wiki titles and links: "FLIP 505", "FLIP+505"
_WIKI_PAGE = re.compile(r"cwiki\.apache\.org/confluence/\S*?pageId=(\d+)")
_HTML_COMMENT = re.compile(r"<!--.*?-->", re.DOTALL)

# Four agents read this, so a few hundred comments or a book-sized FLIP must not crowd
# out the diff. About four characters per token.
_MAX_DESCRIPTION = 15_000
_MAX_COMMENTS = 20_000
_MAX_FLIP = 80_000
_MAX_TICKETS = 2
_MAX_FLIPS = 2


class ContextDocument(BaseModel):
    kind: str  # "jira" or "flip"
    name: str  # FLINK-123 or FLIP-27
    url: str
    text: str


class PrContext(BaseModel):
    documents: list[ContextDocument] = []
    missing: list[str] = []  # names we know of but couldn't load


def context_path(data_dir: Path, number: int) -> Path:
    return data_dir / "prs" / str(number) / "context.json"


def load_context(data_dir: Path, number: int) -> PrContext:
    path = context_path(data_dir, number)
    return PrContext.model_validate_json(path.read_text()) if path.is_file() else PrContext()


def fetch_pr_context(
    http: HttpClient,
    fair_use: FairUseConfig,
    snapshot: dict[str, Any],
    data_dir: Path,
    *,
    as_of: datetime | None = None,
) -> PrContext:
    """Fetch (or reuse) the tickets and FLIPs a PR names and store them. With ``as_of``,
    ticket comments written later are left out, and so are links and status, which carry no
    date: for reviewing an old commit without knowledge of what happened next."""
    pr = snapshot["pr"]
    body = _HTML_COMMENT.sub("", pr["body"])  # the hints of Flink's PR template
    messages = "\n".join(c["message"] for c in snapshot["commits"])
    context = PrContext()

    # The title names the ticket; a description often mentions unrelated ones.
    tickets = []
    for key in _ticket_keys(snapshot):
        issue = _get(http, f"{JIRA}/rest/api/2/issue/{key}", fair_use.jira_ttl_days, _JIRA_FIELDS)
        if issue is None:
            context.missing.append(key)
            continue
        tickets.append(issue)
        context.documents.append(
            ContextDocument(
                kind="jira", name=key, url=f"{JIRA}/browse/{key}", text=render_ticket(issue, as_of)
            )
        )

    texts = [f"{pr['title']}\n{body}\n{messages}", *map(_ticket_text, tickets)]
    if not any(_FLIP.search(t) or _WIKI_PAGE.search(t) for t in texts):
        # Sub-tasks of a FLIP often name it only in the umbrella ticket.
        for parent in _unique(p["key"] for t in tickets if (p := t["fields"].get("parent"))):
            url = f"{JIRA}/rest/api/2/issue/{parent}"
            issue = _get(http, url, fair_use.jira_ttl_days, _JIRA_FIELDS)
            texts.append(_ticket_text(issue) if issue else "")
    text = "\n".join(texts)
    names = [f"FLIP-{n}" for n in _unique(_FLIP.findall(text))]
    pages = _unique(_WIKI_PAGE.findall(text))
    for name in names[:_MAX_FLIPS] or pages[:1]:
        page = _flip_page(http, name, fair_use.flip_ttl_days)
        if page is None:
            context.missing.append(name if name.startswith("FLIP") else f"wiki page {name}")
            continue
        found = _FLIP.search(page["title"])
        if not found:  # some other wiki page
            continue
        context.documents.append(
            ContextDocument(
                kind="flip",
                name=f"FLIP-{found.group(1)}",
                url=f"{WIKI}/pages/viewpage.action?pageId={page['id']}",
                text=f"{page['title']}\n\n"
                + _shorten(html_to_text(page["body"]["view"]["value"]), _MAX_FLIP),
            )
        )

    if context.missing and as_of is None:
        # Apache is down or our daily budget is spent: an older copy beats none. Without the
        # ticket we may not know which FLIP it names, so keep every FLIP we had.
        have = {d.name for d in context.documents}
        for old in load_context(data_dir, pr["number"]).documents:
            if old.name not in have and (old.kind == "flip" or old.name in context.missing):
                context.documents.append(old)
        have = {d.name for d in context.documents}
        context.missing = [name for name in context.missing if name not in have]

    _store(context, data_dir, pr["number"])
    return context


def _ticket_keys(snapshot: dict[str, Any]) -> list[str]:
    messages = "\n".join(c["message"] for c in snapshot["commits"])
    title_keys = _TICKET.findall(snapshot["pr"]["title"])
    return _unique(title_keys or _TICKET.findall(messages))[:_MAX_TICKETS]


def _store(context: PrContext, data_dir: Path, number: int) -> None:
    path = context_path(data_dir, number)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(context.model_dump(), indent=2, ensure_ascii=False) + "\n")


def refresh_context(config: Config, http: HttpClient, snapshot: dict[str, Any]) -> PrContext:
    """``fetch_pr_context`` as configured. No surprise in a ticket or wiki page may stop
    the review, so an unexpected answer counts as missing."""
    if not config.review.ticket_context:
        return PrContext()
    try:
        return fetch_pr_context(http, config.fair_use, snapshot, config.paths.data_dir)
    except Exception:
        number = snapshot["pr"]["number"]
        log.exception("could not build the context of #%s", number)
        context = load_context(config.paths.data_dir, number)
        if not context.documents:
            context = PrContext(missing=_ticket_keys(snapshot))
            _store(context, config.paths.data_dir, number)
        return context


def _get(http: HttpClient, url: str, ttl_days: int, fields: str = "", **params: str) -> Any | None:
    """The JSON answer, or None if it can't be had right now."""
    if fields:
        params["fields"] = fields
    try:
        return http.get_json(url, params=params or None, max_age_s=ttl_days * 86400).body
    except (HttpError, RateLimitedError, BudgetExceededError, httpx.HTTPError, ValueError) as e:
        log.warning("could not load %s: %s", url, e)
        return None


def _flip_page(http: HttpClient, name: str, ttl_days: int) -> Any | None:
    """A FLIP by name ("FLIP-27") or by wiki page id."""
    page_id = name
    if name.startswith("FLIP"):
        cql = f'space=FLINK and type=page and title ~ "{name}"'
        found = _get(http, f"{WIKI}/rest/api/content/search", ttl_days, cql=cql, limit="25")
        # Other FLIPs mention it in their titles: "FLIP-238: Introduce FLIP-27-based ...".
        page_id = next(
            (
                p["id"]
                for p in (found or {}).get("results", [])
                if (m := _FLIP.search(p["title"]))
                and not p["title"][: m.start()].strip(" [(")
                and f"FLIP-{m.group(1)}" == name
            ),
            "",
        )
        if not page_id:
            return None
    return _get(http, f"{WIKI}/rest/api/content/{page_id}", ttl_days, expand="body.view,version")


def _ticket_text(issue: dict[str, Any]) -> str:
    fields = issue["fields"]
    parent = fields.get("parent") or {}
    return "\n".join(
        [
            fields.get("summary") or "",
            fields.get("description") or "",
            parent.get("fields", {}).get("summary") or "",
        ]
    )


def render_ticket(issue: dict[str, Any], as_of: datetime | None = None) -> str:
    f = issue["fields"]

    def names(field: str) -> str:
        return ", ".join(v["name"] for v in f.get(field) or []) or "none"

    lines = [
        f"{issue['key']}: {f['summary']}",
        f"Type: {f['issuetype']['name']}, priority: {(f.get('priority') or {}).get('name', '?')}",
        f"Components: {names('components')}",
        f"Affects versions: {names('versions')}, fix versions: {names('fixVersions')}",
    ]
    if parent := f.get("parent"):
        lines.append(f"Parent: {parent['key']} {parent['fields']['summary']}")
    if as_of is None:
        lines.append(f"Status: {f['status']['name']}")
        for link in f.get("issuelinks") or []:
            for side, verb in (("inwardIssue", "inward"), ("outwardIssue", "outward")):
                if other := link.get(side):
                    summary = other["fields"]["summary"]
                    lines.append(f"Link: {link['type'][verb]} {other['key']} {summary}")
    lines += ["", _shorten(f.get("description") or "(no description)", _MAX_DESCRIPTION)]

    comments, size = [], 0
    for c in reversed((f.get("comment") or {}).get("comments", [])):
        author = (c.get("author") or {}).get("displayName", "unknown")
        if author.lower() in _BOTS:
            continue
        written = datetime.strptime(c["created"], "%Y-%m-%dT%H:%M:%S.%f%z").astimezone(UTC)
        if as_of and written > as_of:
            continue
        text = f"Comment by {author} on {written:%Y-%m-%d}:\n{c['body'].strip()}"
        size += len(text)
        if size > _MAX_COMMENTS:
            comments.append("(older comments left out)")
            break
        comments.append(text)
    return "\n\n".join(["\n".join(lines), *reversed(comments)]).strip()


def _shorten(text: str, limit: int) -> str:
    if len(text) <= limit:
        return text
    return f"{text[:limit]}\n(cut: {len(text) - limit} more characters)"


def _unique(items) -> list[str]:
    return list(dict.fromkeys(items))


_ROW = "\x01"  # marks the start of a table row


class _TextParser(HTMLParser):
    """Confluence's rendered HTML as plain text that keeps headings, lists, table rows
    and code. Struck-through text is marked, because FLIPs use it for dropped parts."""

    _BLOCKS = frozenset({"p", "div", "ul", "ol", "table", "pre", "br", "hr", "blockquote"})
    _SKIP = frozenset({"script", "style"})

    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.parts: list[str] = []
        self._pre = 0
        self._skip = 0

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if tag in self._SKIP:
            self._skip += 1
        elif re.fullmatch(r"h[1-6]", tag):
            self.parts.append("\n\n" + "#" * int(tag[1]) + " ")
        elif tag == "li":
            self.parts.append("\n- ")
        elif tag in ("td", "th"):
            self.parts.append(" | ")
        elif tag in ("s", "del", "strike"):
            self.parts.append("~~")
        elif tag == "tr":
            self.parts.append(f"\n{_ROW}")
        elif tag in self._BLOCKS:
            self.parts.append("\n```\n" if tag == "pre" else "\n")
            self._pre += tag == "pre"

    def handle_endtag(self, tag: str) -> None:
        if tag in self._SKIP:
            self._skip -= 1
        elif tag == "pre":
            self.parts.append("\n```\n")
            self._pre -= 1
        elif tag in ("s", "del", "strike"):
            self.parts.append("~~")
        elif re.fullmatch(r"h[1-6]", tag) or tag in ("p", "table"):
            self.parts.append("\n")

    def handle_data(self, data: str) -> None:
        if not self._skip:
            self.parts.append(data if self._pre else re.sub(r"\s+", " ", data))


def html_to_text(html: str) -> str:
    parser = _TextParser()
    parser.feed(html)
    parser.close()
    text = "".join(parser.parts)
    text = re.sub(r"\n- \s+", "\n- ", text)  # <li><p>text
    text = re.sub(rf"({_ROW}?)\s+\| \s*", r"\1 | ", text).replace(_ROW, "")  # one line per row
    text = re.sub(r"[ \t]+\n", "\n", text)
    return re.sub(r"\n{3,}", "\n\n", text).strip()
