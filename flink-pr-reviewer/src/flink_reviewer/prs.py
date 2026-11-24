"""Parsing PR references typed by people (CLI arguments, the submit form)."""

from __future__ import annotations

import re

MAX_PR_NUMBER = 9_999_999

_URL = re.compile(
    r"^(?:https?://)?(?:www\.)?github\.com/(?P<repo>[\w.-]+/[\w.-]+)/pull/(?P<number>\d+)"
    r"(?:[/?#].*)?$",
    re.IGNORECASE,
)
_SHORT = re.compile(r"^(?:(?P<repo>[\w.-]+/[\w.-]+))?#?(?P<number>\d+)$")


def parse_pr_ref(value: str, repo: str) -> int:
    """PR number from "30022", "#30022", "apache/flink#30022" or a GitHub PR URL.

    Raises ValueError for anything else, including PRs of other repositories.
    """
    text = value.strip()
    match = _URL.match(text) or _SHORT.match(text)
    if not match:
        raise ValueError(f"not a PR number or GitHub PR URL: {value!r}")
    if match.group("repo") and match.group("repo").lower() != repo.lower():
        raise ValueError(f"only {repo} pull requests can be reviewed, not {match.group('repo')}")
    number = int(match.group("number"))
    if not 1 <= number <= MAX_PR_NUMBER:
        raise ValueError(f"not a valid PR number: {number}")
    return number
