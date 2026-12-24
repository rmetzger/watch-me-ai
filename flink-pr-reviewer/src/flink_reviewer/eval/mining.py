"""Mine bug-introducing/fix commit pairs from a local Flink clone.

``git blame`` on the lines a fix touches gives candidate pairs. Blame often points
at a commit that only moved the buggy line, so candidates still need the LLM check
in ``validate.py`` before they go into an eval set.
"""

from __future__ import annotations

import re
import subprocess
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from pydantic import BaseModel

_FIX = re.compile(
    r"\b(fix|fixes|fixed|prevent|avoid|npe|nullpointer\w*|deadlock|race|leak|leaks|corrupt\w*|"
    r"wrong|wrongly|incorrect|incorrectly|regression|broken|crash|overflow|missing|fails?|"
    r"should|cannot|can't|doesn't|does not|not work\w*|lost|loss|duplicate[ds]?|stuck|hang\w*)\b",
    re.I,
)
_SKIP_FIX = re.compile(
    r"\b(flaky|instability|unstable|tests?|itcase|ut|typos?|javadocs?|docs?|documentation|"
    r"spotless|checkstyle|format|lint|ci|azure|maven|pom|bump|upgrade|deprecat\w*|revert|"
    r"refactor|cleanup|clean up|rename|unused|import|logging|log message|error message|"
    r"warnings?)\b",
    re.I,
)
_SKIP_INTRO = re.compile(
    r"\b(spotless|checkstyle|reformat|copyright|license header|migrate|junit|rename|move|"
    r"refactor|cleanup|clean up|code style|revert)\b",
    re.I,
)
_HUNK = re.compile(r"^@@ -(\d+)(?:,(\d+))? \+\d+(?:,\d+)? @@", re.M)


class CandidatePair(BaseModel):
    bug_jira: str
    fix_sha: str
    fix_date: str
    fix_subject: str
    fix_pr: int | None
    prod_files: list[str]
    intro_sha: str
    intro_parent: str
    intro_date: str
    intro_jira: str | None
    intro_pr: int | None
    intro_subject: str
    blame_share: float


def _git(repo: Path, *args: str) -> str:
    return subprocess.run(
        ["git", "-C", str(repo), *args],
        check=True,
        capture_output=True,
        text=True,
        errors="replace",
    ).stdout


def is_prod_file(path: str) -> bool:
    if "/test/" in path or "/tests/" in path or path.startswith("docs/"):
        return False
    if "/src/main/" in path and path.endswith((".java", ".scala")):
        return True
    return path.startswith("flink-python/pyflink/") and path.endswith((".py", ".pyx"))


def _pr_number(text: str) -> int | None:
    m = re.search(r"(?:closes #|\(#)(\d{4,5})\b", text, re.I)
    return int(m.group(1)) if m else None


def _numstat(repo: Path, old: str, new: str) -> list[tuple[int, int, str]]:
    rows = []
    for line in _git(repo, "diff", "--no-renames", "--numstat", old, new).splitlines():
        cols = line.split("\t")
        if len(cols) == 3 and cols[0] != "-":
            rows.append((int(cols[0]), int(cols[1]), cols[2]))
    return rows


def blame_ranges(udiff: str) -> list[tuple[int, int]]:
    """Old-side line ranges to blame. Pure insertions blame the two lines around them."""
    ranges = []
    for m in _HUNK.finditer(udiff):
        start = int(m.group(1))
        count = int(m.group(2)) if m.group(2) is not None else 1
        if count:
            ranges.append((start, start + count - 1))
        elif start > 0:
            ranges.append((start, start + 1))
    return ranges


def _check_fix(repo: Path, fix: tuple[str, str, str, str, str]) -> CandidatePair | None:
    sha, parent, date, subject, body = fix
    stats = _numstat(repo, parent, sha)
    prod = [(a, d, p) for a, d, p in stats if is_prod_file(p) and d + a > 0]
    if not 1 <= len(prod) <= 3 or sum(a + d for a, d, _ in prod) > 90:
        return None

    blamed: Counter[str] = Counter()
    for _, _, path in prod:
        for start, end in blame_ranges(_git(repo, "diff", "-U0", parent, sha, "--", path)):
            try:
                out = _git(
                    repo, "blame", "-w", "-M", "--porcelain", f"-L{start},{end}", parent, "--", path
                )
            except subprocess.CalledProcessError:
                continue  # insertion at end of file, or file added by the fix
            blamed.update(re.findall(r"^([0-9a-f]{40}) \d+ \d+", out, re.M))
    if not blamed:
        return None
    intro, hits = blamed.most_common(1)[0]
    share = hits / blamed.total()
    if share < 0.7:
        return None

    meta = _git(repo, "show", "-s", "--format=%P%x1f%cs%x1f%s%x1f%b", intro).split("\x1f")
    if not meta[0].strip():
        return None
    intro_parent, intro_date, intro_subject = meta[0].split()[0], meta[1], meta[2].strip()
    if intro_date < "2020-01-01" or _SKIP_INTRO.search(intro_subject):
        return None
    intro_stats = _numstat(repo, intro_parent, intro)
    if len(intro_stats) > 40 or not 5 <= sum(a + d for a, d, _ in intro_stats) <= 2000:
        return None

    bug_jira = re.findall(r"FLINK-\d+", subject)[0]
    intro_jiras = re.findall(r"FLINK-\d+", intro_subject)
    # A follow-up commit under the same ticket is usually planned work, not an escaped bug.
    if bug_jira in intro_jiras:
        return None
    return CandidatePair(
        bug_jira=bug_jira,
        fix_sha=sha,
        fix_date=date,
        fix_subject=subject,
        fix_pr=_pr_number(subject + "\n" + body),
        prod_files=[p for _, _, p in prod],
        intro_sha=intro,
        intro_parent=intro_parent,
        intro_date=intro_date,
        intro_jira=intro_jiras[0] if intro_jiras else None,
        intro_pr=_pr_number(intro_subject + "\n" + meta[3]),
        intro_subject=intro_subject,
        blame_share=round(share, 2),
    )


def mine_pairs(
    repo: Path,
    *,
    since: str = "2020-03-01",
    exclude_jiras: set[str] | None = None,
    exclude_shas: set[str] | None = None,
    workers: int = 6,
) -> list[CandidatePair]:
    """Return candidate pairs, at most one per bug ticket and per introducing commit."""
    raw = _git(
        repo,
        "log",
        "--no-merges",
        f"--since={since}",
        "--format=%H%x1f%P%x1f%cs%x1f%s%x1f%b%x1e",
    )
    fixes = []
    for chunk in raw.split("\x1e"):
        parts = chunk.strip("\n").split("\x1f")
        if len(parts) != 5 or not parts[1].strip():
            continue
        subject = parts[3]
        if not re.search(r"FLINK-\d+", subject):
            continue
        if _FIX.search(subject) and not _SKIP_FIX.search(subject):
            fixes.append((parts[0], parts[1].split()[0], parts[2], subject, parts[4]))

    with ThreadPoolExecutor(max_workers=workers) as pool:
        found = list(pool.map(lambda f: _check_fix(repo, f), fixes))

    seen_jiras = set(exclude_jiras or ())
    seen_shas = set(exclude_shas or ())
    pairs = []
    for pair in found:
        if pair is None or pair.bug_jira in seen_jiras or pair.intro_sha in seen_shas:
            continue
        seen_jiras.add(pair.bug_jira)
        seen_shas.add(pair.intro_sha)
        pairs.append(pair)
    print(f"{len(fixes)} fix commits by subject, {len(pairs)} candidate pairs", flush=True)
    return pairs
