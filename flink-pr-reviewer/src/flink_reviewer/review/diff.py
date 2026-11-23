"""Unified diff parsing: line-numbered rendering for the prompt, and anchors.

GitHub accepts inline review comments only on lines that appear in a diff hunk:
on the RIGHT side (new file) for added and context lines, on the LEFT side (old
file) for removed lines. ``DiffFile.anchors`` holds exactly those positions.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field

_HUNK = re.compile(r"^@@ -(\d+)(?:,(\d+))? \+(\d+)(?:,(\d+))? @@(.*)$")


@dataclass(frozen=True)
class DiffLine:
    kind: str  # "+", "-" or " "
    text: str
    old_line: int | None
    new_line: int | None


@dataclass
class Hunk:
    header: str
    lines: list[DiffLine] = field(default_factory=list)


@dataclass
class DiffFile:
    old_path: str | None
    new_path: str | None
    hunks: list[Hunk] = field(default_factory=list)
    binary: bool = False

    @property
    def path(self) -> str:
        return self.new_path or self.old_path or ""

    @property
    def anchors(self) -> set[tuple[str, int]]:
        """(side, line) pairs that accept an inline comment."""
        result: set[tuple[str, int]] = set()
        for hunk in self.hunks:
            for line in hunk.lines:
                if line.kind == "-" and line.old_line is not None:
                    result.add(("LEFT", line.old_line))
                elif line.new_line is not None:
                    result.add(("RIGHT", line.new_line))
        return result

    @property
    def changed_lines(self) -> int:
        return sum(1 for h in self.hunks for line in h.lines if line.kind in "+-")


def parse_diff(text: str) -> list[DiffFile]:
    files: list[DiffFile] = []
    current: DiffFile | None = None
    hunk: Hunk | None = None
    old_no = new_no = 0

    for raw in text.splitlines():
        if raw.startswith("diff --git "):
            current = DiffFile(old_path=None, new_path=None)
            files.append(current)
            hunk = None
            continue
        if current is None:
            continue
        if hunk is None:
            if raw.startswith("--- "):
                current.old_path = _strip_prefix(raw[4:])
            elif raw.startswith("+++ "):
                current.new_path = _strip_prefix(raw[4:])
            elif raw.startswith("rename from "):
                current.old_path = raw[len("rename from ") :]
            elif raw.startswith("rename to "):
                current.new_path = raw[len("rename to ") :]
            elif raw.startswith("Binary files "):
                current.binary = True
        match = _HUNK.match(raw)
        if match:
            old_no, new_no = int(match.group(1)), int(match.group(3))
            hunk = Hunk(header=raw)
            current.hunks.append(hunk)
            continue
        if hunk is None or not raw or raw.startswith("\\"):
            continue
        kind, body = raw[0], raw[1:]
        if kind == "+":
            hunk.lines.append(DiffLine("+", body, None, new_no))
            new_no += 1
        elif kind == "-":
            hunk.lines.append(DiffLine("-", body, old_no, None))
            old_no += 1
        elif kind == " ":
            hunk.lines.append(DiffLine(" ", body, old_no, new_no))
            old_no += 1
            new_no += 1
    return files


def render_numbered(files: list[DiffFile]) -> str:
    """The diff with explicit line numbers: ``R<n>`` new side, ``L<n>`` old side."""
    out: list[str] = []
    for f in files:
        status = _status(f)
        out.append(f"=== {f.path} ({status})")
        if f.binary:
            out.append("(binary file)")
            continue
        for hunk in f.hunks:
            out.append(hunk.header)
            for line in hunk.lines:
                if line.kind == "-":
                    out.append(f"L{line.old_line:<6} - {line.text}")
                elif line.kind == "+":
                    out.append(f"R{line.new_line:<6} + {line.text}")
                else:
                    out.append(f"R{line.new_line:<6}   {line.text}")
        out.append("")
    return "\n".join(out)


def excerpt(files: list[DiffFile], path: str, side: str, line: int, radius: int = 3) -> str:
    """A few diff lines around an anchor, for rendering a comment in context."""
    for f in files:
        if f.path != path:
            continue
        for hunk in f.hunks:
            for i, dl in enumerate(hunk.lines):
                number = dl.old_line if side == "LEFT" else dl.new_line
                if number == line and (side == "LEFT") == (dl.kind == "-"):
                    window = hunk.lines[max(0, i - radius) : i + radius + 1]
                    return "\n".join(f"{d.kind}{d.text}" for d in window)
    return ""


def _status(f: DiffFile) -> str:
    if f.old_path is None:
        return "added"
    if f.new_path is None:
        return "deleted"
    if f.old_path != f.new_path:
        return f"renamed from {f.old_path}"
    return "modified"


def _strip_prefix(path: str) -> str | None:
    path = path.strip()
    if path == "/dev/null":
        return None
    return path[2:] if path[:2] in ("a/", "b/") else path
