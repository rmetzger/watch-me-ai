"""Backend that runs the Claude Code CLI headless.

Least privilege:
- ``--restricted``: no Bash or other code-running tools, no WebFetch, user /
  project / local settings files ignored. ``--strict-mcp-config``: no MCP servers.
- ``--tools Read,Grep,Glob``: read-only access to the checkout (the working dir).
- The child process gets a minimal environment: no GitHub token or other
  secrets, only what the CLI needs to run and authenticate.

Authentication is whatever the CLI is logged in with (subscription OAuth token,
``ANTHROPIC_API_KEY``, Bedrock / Vertex settings, ...).
"""

from __future__ import annotations

import json
import os
import re
import subprocess
import time
from collections.abc import Callable
from typing import Any

from flink_reviewer.backends.base import (
    AgentResult,
    AgentTask,
    BackendError,
    BackendTimeoutError,
    UsageLimitError,
)

READ_ONLY_TOOLS = "Read,Grep,Glob"

_ENV_KEEP = (
    "HOME", "PATH", "LANG", "LC_ALL", "TERM", "TMPDIR", "USER", "SHELL", "XDG_CONFIG_HOME",
    "CLAUDE_CONFIG_DIR", "CLAUDE_CODE_OAUTH_TOKEN",
)  # fmt: skip
# No blanket CLAUDE_ prefix: a review started from inside a Claude Code session would
# inherit that session's effort level and messaging token.
_ENV_KEEP_PREFIXES = (
    "ANTHROPIC_", "CLAUDE_CODE_USE_", "AWS_", "GOOGLE_", "CLOUD_ML_", "VERTEX_",
)  # fmt: skip

_LIMIT_STATUSES = (429, 529)
# Limit messages the CLI prints itself, for runs without an api_error_status.
# Anchored to the start of a line: a review may mention rate limits, and stack
# frames contain numbers like cli.js:529:17.
_LIMIT_MESSAGE = re.compile(
    r"^(?:Error: )?(?:"
    r"API Error: (?:Repeated |Request rejected \()?(?:429|529)\b"
    r"|Claude (?:AI )?usage limit reached"
    r"|You've hit your [^\n]{0,60}\blimit\b"
    r")",
    re.MULTILINE,
)

Runner = Callable[..., subprocess.CompletedProcess]


class ClaudeCodeBackend:
    name = "claude-code"

    def __init__(self, binary: str = "claude", runner: Runner = subprocess.run) -> None:
        self._binary = binary
        self._runner = runner

    def command(self, task: AgentTask) -> list[str]:
        cmd = [
            self._binary,
            "--print",
            "--restricted",
            "--strict-mcp-config",
            "--tools", READ_ONLY_TOOLS,
            "--no-session-persistence",
            "--output-format", "json",
            "--json-schema", json.dumps(task.schema),
            "--append-system-prompt", task.system_prompt,
        ]  # fmt: skip
        if task.model:
            cmd += ["--model", task.model]
        if task.effort:
            cmd += ["--effort", task.effort]
        return cmd

    def run(self, task: AgentTask) -> AgentResult:
        started = time.monotonic()
        try:
            completed = self._runner(
                self.command(task),
                input=task.prompt,
                capture_output=True,
                text=True,
                cwd=task.workdir,
                env=_minimal_env(),
                timeout=task.timeout_s,
                check=False,
            )
        except subprocess.TimeoutExpired as e:
            raise BackendTimeoutError(f"claude timed out after {task.timeout_s}s") from e
        duration = time.monotonic() - started
        return parse_result(completed.stdout, completed.stderr, completed.returncode, duration)


def parse_result(stdout: str, stderr: str, returncode: int, duration_s: float) -> AgentResult:
    try:
        data: dict[str, Any] = json.loads(stdout)
    except json.JSONDecodeError as e:
        detail = (stderr or stdout).strip()[-2000:]
        error = UsageLimitError if _LIMIT_MESSAGE.search(detail) else BackendError
        raise error(f"claude exited {returncode} without JSON output: {detail}") from e

    if data.get("is_error") or data.get("subtype") != "success":
        error = UsageLimitError if _hit_limit(data) else BackendError
        raise error(
            f"claude run failed ({data.get('subtype')}, "
            f"{data.get('terminal_reason')}): {str(data.get('result'))[:2000]}"
        )
    output = data.get("structured_output")
    if not isinstance(output, dict):
        raise BackendError("claude returned no structured output")

    model_usage: dict[str, Any] = data.get("modelUsage") or {}
    return AgentResult(
        output=output,
        model=",".join(model_usage) or "unknown",
        duration_s=duration_s,
        num_turns=data.get("num_turns"),
        cost_usd_estimate=data.get("total_cost_usd"),
        usage={"total": data.get("usage", {}), "by_model": model_usage},
    )


def _hit_limit(data: dict[str, Any]) -> bool:
    """Whether a failed run was stopped by a provider limit."""
    status = data.get("api_error_status")
    if status is not None:
        return status in _LIMIT_STATUSES
    # The CLI reports API errors as subtype "success" with is_error set and its
    # own message as the result. With other subtypes the result is model output.
    if data.get("subtype") != "success":
        return False
    return _LIMIT_MESSAGE.match(str(data.get("result"))) is not None


def _minimal_env() -> dict[str, str]:
    return {
        key: value
        for key, value in os.environ.items()
        if key in _ENV_KEEP or key.startswith(_ENV_KEEP_PREFIXES)
    }
