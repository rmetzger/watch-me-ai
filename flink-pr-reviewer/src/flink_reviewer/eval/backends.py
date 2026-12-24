"""Headless CLI backends for running Markdown review skills and eval judges."""

from __future__ import annotations

import json
import os
import subprocess
import tempfile
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Protocol

_ENV_KEEP = (
    "HOME",
    "PATH",
    "LANG",
    "LC_ALL",
    "TERM",
    "TMPDIR",
    "USER",
    "SHELL",
    "XDG_CONFIG_HOME",
    "XDG_DATA_HOME",
    "XDG_STATE_HOME",
    "XDG_CACHE_HOME",
    "CLAUDE_CONFIG_DIR",
    "CLAUDE_CODE_OAUTH_TOKEN",
)
# No blanket CLAUDE_ prefix: when an eval is started from inside a Claude Code session,
# that would hand the session's effort level and messaging token to the reviewer.
_ENV_KEEP_PREFIXES = (
    "ANTHROPIC_",
    "CLAUDE_CODE_USE_",
    "AWS_",
    "GOOGLE_",
    "CLOUD_ML_",
    "VERTEX_",
)


def _minimal_env() -> dict[str, str]:
    return {
        key: value
        for key, value in os.environ.items()
        if key in _ENV_KEEP or key.startswith(_ENV_KEEP_PREFIXES)
    }


READ_ONLY_ALLOWED_TOOLS = ",".join(
    [
        "Read",
        "Glob",
        "Grep",
        "Task",
        "Agent",
        "Bash(git diff *)",
        "Bash(git show *)",
        "Bash(git log *)",
        "Bash(git status *)",
        "Bash(git rev-parse *)",
        "Bash(git ls-files *)",
    ]
)

READ_ONLY_DISALLOWED_TOOLS = ",".join(
    [
        "Edit",
        "Write",
        "MultiEdit",
        "NotebookEdit",
        "WebFetch",
        "WebSearch",
    ]
)


@dataclass(frozen=True)
class TokenUsage:
    input_tokens: int = 0
    output_tokens: int = 0
    cache_read_input_tokens: int = 0
    cache_creation_input_tokens: int = 0

    @property
    def total_tokens(self) -> int:
        return (
            self.input_tokens
            + self.output_tokens
            + self.cache_read_input_tokens
            + self.cache_creation_input_tokens
        )


@dataclass(frozen=True)
class EvalRequest:
    prompt: str
    workdir: Path
    model: str = ""
    system_prompt: str | None = None
    json_schema: dict[str, Any] | None = None
    effort: str | None = None
    max_budget_usd: float | None = None
    read_only: bool = True
    no_tools: bool = False
    timeout_s: int = 900


@dataclass(frozen=True)
class EvalResult:
    text: str
    structured_output: dict[str, Any] | None = None
    usage: TokenUsage = field(default_factory=TokenUsage)
    model_usage: dict[str, dict[str, Any]] = field(default_factory=dict)
    reported_cost_usd: float | None = None
    duration_s: float = 0.0
    is_error: bool = False
    raw: dict[str, Any] = field(default_factory=dict)


class EvalBackend(Protocol):
    """Runs an eval review or judge prompt against a local workspace."""

    def run(self, request: EvalRequest) -> EvalResult: ...


def parse_claude_json(stdout: str, duration_s: float) -> EvalResult:
    """Parse ``claude -p --output-format json`` output into an :class:`EvalResult`."""
    payload: dict[str, Any] = json.loads(stdout)
    usage_raw = payload.get("usage") or {}
    usage = TokenUsage(
        input_tokens=int(usage_raw.get("input_tokens", 0)),
        output_tokens=int(usage_raw.get("output_tokens", 0)),
        cache_read_input_tokens=int(usage_raw.get("cache_read_input_tokens", 0)),
        cache_creation_input_tokens=int(usage_raw.get("cache_creation_input_tokens", 0)),
    )
    model_usage = payload.get("modelUsage") or {}
    reported_cost = payload.get("total_cost_usd")
    cost_usd = float(reported_cost) if reported_cost is not None else None
    duration_ms = payload.get("duration_ms")
    measured_duration_s = float(duration_ms) / 1000.0 if duration_ms is not None else duration_s

    structured = payload.get("structured_output")
    text = str(payload.get("result") or "")
    if not text and structured is not None:
        text = json.dumps(structured)

    return EvalResult(
        text=text,
        structured_output=structured if isinstance(structured, dict) else None,
        usage=usage,
        model_usage=model_usage if isinstance(model_usage, dict) else {},
        reported_cost_usd=cost_usd,
        duration_s=measured_duration_s,
        is_error=bool(payload.get("is_error", False)),
        raw=payload,
    )


class ClaudeCodeEvalBackend:
    """Runs ``claude -p`` headless with read-only tools for free-text skill evals."""

    def __init__(self, binary: str = "claude") -> None:
        self.binary = binary

    def build_command(self, request: EvalRequest) -> list[str]:
        cmd = [
            self.binary,
            "-p",
            "--output-format",
            "json",
            "--no-session-persistence",
            "--disable-slash-commands",
            "--strict-mcp-config",
            "--setting-sources",
            "" if request.no_tools else "project",
        ]
        if request.model:
            cmd.extend(["--model", request.model])
        if request.effort:
            cmd.extend(["--effort", request.effort])
        if request.max_budget_usd is not None:
            cmd.extend(["--max-budget-usd", str(request.max_budget_usd)])
        if request.system_prompt:
            cmd.extend(["--append-system-prompt", request.system_prompt])
        if request.json_schema is not None:
            cmd.extend(["--json-schema", json.dumps(request.json_schema)])
        if request.no_tools:
            cmd.extend(["--restricted", "--tools", ""])
        elif request.read_only:
            cmd.extend(
                [
                    "--permission-mode",
                    "dontAsk",
                    "--allowedTools",
                    READ_ONLY_ALLOWED_TOOLS,
                    "--disallowedTools",
                    READ_ONLY_DISALLOWED_TOOLS,
                ]
            )
        return cmd

    def run(self, request: EvalRequest) -> EvalResult:
        cmd = self.build_command(request)
        start = time.monotonic()
        proc = subprocess.run(
            cmd,
            input=request.prompt,
            cwd=str(request.workdir),
            env=_minimal_env(),
            capture_output=True,
            text=True,
            timeout=request.timeout_s,
        )
        elapsed = time.monotonic() - start
        if proc.returncode != 0:
            raise RuntimeError(
                f"claude CLI exited with {proc.returncode}: "
                f"{(proc.stderr or proc.stdout).strip()[:1000]}"
            )
        return parse_claude_json(proc.stdout, elapsed)


def parse_agy_json(stdout: str, duration_s: float) -> EvalResult:
    """Parse ``agy --print --output-format json`` output into an :class:`EvalResult`."""
    text_out = stdout.strip()
    start_idx = text_out.find("{")
    if start_idx > 0:
        text_out = text_out[start_idx:]
    payload: dict[str, Any] = json.loads(text_out)

    usage_raw = payload.get("usage") or {}
    input_tokens = int(usage_raw.get("input_tokens", 0))
    output_tokens = int(usage_raw.get("output_tokens", 0))
    cache_read = int(usage_raw.get("cache_read_tokens", 0))
    thinking_tokens = int(usage_raw.get("thinking_tokens", 0))

    usage = TokenUsage(
        input_tokens=input_tokens,
        output_tokens=output_tokens,
        cache_read_input_tokens=cache_read,
        cache_creation_input_tokens=0,
    )
    model_name = str(payload.get("model") or "agy")
    model_usage = {
        model_name: {
            "inputTokens": input_tokens,
            "outputTokens": output_tokens,
            "thinkingTokens": thinking_tokens,
            "cacheReadInputTokens": cache_read,
        }
    }
    status = str(payload.get("status") or "").upper()
    is_error = status not in ("", "SUCCESS", "OK")
    duration = payload.get("duration_seconds")
    measured_duration_s = float(duration) if duration is not None else duration_s

    structured = payload.get("structured_output")
    response_text = str(payload.get("response") or "")
    if not response_text and structured is not None:
        response_text = json.dumps(structured)

    return EvalResult(
        text=response_text,
        structured_output=structured if isinstance(structured, dict) else None,
        usage=usage,
        model_usage=model_usage,
        reported_cost_usd=None,
        duration_s=measured_duration_s,
        is_error=is_error,
        raw=payload,
    )


class AgyEvalBackend:
    """Runs ``agy --print`` in sandboxed mode for Gemini models."""

    def __init__(self, binary: str = "agy") -> None:
        self.binary = binary

    def build_command(self, request: EvalRequest, prompt_arg: str) -> list[str]:
        cmd = [
            self.binary,
            "--print",
            prompt_arg,
            "--output-format",
            "json",
            "--disable-slash-commands",
            "--no-server",
            "--print-timeout",
            f"{request.timeout_s}s",
        ]
        if request.model:
            cmd.extend(["--model", request.model])
        if request.effort:
            cmd.extend(["--effort", request.effort])
        if request.json_schema is not None:
            cmd.extend(["--json-schema", json.dumps(request.json_schema)])
        if request.read_only:
            cmd.extend(["--sandbox", "--mode", "plan", "--dangerously-skip-permissions"])
        return cmd

    def run(self, request: EvalRequest) -> EvalResult:
        prompt = request.prompt
        if request.system_prompt:
            prompt = f"{request.system_prompt}\n\n{prompt}"

        tmp_file: Path | None = None
        prompt_arg = prompt
        if len(prompt) > 60_000:
            with tempfile.NamedTemporaryFile(
                mode="w", suffix=".md", delete=False, encoding="utf-8"
            ) as f:
                f.write(prompt)
                tmp_file = Path(f.name)
            prompt_arg = (
                f"Read the complete review instructions and diff from `{tmp_file}` "
                "and follow them strictly."
            )

        cmd = self.build_command(request, prompt_arg)
        start = time.monotonic()
        try:
            proc = subprocess.run(
                cmd,
                cwd=str(request.workdir),
                env=_minimal_env(),
                capture_output=True,
                text=True,
                timeout=request.timeout_s + 30,
            )
        finally:
            if tmp_file is not None:
                tmp_file.unlink(missing_ok=True)

        elapsed = time.monotonic() - start
        if proc.returncode != 0:
            raise RuntimeError(
                f"agy CLI exited with {proc.returncode}: "
                f"{(proc.stderr or proc.stdout).strip()[:1000]}"
            )
        result = parse_agy_json(proc.stdout, elapsed)
        if request.model and "agy" in result.model_usage:
            usage_entry = result.model_usage["agy"]
            return EvalResult(
                text=result.text,
                structured_output=result.structured_output,
                usage=result.usage,
                model_usage={request.model: usage_entry},
                reported_cost_usd=result.reported_cost_usd,
                duration_s=result.duration_s,
                is_error=result.is_error,
                raw=result.raw,
            )
        return result
