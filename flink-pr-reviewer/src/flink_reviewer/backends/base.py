"""Provider-neutral backend interface."""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Protocol


class BackendError(RuntimeError):
    pass


class BackendTimeoutError(BackendError):
    """The run took longer than ``AgentTask.timeout_s``."""


class UsageLimitError(BackendError):
    """The provider refused the run for now (usage limit, rate limit, overload)."""


@dataclass(frozen=True)
class AgentTask:
    """Run an agent read-only in ``workdir`` and return output matching ``schema``."""

    system_prompt: str
    prompt: str
    workdir: Path
    schema: dict[str, Any]
    model: str = ""  # empty: the backend's default
    effort: str = ""  # empty: the backend's default
    timeout_s: int = 1800


@dataclass(frozen=True)
class AgentResult:
    output: dict[str, Any]
    model: str
    duration_s: float
    num_turns: int | None = None
    cost_usd_estimate: float | None = None
    usage: dict[str, Any] = field(default_factory=dict)


class Backend(Protocol):
    name: str

    def run(self, task: AgentTask) -> AgentResult: ...
