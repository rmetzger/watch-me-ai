"""Model backends. Everything model-specific stays behind ``Backend``."""

from flink_reviewer.backends.base import (
    AgentResult,
    AgentTask,
    Backend,
    BackendError,
    BackendTimeoutError,
    UsageLimitError,
)
from flink_reviewer.config import Config


def make_backend(config: Config) -> Backend:
    if config.backend.type == "claude-code":
        from flink_reviewer.backends.claude_code import ClaudeCodeBackend

        return ClaudeCodeBackend(config.backend.claude_code_bin)
    raise ValueError(f"unknown backend {config.backend.type!r}")


__all__ = [
    "AgentResult",
    "AgentTask",
    "Backend",
    "BackendError",
    "BackendTimeoutError",
    "UsageLimitError",
    "make_backend",
]
