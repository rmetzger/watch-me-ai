import json
import subprocess
from pathlib import Path

import pytest

from flink_reviewer.backends import AgentTask, BackendError
from flink_reviewer.backends.claude_code import ClaudeCodeBackend, parse_result

TASK = AgentTask(
    system_prompt="be a reviewer",
    prompt="review this",
    workdir=Path("/tmp"),
    schema={"type": "object"},
    model="opus",
    effort="high",
)

SUCCESS = {
    "type": "result",
    "subtype": "success",
    "is_error": False,
    "num_turns": 7,
    "total_cost_usd": 0.42,
    "usage": {"input_tokens": 10, "output_tokens": 20},
    "modelUsage": {"some-model": {"inputTokens": 10}},
    "structured_output": {"summary": "ok", "verdict": "APPROVE", "comments": []},
}


def test_command_is_read_only() -> None:
    cmd = ClaudeCodeBackend("claude").command(TASK)

    assert cmd[:4] == ["claude", "--print", "--restricted", "--strict-mcp-config"]
    assert cmd[cmd.index("--tools") + 1] == "Read,Grep,Glob"
    assert cmd[cmd.index("--model") + 1] == "opus"
    assert cmd[cmd.index("--effort") + 1] == "high"
    assert json.loads(cmd[cmd.index("--json-schema") + 1]) == {"type": "object"}


def test_run_passes_prompt_and_minimal_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("GITHUB_TOKEN", "secret")
    monkeypatch.setenv("ANTHROPIC_API_KEY", "key")
    calls = []

    def runner(cmd, **kwargs):
        calls.append(kwargs)
        return subprocess.CompletedProcess(cmd, 0, json.dumps(SUCCESS), "")

    result = ClaudeCodeBackend(runner=runner).run(TASK)

    assert result.output["verdict"] == "APPROVE"
    assert result.num_turns == 7 and result.cost_usd_estimate == 0.42
    assert result.model == "some-model"
    assert calls[0]["input"] == "review this"
    assert calls[0]["cwd"] == Path("/tmp")
    assert "GITHUB_TOKEN" not in calls[0]["env"]
    assert calls[0]["env"]["ANTHROPIC_API_KEY"] == "key"


def test_errors_are_reported() -> None:
    with pytest.raises(BackendError, match="without JSON"):
        parse_result("not json", "boom", 1, 1.0)
    with pytest.raises(BackendError, match="failed"):
        parse_result(json.dumps(SUCCESS | {"is_error": True}), "", 1, 1.0)
    with pytest.raises(BackendError, match="no structured output"):
        parse_result(json.dumps(SUCCESS | {"structured_output": None}), "", 0, 1.0)
