import json
import subprocess
from pathlib import Path

from flink_reviewer.eval.backends import (
    AgyEvalBackend,
    ClaudeCodeEvalBackend,
    EvalRequest,
    EvalResult,
    TokenUsage,
    parse_agy_json,
    parse_claude_json,
)
from flink_reviewer.eval.models import EvalSample, EvalSet, VariantConfig
from flink_reviewer.eval.pricing import estimate_cost_usd
from flink_reviewer.eval.report import load_run_results
from flink_reviewer.eval.runner import build_review_prompt, run_eval
from flink_reviewer.git_worktree import CommitInfo, detached_worktree, read_commit_info


def _init_temp_repo(tmp_path: Path) -> tuple[Path, str, str]:
    repo = tmp_path / "repo"
    repo.mkdir()

    def git(*args: str) -> str:
        return subprocess.run(
            ["git", "-C", str(repo), *args],
            check=True,
            capture_output=True,
            text=True,
        ).stdout.strip()

    git("init", "-b", "master")
    git("config", "user.email", "test@example.com")
    git("config", "user.name", "Test")
    (repo / "Foo.java").write_text("class Foo { int x() { return 1; } }\n", encoding="utf-8")
    git("add", "Foo.java")
    git("commit", "-m", "initial commit")
    parent = git("rev-parse", "HEAD")

    (repo / "Foo.java").write_text("class Foo { int x() { return 0; } }\n", encoding="utf-8")
    git("add", "Foo.java")
    git("commit", "-m", "[FLINK-99999] change return value")
    intro = git("rev-parse", "HEAD")
    return repo, parent, intro


class _FakeBackend:
    def __init__(self) -> None:
        self.calls: list[EvalRequest] = []

    def run(self, request: EvalRequest) -> EvalResult:
        self.calls.append(request)
        if request.json_schema is not None:
            verdict = {
                "verdict": "caught",
                "confidence": 0.9,
                "matched_excerpt": "returns 0 instead of 1",
                "reasoning": "Matches ground truth bug.",
                "total_findings": 1,
                "likely_noise_findings": 0,
            }
            return EvalResult(
                text=json.dumps(verdict),
                structured_output=verdict,
                usage=TokenUsage(input_tokens=500, output_tokens=80),
                reported_cost_usd=0.01,
                duration_s=1.2,
            )
        return EvalResult(
            text="Finding: Foo.x() now returns 0 instead of 1.",
            usage=TokenUsage(input_tokens=1200, output_tokens=200, cache_read_input_tokens=300),
            model_usage={"claude-sonnet-5-6": {"inputTokens": 1200, "outputTokens": 200}},
            reported_cost_usd=0.123,
            duration_s=4.5,
        )


def test_parse_agy_json_and_command() -> None:
    raw = json.dumps(
        {
            "conversation_id": "abc",
            "status": "SUCCESS",
            "response": "Found a bug.",
            "duration_seconds": 2.4,
            "num_turns": 1,
            "usage": {
                "input_tokens": 12000,
                "output_tokens": 300,
                "thinking_tokens": 150,
                "cache_read_tokens": 4000,
                "total_tokens": 12300,
            },
        }
    )
    res = parse_agy_json(raw, duration_s=9.9)
    assert res.text == "Found a bug."
    assert res.duration_s == 2.4
    assert res.usage.input_tokens == 12000
    assert res.usage.output_tokens == 300
    assert res.usage.cache_read_input_tokens == 4000
    assert res.reported_cost_usd is None
    assert not res.is_error

    cmd = AgyEvalBackend().build_command(
        EvalRequest(prompt="p", workdir=Path("."), model="gemini-helium-high"), "p"
    )
    assert "--model" in cmd and "gemini-helium-high" in cmd
    assert "--sandbox" in cmd and "--mode" in cmd and "plan" in cmd


def test_parse_claude_json() -> None:
    raw = json.dumps(
        {
            "result": "One bug found.",
            "total_cost_usd": 0.42,
            "duration_ms": 3500,
            "is_error": False,
            "usage": {
                "input_tokens": 1000,
                "output_tokens": 250,
                "cache_read_input_tokens": 400,
                "cache_creation_input_tokens": 50,
            },
            "modelUsage": {"claude-opus-5-6": {"inputTokens": 1000, "outputTokens": 250}},
        }
    )
    res = parse_claude_json(raw, duration_s=9.9)
    assert res.text == "One bug found."
    assert res.reported_cost_usd == 0.42
    assert res.duration_s == 3.5
    assert res.usage.total_tokens == 1700
    assert not res.is_error


def test_claude_backend_command_is_read_only() -> None:
    backend = ClaudeCodeEvalBackend("claude")
    cmd = backend.build_command(
        EvalRequest(prompt="hi", workdir=Path("."), model="claude-opus-5-6", max_budget_usd=2.0)
    )
    assert "--no-session-persistence" in cmd
    assert "--disable-slash-commands" in cmd
    assert "--model" in cmd and "claude-opus-5-6" in cmd
    assert "--permission-mode" in cmd and "dontAsk" in cmd
    assert "--disallowedTools" in cmd


def test_pricing_estimate_from_model_usage() -> None:
    cost = estimate_cost_usd(
        model="claude-sonnet-5-6",
        usage=TokenUsage(input_tokens=1_000_000, output_tokens=100_000),
        model_usage={
            "claude-sonnet-5-6": {
                "inputTokens": 1_000_000,
                "outputTokens": 100_000,
                "cacheReadInputTokens": 0,
                "cacheCreationInputTokens": 0,
            }
        },
        pricing={"claude-sonnet-5-6": {"input_per_1m": 3.0, "output_per_1m": 15.0}},
    )
    assert cost == 4.5


def test_build_review_prompt_excludes_ground_truth() -> None:
    sample = EvalSample(id="FLINK-1", subsystem="runtime", introducing_sha="abc", parent_sha="def")
    commit = CommitInfo(
        sha="abc",
        parent_sha="def",
        subject="[FLINK-0] original change",
        body="original body",
        diff="-1\n+0\n",
        changed_files=["Foo.java"],
    )
    prompt = build_review_prompt(sample, commit, "Review carefully.")
    assert "FLINK-1" not in prompt
    assert "original change" in prompt
    assert "Review carefully." in prompt


def test_git_worktree_and_eval_runner_with_caching(tmp_path: Path) -> None:
    repo, parent, intro = _init_temp_repo(tmp_path)
    root = tmp_path / "proj"
    (root / "eval" / "truth").mkdir(parents=True)
    (root / "eval" / "skills").mkdir(parents=True)
    (root / "eval" / "skills" / "s.md").write_text("Check return values.", encoding="utf-8")
    (root / "eval" / "truth" / "FLINK-99999.json").write_text(
        json.dumps(
            {
                "id": "FLINK-99999",
                "bug_jira": "FLINK-99999",
                "introducing_sha": intro,
                "subsystem": "runtime",
                "problem_description": "x() returns 0 instead of 1.",
            }
        ),
        encoding="utf-8",
    )

    info = read_commit_info(repo, intro, parent)
    assert info.changed_files == ["Foo.java"]
    with detached_worktree(repo, intro, tmp_path / "wts") as wt:
        assert (wt / "Foo.java").is_file()
    assert not (tmp_path / "wts" / f"wt-{intro[:12]}").exists()

    eval_set = EvalSet(
        name="mini",
        samples=[
            EvalSample(
                id="FLINK-99999",
                subsystem="runtime",
                introducing_sha=intro,
                parent_sha=parent,
            )
        ],
    )
    variant = VariantConfig(
        name="v-test",
        skill="s",
        skill_path="eval/skills/s.md",
        model="claude-sonnet-5-6",
    )
    backend = _FakeBackend()
    run_dir = tmp_path / "run"

    results = run_eval(
        root=root,
        repo=repo,
        eval_set=eval_set,
        variants=[variant],
        backend=backend,
        run_dir=run_dir,
        cache_dir=tmp_path / "cache",
        ledger_path=tmp_path / "ledger.jsonl",
    )
    assert len(results) == 1
    assert results[0].judge is not None
    assert results[0].judge.verdict == "caught"
    assert len(backend.calls) == 2  # 1 review + 1 judge
    assert (run_dir / "report.md").is_file()
    assert "caught ($0.12)" in (run_dir / "report.md").read_text(encoding="utf-8")
    assert len(load_run_results(run_dir)) == 1
    ledger_lines = (tmp_path / "ledger.jsonl").read_text(encoding="utf-8").splitlines()
    assert len(ledger_lines) == 1

    # Re-running with unchanged variant hash uses cache (zero new backend calls)
    results_cached = run_eval(
        root=root,
        repo=repo,
        eval_set=eval_set,
        variants=[variant],
        backend=backend,
        run_dir=run_dir,
        cache_dir=tmp_path / "cache",
        ledger_path=tmp_path / "ledger.jsonl",
    )
    assert len(results_cached) == 1
    assert len(backend.calls) == 2
